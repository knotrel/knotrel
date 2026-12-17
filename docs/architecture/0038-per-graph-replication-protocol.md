# ADR 0038: per-graph replication by log shipping, with membership in etcd

Status: **Proposed** on 2026-12-17, awaiting the maintainer's approval.
Issue: [#403](https://github.com/knotrel/knotrel/issues/403), design for
[#162](https://github.com/knotrel/knotrel/issues/162) (1.9.0) and
[#412](https://github.com/knotrel/knotrel/issues/412) (1.10.0). Scope
approved by the maintainer on 2026-12-17 (milestone 1.8.0: design only).
Nothing in this ADR is implemented. The open questions are listed at the
end, as Q1 to Q5.

This is the first of five ADRs on replication, one decision each:

- **0038, this ADR:** the protocol;
- [ADR 0039](0039-replication-acknowledgement-levels.md): acknowledgement
  levels, durability, RPO and RTO;
- [ADR 0040](0040-read-consistency-from-replicas.md): read consistency;
- [ADR 0041](0041-replica-lifecycle-and-placement.md): replica lifecycle
  and placement;
- [ADR 0042](0042-promotion-and-fencing.md): promotion and fencing.

Related: [ADR 0019](0019-durable-writes.md) (log and checkpoints),
[ADR 0024](0024-whole-graph-distribution.md) (scope),
[ADR 0025](0025-etcd-control-plane.md) (control plane),
[ADR 0026](0026-ownership-epochs-and-fencing.md) (epochs and fencing),
[ADR 0028](0028-planned-migration-and-bounded-cutover.md) (migration copy),
[ADR 0029](0029-migration-transport-trust-boundary.md) (internal listener),
and ADRs 0033 to 0037, proposed in
[#414](https://github.com/knotrel/knotrel/pull/414) (node identity,
internal mTLS, etcd users, client TLS, per-node write isolation).

## Context

In 1.5 to 1.8 a created graph lives on one node. When that node is lost,
its graphs are unavailable until the operator acts
([ADR 0031](0031-owner-loss-and-catalog-cleanup.md)). #162 asks for
replication with explicit guarantees. It must use established consensus
or log replication, never a custom consensus algorithm.

Facts this ADR builds on:

- **A durable graph already has a replicable log.** Each record covers one
  atomic batch, with the positions before and after it. The commit position
  is the graph's `state_version` after the batch, and a batch that changes
  nothing writes no record. The record carries the idempotency stamp
  (ADR 0019 decision 6). Replay checks every recorded outcome
  (ADR 0019 decision 7). The log reader can return the durable records
  after a position (`crates/knotrel-storage/src/wal/mod.rs`).
- **A migration already ships that log between nodes.** The destination
  copies a published checkpoint, then pulls the later records from the
  source's internal listener (ADR 0028 decision 2, `migration/peer.rs`).
- **Ownership already has a term.** Each claim creates a new ownership
  epoch in etcd. A node serves a graph only while it holds the claim and a
  valid local lease deadline (ADR 0026).
- **etcd already provides consensus.** It holds the catalog, the claims and
  the leases, with linearizable compare-and-set transactions
  (ADR 0025). Knotrel implements no voting of its own.
- **Graphs are whole and live in memory.** A replica that can take over
  quickly holds a full in-memory copy
  ([ADR 0041](0041-replica-lifecycle-and-placement.md)). Every extra copy
  costs the graph's full size in RAM on another node.
- **Records carry no epoch today.** A follower cannot tell which owner
  wrote a record.

## Decision

1. **Primary-backup log shipping with an external configuration
   authority.** Each replicated graph has one **leader**, which is its owner
   in the catalog, and up to R **replicas**, which are other nodes. A replica
   holds a copy of the graph and applies the leader's log. etcd decides who
   leads and which replicas may take over. Nodes never vote among
   themselves.

   This is the design of PacificA (Lin et al., Microsoft Research, 2008): a
   configuration manager plus primary-backup log replication. It is also
   Kafka's replication design: a leader epoch, an in-sync replica set kept
   by the controller, a high watermark, and truncation by leader epoch
   (KIP-101, KIP-279). Both are established protocols with published safety
   arguments. Knotrel adopts their rules. It does not invent new ones.
2. **The term is the ownership epoch.** The leader of epoch e is the node
   whose claim at e the catalog records (ADR 0026). Every replication
   message carries e. A node that has learned an epoch refuses messages
   with an older one.
3. **Each log record carries the epoch that wrote it.** This is a new
   segment format version, written only for replicated graphs
   (Compatibility). The **epoch history** of a log is the list of
   (epoch, first position) pairs, which can be derived from the records.
   It plays the role of the term in each Raft entry, and of Kafka's
   leader-epoch cache. Two logs that hold a record at the same position
   with the same epoch hold the same records up to that position (the log
   matching property). The leader never rewrites its own records, so that
   property holds.
4. **The replica-set record.** For each replicated graph, etcd holds one
   record with these fields:
   - **`replicas`:** the nodes that hold or are building a copy;
   - **`in_sync`:** the subset that has every committed record, the leader
     included;
   - **`ack` and `min_in_sync`:** the acknowledgement settings of
     [ADR 0039](0039-replication-acknowledgement-levels.md);
   - **`epoch`:** the epoch at which the record was last written.

   During epoch e, only the leader of e changes the record. It does so in a
   transaction that requires the catalog epoch to be e and the leader's
   claim to be present, and compares the record's revision. Where the key
   lives depends on the etcd layout (decision 9).
5. **Replicas pull.** A replica sends `fetch(graph, epoch, from, from_epoch)`
   to the leader's internal listener as a long-poll request. It is the same
   direction as a migration copy. The leader checks the epoch, the
   membership and the peer (decision 8), then answers one of the
   following:
   - **records:** the durable records after `from`, up to the leader's
     durable position, with the leader's current commit position;
   - **`diverged(p)`:** the replica's record at `from` does not carry
     `from_epoch`, and its log matches the leader's only up to p
     (decision 7);
   - **`snapshot_needed`:** `from` is older than the leader's retained log
     ([ADR 0041](0041-replica-lifecycle-and-placement.md)).

   Each fetch also reports the replica's synced position. That report is the
   replica's acknowledgement: a record counts as received by a replica only
   once a later fetch reports a synced position at or beyond it.
6. **Commit and the in-sync set.**
   - **Commit position.** A record is committed at level `in_sync` once the
     leader and every member of `in_sync` have synced it, and `in_sync` has
     at least `min_in_sync` members. Level `leader` commits after the
     leader's own sync ([ADR 0039](0039-replication-acknowledgement-levels.md)).
     The leader sends the commit position in every fetch answer.
   - **Replicas apply only committed records.** A replica applies records to
     its in-memory state only up to the commit position it has learned.
     Truncation (decision 7) therefore never touches in-memory state.
   - **Removing a member.** The leader removes a member that has not
     acknowledged within the lag timeout
     ([ADR 0041](0041-replica-lifecycle-and-placement.md)) by a transaction
     on the replica-set record. Writes that wait for that member stay
     unacknowledged until the transaction succeeds. The timeout only
     *proposes* the removal; commit safety comes from the membership
     recorded in etcd, never from the timeout. If the leader cannot reach
     etcd, its writes stay unacknowledged until its lease deadline stops
     it.
   - **Adding a member back.** The leader adds a replica back to `in_sync`
     only while it holds the graph's write lock and the replica's synced
     position is at or beyond the commit position. Every later commit then
     waits for that replica too.

   This is PacificA's reconfiguration rule: the primary needs the
   configuration manager's approval to drop a backup.
7. **Divergence is resolved by truncating unacknowledged suffixes.** After a
   change of leader, a replica can hold records beyond the new leader's log.
   They were written under an older epoch and never committed, because
   every committed record is on every in-sync member and the new leader was
   one (see [ADR 0042](0042-promotion-and-fencing.md)).
   - **Truncation point.** On `diverged(p)` the replica truncates its log
     after p, the end of its last matching epoch in the leader's log, and
     fetches again.
   - **Truncated records are kept.** They move to a quarantine file next to
     the graph's data, are counted in a metric, and are listed by the
     copies administration route (`GET /v1/cluster/copies`). They are never
     replayed.
   - **Invariant violation.** A truncation below the commit position the
     replica had learned breaks an invariant. The replica stops, keeps its
     files and reports the error; the graph's leader is unaffected.
   - **Re-bootstrap.** A truncation below the replica's newest checkpoint
     makes the replica bootstrap again
     ([ADR 0041](0041-replica-lifecycle-and-placement.md)).
8. **Transport and peer authentication (depends on ADRs 0033 and 0034).**
   Fetches use the internal listener of
   [ADR 0029](0029-migration-transport-trust-boundary.md) with the native
   mutual TLS of ADR 0034. A replicated graph requires
   `KNOTREL_CLUSTER_INTERNAL_TLS=mutual` on its leader and on every replica
   (Q3). On every fetch, before reading anything:
   - **The leader** checks that the client certificate is valid for the host
     of the registered internal URL of a node listed in `replicas`, and that
     this node's registration is live (ADR 0033). It also
     checks that the request's epoch is the catalog epoch and that the
     leader holds its claim and a valid lease deadline (ADR 0026
     decision 4).
   - **The replica** connects only to the internal URL in the leader's
     registration, and verifies the leader's certificate against that URL's
     host.

   A fetch is one request on a kept-alive connection. Every request is
   checked, so removing a member or revoking a node does not depend on
   the connection being closed. TLS does not check a certificate again on
   an open connection, so after a certificate or CA reload both ends close
   their kept-alive replication connections and reopen them within one
   reload poll, as ADR 0033 decision 5 requires. ADR 0034 requires
   `KNOTREL_CLUSTER_ETCD_AUTH=password` with `mutual`, so replication
   inherits that requirement too.
9. **etcd keys (depends on ADRs 0035 and 0037, #409).**
   - **1.5 layout** (in use until #409 lands). The record is
     `/knotrel/replicas/<graph>`, written only by the leader, inside the
     `knotrel-write` grant of ADR 0035. Replicas write no key
     for replication. **Open risk until #409 (ADR 0037):** `knotrel-write`
     covers this key for every node, so a compromised node can add itself
     to any graph's replica set. It then receives the graph's data stream
     and becomes a promotion candidate. This is the same class of risk as
     a self-chosen migration destination (ADR 0033 decision 7, threat
     T8.17), and it closes with the same change.
   - **#409 layout.** The replica set is part of the owner's record
     `n/<owner>/graphs/<graph>`. A promotion is then a change of owner
     without the old owner's cooperation, so #409's rule on whose records
     count needs one more justification, defined in
     [ADR 0042](0042-promotion-and-fencing.md) decision 6.

   If #409 lands in 1.9.0 before replication, replication uses only the
   #409 layout.
10. **Scope.** Only `durable` graphs (`knotrel`/`wal`) are replicated, by
    opt-in, Experimental. A `source_managed` graph's source is already its
    replica: after an owner loss, a new owner can rebuild it from the
    feeder. A `standalone` graph has no log. Both are out of scope (Q4).
    The default graph is never replicated
    ([ADR 0024](0024-whole-graph-distribution.md) decision 2).

## Interactions

- **Migration (ADR 0028).** Moving the leader of a replicated graph is a
  planned switchover to an in-sync replica
  ([ADR 0042](0042-promotion-and-fencing.md) decision 4). Moving a replica
  means adding a new one, letting it catch up, then removing the old one
  ([ADR 0041](0041-replica-lifecycle-and-placement.md)). The copy step of
  ADR 0028 decision 2 is reused to bootstrap replicas. Graphs without
  replication keep ADR 0028 unchanged.
- **Owner loss (ADR 0031).** A replicated graph whose leader is lost is
  promoted ([ADR 0042](0042-promotion-and-fencing.md)). Adoption stays the
  only path for an unreplicated graph, and the last resort when no replica
  can be promoted.
- **Backups (ADR 0021).** Unchanged. Backups are taken on the leader, and
  positions continue across epochs, so a backup's C and E stay
  meaningful after a promotion. Replication is not a backup: it copies
  deletions, bad writes and corruption that replays cleanly. Backups stay
  mandatory.
- **Feeder (ADR 0012).** Durable graphs accept no feeder (ADR 0019
  decision 1), so nothing changes here.
- **Residency (ADR 0020, 0023).** Covered in
  [ADR 0041](0041-replica-lifecycle-and-placement.md).

## Compatibility

- **Off by default.** A graph without a `replication` setting behaves as in
  1.8, and so does a cluster with no replicated graph.
- **Capability gate.** Each node advertises in its own registration the
  replication protocol version it speaks. The registration is written by
  that node only, under ADR 0035's `knotrel-node-<id>` role. Replication can
  be enabled on a graph only when every live registration advertises a
  compatible version. During a rolling upgrade from 1.7 or 1.8, nothing can
  be replicated until the last node runs 1.9.
- **Storage format.** Epoch-tagged records (decision 3) need a new segment
  format version. It is written only into the logs of replicated graphs,
  and only after the operator's opt-in upgrade (ADR 0021 decision 7). After
  that upgrade, rolling back means disabling replication and restoring a
  backup taken before the upgrade, which is the rollback boundary of
  ADR 0021.
- **Rolling upgrades of replicated graphs** (#412). A leader writes only
  record versions that every member of `replicas` advertises, so a replica
  is never sent a record it cannot read.
- **Experimental.** Every new setting, route, field, metric and error code
  starts Experimental, like the rest of cluster mode.

## Verification

A **history-based checker**, developed with the 1.9.0 implementation and
shared by ADRs 0038 to 0042.

- **Histories.** Clients record each operation's invocation, its answer
  (success, a no-effect refusal, or an unknown outcome) and their real-time
  order.
- **What the checker verifies:**
  - **linearizability** of leader reads and writes against a sequential
    model of the graph (nodes, edges, `connected`, `state_version`), with a
    Wing–Gong / Porcupine-style search over histories small enough to
    decide;
  - **durability:** every acknowledged write is present after any
    promotion, at the level's stated RPO
    ([ADR 0039](0039-replication-acknowledgement-levels.md));
  - **at-most-once application** of writes retried with the same
    `Idempotency-Key`;
  - **no write is visible and later lost** at level `in_sync`;
  - **no two leaders** acknowledge writes in overlapping intervals.
- **Two harnesses.**
  - A deterministic simulation reuses the in-memory control plane with its
    controllable clock and adds a simulated network and disk, run over many
    seeds.
  - A smaller real-process suite runs 3 nodes and a 3-member etcd in CI,
    with `kill -9`, `SIGSTOP`, a proxy that partitions links, and a small
    filesystem for disk-full errors.
- **Faults covered.** Each one runs at every step of the protocol:
  - partitions of the leader from its replicas, from etcd, and from
    clients;
  - minority writes: the leader and one replica cut off from the rest;
  - a leader crash after its local sync and before replication; after
    replication and before its answer; after its answer;
  - a stale replica or old leader that rejoins after a promotion;
  - fetch answers that are duplicated or delayed;
  - an fsync failure on a replica;
  - clock rates at the edge of the drift margin.
- **Unit level.** Decision 7's truncation is also tested on its own, against
  logs built with every combination of epoch histories.

## Qualification (#190 cells)

Declared before collection, under the policy of #186:

- **Network.** Bytes per committed write, and the replication bandwidth of a
  steady write load, with R = 1 and R = 2.
- **Leader CPU.** The leader's CPU cost per replica at a fixed write rate,
  against the same durable graph without replication.

The latency, lag, failover and memory cells are in ADRs 0039, 0041 and
0042.

## Alternatives considered

- **An embedded Raft library per graph** (openraft, raft-rs).
  - It needs 2f + 1 copies to survive f failures. For whole graphs in RAM,
    that means three full in-memory copies to survive one loss, against two
    here, where etcd holds the configuration.
  - Thousands of graphs would mean thousands of Raft groups, with heartbeats
    and elections per group. Multi-Raft batching is substantial code to own.
  - Raft's own elections would be a second authority on leadership, beside
    etcd's claims and epochs (ADR 0026). Keeping the two consistent is
    exactly the kind of custom protocol #162 forbids.
  - ADR 0025 already rejected embedded Raft for the control plane.
- **Chain replication** (with an external master, like CRAQ). It is
  established, but write latency grows with the chain's length, and any
  slow node delays every write. Rejected.
- **Majority quorums on the data path with etcd for configuration.** It
  would mix two commit rules, which amounts to a custom protocol. Rejected.
- **The leader pushes records.** The leader would need a connection, a
  retry loop and backpressure per replica, and the internal listener's
  direction would be reversed from migrations. Pull keeps flow control on
  the receiver and reuses the migration path. Rejected.
- **Block-level replication below Knotrel** (DRBD, replicated cloud volumes).
  It stays possible as a deployment choice with adoption (ADR 0031), but it
  gives no fencing tied to epochs and no fast takeover. Not a Knotrel
  feature.

## Consequences

- A replicated graph costs one more full copy, in RAM and on disk, per
  replica. Replication does not increase one graph's write throughput: one
  leader orders every write. It does not split a large graph either. The
  deployment guide states this (#162).
- `knotrel-storage` gains the epoch field and a log truncation operation
  for replicas. `knotrel-cluster` gains the replica-set record.
  `knotrel-server` gains the fetch endpoint on the internal listener. All
  stay Experimental.
- The threat model gains the replication stream on boundary B8 and the
  replica-set record in asset A9. A compromised node listed in `replicas`
  can read the whole graph, as an owner can. On the 1.5 layout a
  compromised node can list itself (decision 9). That stays an open
  finding until #409.

## Dependencies

- **ADR 0033 (#414):** the node identity and the binding of a peer
  certificate to a live registration.
- **ADR 0034 (#414):** internal mTLS, with its source-side check widened from
  "the destination named in the migration record" to "a node that the
  control plane authorizes for that graph: a migration destination or a
  member of `replicas`".
- **ADR 0035 (#414):** the registration written only by its node, for the
  capability gate and the zone label of ADR 0041; the `knotrel-write` grant
  for the replica-set key.
- **ADR 0037 (#414) and #409:** the key layout of decision 9 and ADR 0042
  decision 6. Replicas write no key and hold no claim, so ADR 0037 needs no
  replica namespace.

## Open questions for the maintainer

- **Q1. Protocol.**
  - **Alternatives:**
    - (a) primary-backup log shipping with the in-sync set in etcd
      (PacificA / Kafka);
    - (b) an embedded Raft library per graph;
    - (c) chain replication.
  - **Recommendation:** (a).
  - **Operational consequences:**
    - (a): f + 1 copies survive f losses, and leadership stays in etcd.
      Writes at level `in_sync` wait for the slowest in-sync member until
      it is removed.
    - (b): 2f + 1 copies in RAM, a Raft group per graph, and Raft's
      elections beside etcd's epochs.
    - (c): latency grows with the chain's length.
- **Q2. Where the epoch is recorded.**
  - **Alternatives:**
    - (a) in every record (new segment version);
    - (b) an epoch-marker record at each new epoch, which would advance
      `state_version` without a change visible to clients;
    - (c) a side file of epoch boundaries next to the log.
  - **Recommendation:** (a).
  - **Operational consequences:**
    - (a): one storage format upgrade, with the opt-in of ADR 0021.
    - (b): breaks the rule that `state_version` changes only with the graph.
    - (c): a second file that must stay consistent with the log after a
      crash.
- **Q3. Internal TLS for replicated graphs.**
  - **Alternatives:**
    - (a) require `KNOTREL_CLUSTER_INTERNAL_TLS=mutual`;
    - (b) also allow `off`, under conditions 2 and 3 of ADR 0029, with a
      per-graph token as in migrations.
  - **Recommendation:** (a).
  - **Operational consequences:**
    - (a): replication needs node certificates from the operator's PKI.
    - (b): a continuous stream of full graph data protected only by the
      infrastructure, which is harder to audit.
- **Q4. `source_managed` graphs.**
  - **Alternatives:**
    - (a) out of scope: the source is their replica, and rebuilding on
      another node can come with #412;
    - (b) replicate `external/snapshot` graphs by shipping snapshots and the
      feeder's deliveries.
  - **Recommendation:** (a).
  - **Operational consequences:**
    - (a): such a graph is unavailable after an owner loss until it is
      rebuilt from its source.
    - (b): a second replication path, with fencing of the feeder's session
      across nodes.
- **Q5. Checker tooling.**
  - **Alternatives:**
    - (a) a checker written in Rust in the test tree, with the deterministic
      simulation;
    - (b) Jepsen and Elle (Clojure, JVM) against real processes.
  - **Recommendation:** (a), with an option to export histories in Elle's
    format later.
  - **Operational consequences:**
    - (a): no JVM in CI. The simulation runs fast and reproduces failures
      by seed.
    - (b): a mature checker, but a separate toolchain and slower runs that
      are harder to reproduce.
