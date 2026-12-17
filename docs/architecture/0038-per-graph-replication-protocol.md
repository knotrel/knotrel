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

   - **No token-less mode.** Replication cannot be enabled, and no replica
     is added, while any node runs in the explicit token-less migration
     mode of ADR 0035. A node that finds etcd authentication unexpectedly
     disabled refuses to continue (maintainer's decision on #414), and its
     replicas leave the in-sync set like any unreachable member.
   - **What excludes a replica from the data stream.** It is membership in
     `replicas`, a record that only the leader writes and that every fetch
     checks. It is never lease expiry: etcd does not authorize lease
     keep-alives (ADR 0033 decision 6), so a revoked node's registration can
     be kept live by anyone holding an accepted client certificate. The
     registration check above is a second condition, not the one that
     excludes. The three outcomes of a revocation that the maintainer
     required to keep apart are, for replication:
     - *revoking ownership* does not apply to a replica, which owns nothing.
       For a leader it is the end of its lease ([ADR 0042](0042-promotion-and-fencing.md)
       decision 7);
     - *stopping service to the node* means removing it from `replicas` and
       `in_sync` in one transaction by the leader. Its next fetch is refused,
       whatever its lease;
     - *full exclusion* means that removal from every replica set, plus the
       node revocation of ADR 0033 decision 6: its etcd user deleted, its
       lease revoked by root, its certificates no longer issued.
9. **etcd keys (depends on ADRs 0035 and 0037, #409).**
   - **1.5 layout** (in use until #409 lands). The record is
     `/knotrel/replicas/<graph>`, written only by the leader, inside the
     `knotrel-write` grant of ADR 0035. Replicas write no key
     for replication. **Open risk until #409 (ADR 0037):** `knotrel-write`
     covers this key for every node, so a compromised node can add itself
     to any graph's replica set. It then receives the graph's data stream
     and becomes a promotion candidate. This is the same class of risk as
     a self-chosen migration destination (ADR 0033 decision 7; threat
     T8.17 in ADR 0034), and it closes with the same change.
   - **#409 layout.** The replica set is part of the owner's record
     `n/<owner>/graphs/<graph>`. A promotion is then a change of owner
     without the old owner's cooperation, so #409's rule on whose records
     count needs one more justification, defined in
     [ADR 0042](0042-promotion-and-fencing.md) decision 6.

   - **Which layout ships.** The maintainer is considering moving #409
     (ADR 0037) into 1.8.0, subject to an impact analysis by the #414 work.
     - *If #409 ships in 1.8.0, or in 1.9.0 before replication,*
       replication uses only the #409 layout. The 1.5-layout risk above
       never ships, and #409's offline rewrite needs no replica keys.
     - *If replication ships on the 1.5 layout first,* #409's offline
       rewrite carries each `/knotrel/replicas/<graph>` into its owner's
       record, with the backup, integrity checks and rollback order that
       the maintainer required for that rewrite.
10. **Scope.** Only `durable` graphs (`knotrel`/`wal`) are replicated, by
    opt-in, Experimental. A `source_managed` graph's source is already its
    replica: after an owner loss, a new owner can rebuild it from the
    feeder. A `standalone` graph has no log. Both are out of scope (Q4).
    The default graph is never replicated
    ([ADR 0024](0024-whole-graph-distribution.md) decision 2).
11. **Audit events for replication transitions.** The maintainer chose
    Knotrel audit events for control-plane transitions (Q8 = B on #414).
    Replication emits them through `KNOTREL_AUDIT`, in the same
    control-plane category and shape that ADR 0035 defines. Each event is
    written by the node that performs the transition, with the graph,
    tenant, epoch, the etcd revision of the transaction, and the result.
    - **Replica-set changes:** replication enabled, changed or disabled;
      a replica added or removed; a member removed from or added back to
      `in_sync`, with the reason (lag timeout, expired registration, caught
      up).
    - **Commits blocked below `min_in_sync`** and their resolution
      ([ADR 0039](0039-replication-acknowledgement-levels.md) decision 4).
    - **Truncations of divergent suffixes** (decision 7), with the range
      truncated. At rejoin, any acknowledged writes found lost, counted
      ([ADR 0041](0041-replica-lifecycle-and-placement.md) decision 7).
    - **Promotions and switchovers**
      ([ADR 0042](0042-promotion-and-fencing.md)).
    - **Refused fetches**, aggregated per peer and reason, so a peer that
      keeps knocking does not flood the log.

    **What the audit cannot do.** A compromised node can omit or falsify
    its own events. The events of the other nodes, and etcd's own record
    of each transaction's revision, are the cross-check. With #409, every
    transition is also a key under its author's name.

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
- **Audit.** Every transition listed in decision 11 emits its event once,
  with the transaction's revision. A transition whose transaction fails
  emits a refusal, never a success.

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

Each question gives its alternatives, the recommendation with its reasons, and the consequences of each alternative for performance, consistency, availability and data-loss risk.

- **Q1. Replication protocol.**
  - **Alternatives:**
    - (a) log shipping of the per-graph WAL, with the leader and the in-sync set in etcd (PacificA / Kafka);
    - (b) an embedded Raft library per graph (openraft, raft-rs);
    - (c) chain replication with an external master.
  - **Recommendation:** (a). f + 1 in-memory copies survive f losses, against 2f + 1 for Raft. Leadership stays in one authority, etcd's claims and epochs, instead of two to reconcile. It reuses the WAL and the migration copy. Both designs it follows are established and published.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | one network round trip and one remote fsync per commit at `in_sync`, amortized by group commit; leader CPU per replica | linearizable on the leader; membership and leadership decided only by etcd transactions | writes continue after a slow member is removed from the in-sync set, which needs one etcd transaction; nothing changes leader without etcd | 0 at `in_sync` while one in-sync copy survives |
    | (b) | a commit waits for the fastest majority, not the slowest member; per-graph heartbeats and elections, multiplied by thousands of graphs; three copies in RAM to survive one loss | linearizable, but Raft's elections and etcd's epochs are two authorities that must agree | the data path survives a minority loss without etcd, but the catalog and routing still need etcd | 0 with 2f + 1 copies |
    | (c) | write latency grows with the chain's length | strong; reads from the tail | any slow node stalls every write until the master reconfigures the chain | 0 while one copy survives |

- **Q2. Where the epoch is recorded.**
  - **Alternatives:**
    - (a) in every log record (a new segment format version);
    - (b) an epoch-marker record at each new epoch;
    - (c) a side file of epoch boundaries next to the log.
  - **Recommendation:** (a). It gives the log matching property record by record. It changes no cursor that clients see, and it stays crash-consistent because it is part of the record itself.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | about 8 bytes per record | exact divergence detection | needs the opt-in format upgrade before replication is enabled | none |
    | (b) | one extra record per epoch | advances `state_version` without a change to the graph, which breaks its contract | same upgrade | none |
    | (c) | an extra file sync at each change of epoch | the file and the log can disagree after a crash | same upgrade | a stale side file can truncate the wrong suffix, including committed records |

- **Q3. Internal TLS for replicated graphs.**
  - **Alternatives:**
    - (a) require `KNOTREL_CLUSTER_INTERNAL_TLS=mutual`, which ADR 0034 ties to `KNOTREL_CLUSTER_ETCD_AUTH=password`;
    - (b) also allow `off`, under conditions 2 and 3 of ADR 0029, with a per-graph token as in migrations.
  - **Recommendation:** (a). The stream carries the full graph continuously. mTLS binds each peer to its live registration. The maintainer accepted ADR 0034 with `mutual`.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | TLS 1.3 encryption of the stream (AES-GCM or ChaCha20); session resumption | no effect | replication needs the PKI and etcd authentication first; an expired certificate drops a replica from the in-sync set | none added |
    | (b) | no TLS cost in Knotrel; the mesh pays it instead | no effect | fewer prerequisites | a spoofed leader on an unprotected network could feed false records to a replica that is later promoted |

- **Q4. `source_managed` graphs.**
  - **Alternatives:**
    - (a) out of scope: the source is their replica;
    - (b) replicate `external/snapshot` graphs by shipping snapshots and the feeder's deliveries.
  - **Recommendation:** (a). The source is already authoritative. Replicating these graphs would need a second replication path and fencing of feeder sessions across nodes.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | no effect | unchanged | after an owner loss the graph is unavailable until it is rebuilt from its source; the rebuild time grows with its size | none: the source is authoritative |
    | (b) | snapshot shipping plus a second delivery stream | feeder sessions must be fenced across nodes, a new protocol to verify | fast takeover | none: the source is authoritative |

- **Q5. Checker tooling.**
  - **Alternatives:**
    - (a) a history checker in Rust, run on a deterministic simulation and a small real-process suite;
    - (b) Jepsen with Elle (Clojure, on the JVM) against real processes.
  - **Recommendation:** (a). It reproduces a failure from its seed, needs no JVM in CI, and runs fast enough for every PR. Histories can be exported in Elle's format later, as a cross-check.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | fast CI runs | verification power depends on a checker we write: a bug in it can hide a bug in the code, which the Elle export mitigates | no runtime effect | no runtime effect |
    | (b) | slow runs in real time | a mature checker | no runtime effect | no runtime effect |
