# ADR 0038: per-graph replication by log shipping, with membership in etcd

Status: Accepted on 2026-12-17 (knotrel/knotrel#415). The maintainer
approved the direction with option A for Q1 to Q5, then approved the
decision with the formal invariants below. Issue:
[#403](https://github.com/knotrel/knotrel/issues/403), design for
[#162](https://github.com/knotrel/knotrel/issues/162) (1.9.0) and
[#412](https://github.com/knotrel/knotrel/issues/412) (1.10.0).
Implemented for 1.9.0 as amended by ADR 0056, except what it leaves to
1.10.0: automatic failover, replica reads and rolling upgrades of replicated
graphs. On 2026-12-18 it was aligned with
[ADR 0045](0045-signed-handover-receipts.md), which replaces ADR 0037
decision 4 (decision 9, INV-3), and with
[ADR 0047](0047-operator-records-by-epoch.md) ([#435](https://github.com/knotrel/knotrel/pull/435)), which
keys operator records by graph and epoch (decision 9).

Amended on 2026-12-29 by
[ADR 0056](0056-replicated-commits-and-the-turn.md): commits follow the writer's turn instead of the write lock
(decision 6, INV-1, INV-5), a node without a complete copy is never in the
in-sync set, and segments record the epoch at their base (decision 3).

Roadmap set by the maintainer:

- **1.8.0:** security and control-plane isolation (ADRs 0033 to 0037; #409
  likely);
- **1.9.0:** replication of durable graphs, with manual promotion;
- **1.10.0:** automatic failover and replica reads. Under the #409
  layout, automatic failover first needs its own decision on how readers
  justify the new leader's record (ADR 0042 decision 6).

This is the first of seven ADRs on replication, one decision each:

- **0038, this ADR:** the protocol;
- [ADR 0039](0039-replication-acknowledgement-levels.md): acknowledgement
  levels, durability, RPO and RTO;
- [ADR 0040](0040-read-consistency-from-replicas.md): read consistency;
- [ADR 0041](0041-replica-lifecycle-and-placement.md): replica lifecycle
  and placement;
- [ADR 0042](0042-promotion-and-fencing.md): promotion and fencing;
- [ADR 0043](0043-leader-liveness-key-for-fencing.md): a leader-written
  liveness key for fencing (a design to evaluate in the #409 model, with
  #412; not approved for implementation);
- [ADR 0044](0044-verifiable-freshness-of-replica-reads.md): verifiable
  freshness of replica reads.

Related: [ADR 0019](0019-durable-writes.md) (log and checkpoints),
[ADR 0024](0024-whole-graph-distribution.md) (scope),
[ADR 0025](0025-etcd-control-plane.md) (control plane),
[ADR 0026](0026-ownership-epochs-and-fencing.md) (epochs and fencing),
[ADR 0028](0028-planned-migration-and-bounded-cutover.md) (migration copy),
[ADR 0029](0029-migration-transport-trust-boundary.md) (internal listener),
and ADRs 0033 to 0037, merged in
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
   - **How the leader knows a node's mode.** Each node states in its own
     registration whether it runs in the token-less migration mode. That
     field is self-reported, so it guards against operator error, not
     against a compromised node; the etcd roles are the control against
     the latter.
   - **An unexpected `auth disable` at runtime** (ADR 0035 decision 1). A
     node that finds etcd authentication turned off without the
     operator's rollback record stops as on a lost lease. For replication:
     - a leader stops committing and stops answering fetches. Its
       replicas get no new freshness points, so their replica reads stop
       within their bound (ADR 0044);
     - a replica stops fetching and stops serving replica reads. The
       leader removes it from `in_sync` after the lag timeout, like any
       unreachable member.

     ADR 0035 bounds detection at 10 s after etcd applies the disable (a
     5 s probe plus a 5 s request timeout), plus the drift margin, on the
     node's own monotonic clock. On detection the node fails closed: it
     stops serving and stops every etcd write, keep-alives included. This
     is a second stop trigger beside the lease deadline; it does not
     change the clock arguments of ADRs 0043 and 0044. The end-to-end test
     that ADR 0035 requires, from `auth disable` to the node stopping,
     includes a leader with replicas. It measures the time to the leader's
     last commit and last fetch answer, and to a replica's last replica
     read.
   - **No replication token; what every node can read.** Every node can
     read every Knotrel key: the `knotrel-read` role of ADR 0035
     decision 3, and a compromised node in ADR 0037 decision 6 (as amended
     by ADR 0045 decision 8). That
     includes the replica-set records and the transfer token of any move in
     progress ([ADR 0028](0028-planned-migration-and-bounded-cutover.md)),
     the only secret a node can read (ADR 0033 decision 7).
     Replication therefore uses no bearer token. A fetch is authorized only
     by three things:
     - the peer's certificate (ADR 0034);
     - the certificate's binding to the peer's live registration
       (ADR 0033);
     - the peer's membership in `replicas`, a record that only the leader
       writes.

     Reading a replica-set record or a transfer token gives no access to a
     replication stream. No later change may add a replication secret
     stored in etcd.
   - **What excludes a replica from the data stream.** It is membership in
     `replicas` and `in_sync`, a record that only the leader writes and
     that every fetch checks. The certificate binding to a live
     registration is a second check, not an exclusion mechanism. It is never lease expiry. etcd does not authorize lease
     keep-alives (ADR 0033 decision 7), so a registration can stay live
     after a user delete, until a root lease revoke. A keep-alive cannot
     revive a lease that root has revoked, but a node that keeps its etcd
     user can register again with a new lease. The registration check above
     is therefore a condition, not the mechanism that excludes.

     **What a compromised leader can do to its own replicas.** Under the
     trust assumptions of ADR 0037 decision 6, as amended by ADR 0045
     decision 8 (etcd, root, the PKI and
     operator records trusted; the attacker holds one node's credentials
     and runs arbitrary code), the guarantees of this ADR hold only for
     honest leaders. As the owner, a compromised node can already falsely
     acknowledge, corrupt, lose or fabricate the data of the graphs it
     owns, and every graph it replicates is disclosed to it. Toward the
     replicas of its graphs it can:
     - send arbitrary records, or report false commit positions, epochs or
       in-sync sets.
       Replicas trust the leader's content, as clients trust the owner's.
       A replica read then serves what that leader would serve, and its
       freshness proof (ADR 0044) rests on the leader's honesty;
     - make a replica truncate records above the commit position the
       replica learned. A truncation below it is refused (decision 7,
       INV-4): the replica stops and keeps its files;
     - remove replicas from `replicas` or `in_sync`, list an accomplice,
       or set the lossy-failover consent, for the graphs it owns (ADR 0042
       decision 6);
     - send large answers. The replica's resources for the graph are
       bounded as for any replica (ADR 0041), and the implementation
       bounds the size of a fetch answer it accepts.

     It cannot:
     - touch the replica node's other graphs: an answer applies only to the
       graph it names, at the epoch the replica learned;
     - make the replica claim, serve as owner, or write any etcd key;
     - act as the leader of a graph it does not own. The replica connects
       only to the internal URL in the current owner's registration, and
       checks the certificate against it.

     On the 1.5 layout, until #409, any compromised node can also add
     itself to any replica set (decision 9).

     **The three revocation outcomes of ADR 0033 decision 6.** All three
     were verified on a 3-member etcd; none carries a time guarantee. For a
     node that is a replica:
     - *stop service* (a root lease revoke only) is temporary: its
       registration lapses, so the leader removes it from `in_sync`. It may
       register again while its etcd user exists, and catch up again
       while it is still in `replicas`;
     - *revoke ownership* (removing its `knotrel-write` role, then a lease
       revoke) stops it from claiming. On the 1.8.0 roles it keeps
       `knotrel-node-<id>`, so it can still register. Under #409, revoking
       ownership removes its `n/<id>/` role, which also stops its
       registration and, with ADR 0043, its liveness writes. A replica owns nothing, and its data stream
       still stops only through the next step;
     - *removal from the data stream* is the replication-specific step: the
       leader, or the operator through the leader, removes it from
       `replicas` and `in_sync` in one transaction (event `replica_remove`).
       Its next fetch is refused, whatever its lease or registration. The
       admin routes list the replica sets that name a node, so the operator
       can remove it from all of them;
     - *full exclusion* is ADR 0033's, and only it stops the node from
       registering, since a revoked lease cannot be revived by keep-alives:
       user deleted, lease revoked, the
       etcd members restarted to cut its open watches, then its
       certificates and network access removed. It comes together with
       removal from every replica set. Until the members restart, an open
       watch keeps showing it control-plane changes. That is a read-only
       exposure, which does not affect fencing.
9. **etcd keys (depends on ADRs 0035, 0037, 0045 and 0047, #409).**
   - **1.5 layout** (in use until #409 lands). The record is
     `/knotrel/replicas/<graph>`, written only by the leader, inside the
     `knotrel-write` grant of ADR 0035. Replicas write no key
     for replication. **Open risk until #409 (ADRs 0037 and 0045):**
     `knotrel-write` covers this key for every node, so a compromised node
     can add itself to any graph's replica set. It then receives the
     graph's data stream and becomes a promotion candidate. This is the
     same class of risk as a self-chosen migration destination (ADR 0033
     decision 7; threat T8.17 in ADR 0034), and it closes with the same
     change: per-node write isolation (ADR 0037), with the reader rule of
     [ADR 0045](0045-signed-handover-receipts.md) decision 2, which
     replaces ADR 0037 decision 4. Under
     that rule, a node's record counts only when its creation, a receipt
     signed by the previous holder, or an operator record justifies it.
   - **#409 layout.** The replica set is a field of the owner's record
     `n/<owner>/graphs/<graph>`. The keys replication relies on:
     - `n/<owner>/graphs/<graph>`: the owner's record, with the replica
       set and, when the owner received the graph by a handover, the
       signed receipt field of ADR 0045 decision 1;
     - `/knotrel/admin/keys/<node>/<kid>`: the operator's registry of node
       signing keys, which every reader uses to verify receipts (ADR 0045
       decision 3);
     - `/knotrel/admin/operator/<graph>/<epoch>`: the operator records
       of [ADR 0047](0047-operator-records-by-epoch.md), one per graph and epoch. Each names a node x and
       an epoch e, and justifies x's record received at e + 1. The epoch
       x serves and fences at is above e and above the epoch of every
       stored record of the graph (ADR 0047 decision 2). One rule covers
       its three kinds:
       - `promotion`: a manual promotion (ADR 0042 decision 6);
       - `adoption`: an adoption (ADR 0031);
       - `anchor`: a holder kept justified when a signing key is revoked.
         Revocation anchors a receipt only when the key's owner confirms it
         from its signed log, or the operator confirms the holder. A holder
         that nobody confirms is stopped instead (its lease and write role
         revoked, and its deadline passed) before the key is revoked, and
         its graph waits for an explicit adoption. Nothing is anchored
         silently (ADR 0047 decision 6).

       The operator tool replaces a record only when its candidate did not
       complete: no justified record of the graph was received after
       e + 1, and none received at e + 1 belongs to another node (ADR 0047
       decision 2). An incomplete promotion or adoption therefore never
       removes the justification of an earlier owner. The epochs nodes
       serve at only grow; readers show a lower epoch only for a holder
       stopped before a revocation, while no node serves the graph
       (ADR 0047 decision 3);
     - `/knotrel/admin/layout`: the layout identifier that every receipt
       names (ADR 0045 decision 4).

     Replicas write none of them. A promotion is a change of owner that
     the old owner does not sign, so it needs a justification of its own,
     defined in [ADR 0042](0042-promotion-and-fencing.md) decision 6: the
     operator record for a manual promotion; for automatic failover, a
     decision still to be made before #412.

   - **Which layout ships.** The maintainer wants #409 (ADR 0037) in
     1.8.0, as a priority. Replication writes no control-plane key in
     1.8.0: its 1.8.0 deliverable is this design.
     - *Planned: #409 ships in 1.8.0, or in 1.9.0 before replication.*
       Replication then uses only the #409 layout: the replica set is a
       field of `n/<owner>/graphs/<graph>`. The 1.5-layout risk above never
       ships, and #409's offline rewrite needs no replica keys.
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
    Replication emits them on the log target that the identity ADRs define
    for cluster mode, `knotrel::audit::cluster`. That target is separate
    from `KNOTREL_AUDIT`, because the actor is the node's etcd identity,
    not a gateway subject.

    **Fields.** Events use that target's fields, at INFO level:
    - `event`, in snake_case;
    - `node`, `graph`, `epoch`;
    - `revision`, the etcd revision of the transaction;
    - `outcome`: `applied`, `refused` or `lost`;
    - `reason`.

    The target is the category, so there is no category field.
    Replication adds fields only where an event needs them: `tenant`,
    `peer`, `from` and `to` positions, `mode` (`manual` or `automatic`),
    `accept_data_loss`, `lag`. Each event is written by the node that
    performs the transition.

    | Event | Written by | When |
    | --- | --- | --- |
    | `replication_enable`, `replication_change`, `replication_disable` | leader | the `replication` setting is applied |
    | `replica_add`, `replica_remove` | leader | a member joins or leaves `replicas` |
    | `in_sync_shrink`, `in_sync_expand` | leader | a member leaves or rejoins `in_sync`, with `reason`: lag timeout, expired registration, caught up |
    | `commit_blocked`, `commit_unblocked` | leader | ADR 0039 decision 4 |
    | `lag_refusal_start`, `lag_refusal_end` | leader | ADR 0039 decision 6 |
    | `truncate` | replica | decision 7, with `from` and `to` |
    | `lost_acknowledged_write` | rejoining old leader | ADR 0041 decision 7, one event per range, with the count |
    | `promote_request`, `promote` | receiving node, candidate | ADR 0042 decisions 1, 2 and 5, with `mode` and `accept_data_loss` |
    | `demote` | old leader | it rejoins as a replica of a later epoch |
    | `switchover_start`, `switchover_commit`, `switchover_abort` | leader, target | ADR 0042 decision 4 |
    | `peer_refused` | leader | a fetch refused on the internal listener, aggregated per peer and reason, the same event the identity ADRs define |

    **What the audit cannot do.** A compromised node can omit or falsify
    its own events. The events of the other nodes, and etcd's own record
    of each transaction's revision, are the cross-check. With #409, every
    transition is also a key under its author's name.

## Invariants

These are the properties that the implementation must keep and that the
history checker tests (Verification). They hold for honest nodes. A
compromised leader can break them for the graphs it owns, and only those
(decision 8; ADR 0037 decision 6, as amended by ADR 0045 decision 8). They are stated for one replicated
graph g.

**Notation.**

| Symbol | Meaning | Where it lives |
| --- | --- | --- |
| E | the catalog epoch of g | etcd: catalog entry (1.5 layout) or the epoch of the current record under ADR 0045 decision 2 (#409) |
| claim(n, e) | node n's ownership claim at epoch e, bound to n's lease | etcd: `claims/<g>` or `n/<n>/claims/<g>` |
| RS^r | the replica-set record at etcd revision r: `replicas`, `in_sync` (written I^r), `ack`, `min_in_sync`, `epoch` | etcd: `replicas/<g>` or a field of the current record (ADR 0045 decision 2) |
| L_n | node n's log: records with a position and an epoch tag | n's data directory |
| S_n, A_n | n's synced position and applied position | n, reported to the leader on each fetch |
| K_e | the commit position of epoch e, known to the leader ℓ_e | ℓ_e's memory, sent in every fetch answer |
| D_n | n's local lease deadline (ADR 0026 decision 4) | n's monotonic clock |
| ack(w, p) | the client received success for write w, committed at position p | the client's history |

`min_in_sync` counts the leader: with `min_in_sync` = 2, a commit needs the
leader and at least one replica
([ADR 0039](0039-replication-acknowledgement-levels.md) decision 1).

**INV-1. Commit.** The leader ℓ of epoch e makes position p committed, and
then visible and acknowledged, only when all of these hold at the moment
of the decision:

- *Ownership:* claim(ℓ, e) exists in ℓ's last successful renewal, E = e,
  and now < D_ℓ. The deadline is checked again before each answer.
- *At `in_sync`:* let r be the newest revision of RS that ℓ has confirmed
  in epoch e (INV-5). Then |I^r| ≥ `min_in_sync`, and every member m of
  W = I^r ∪ pending additions (INV-5) has reported, in a fetch at epoch e,
  S_m ≥ p, with its record at p carrying the same epoch tag as ℓ's.
- *At `leader`:* S_ℓ ≥ p, and the write was admitted under the lag limits
  of [ADR 0039](0039-replication-acknowledgement-levels.md) decision 6.

Postconditions: K_e := p, and K_e only grows within epoch e. The leader
sends K_e in every fetch answer. A replica applies records only up to the
K_e it has learned, so A_n ≤ K_e.

**INV-2. Preservation of acknowledged writes.** At level `in_sync`: if
ack(w, p) happened in epoch e, then for every epoch e' ≥ e, the leader of
e' holds w at position p with its original epoch tag, and no node ever
serves a state at a position ≥ p without w. At level `leader`: an
acknowledged write can be lost only through a promotion with consent
([ADR 0042](0042-promotion-and-fencing.md) decision 8). The lost writes
are exactly those with positions in (S_X, p_max], where X is the promoted
replica and p_max the old leader's last acknowledged position. Their
number is bounded by ADR 0039 decision 6. INV-2 follows from INV-1, INV-3
and INV-5.

**INV-3. Promotion.** Node X becomes the leader of epoch e + 1 only by one
etcd transaction T_p with these preconditions:

1. E = e;
2. no claim exists for g (the old leader released it, or etcd expired its
   lease);
3. RS is at the revision r compared in T_p, and X ∈ I^r. Alternatively,
   the promotion has the consent of [ADR 0042](0042-promotion-and-fencing.md)
   decision 8, and X ∈ `replicas`^r;
4. no migration of g is in `cutover`;
5. X recorded epoch e + 1 in its data directory before T_p;
6. under #409, X's record at e + 1 is justified for readers as ADR 0042
   decision 6 states (ADR 0045 decision 2), and "no claim" means no
   claim of the current record's node at E. X's record is received at
   e + 1, and the epoch X records, serves and fences at is above e and
   above the epoch of every stored record of g (ADR 0047 decision 2). It
   is e + 1 unless a stored record shows a higher epoch; under #409, read
   e + 1 as that epoch in this invariant.

Postconditions: E = e + 1, the owner is X, claim(X, e + 1) exists,
I = {X}, and `replicas` holds the old set without X, plus the old leader.

Serving condition: at `in_sync`, X acknowledges nothing until
|I| ≥ `min_in_sync` in epoch e + 1, and K_{e+1} ≥ S_X, which re-commits
every record X holds.

Why T_p is safe:

- *No two leaders.* ℓ_e serves only while now < D_ℓ. D_ℓ ends before etcd
  expires ℓ_e's lease, by the drift margin (ADR 0026, ADR 0029 condition
  5). T_p needs that lease gone.
- *Completeness.* Once claim(ℓ_e, e) is gone, ℓ_e can no longer write RS,
  so I^r is the final in-sync set of epoch e. By INV-1 and INV-5, every
  record committed in epoch e was synced on a superset of I^r, so X holds
  it. Earlier epochs follow by induction: ℓ_e started epoch e from a log
  that held every earlier commit.

**INV-4. Truncation of divergent logs.** A replica m truncates only on a
`diverged(p)` answer from the leader ℓ of its current epoch e', and only
when all of these hold:

1. m has learned e' and refuses every older epoch;
2. ℓ's log holds a record at p with epoch tag t, and no record after p
   with tag t;
3. m's record at p also has tag t, and m's next record has tag t' ≠ the
   tag of ℓ's next record;
4. K_m ≤ p, where K_m is the highest commit position m has learned.

Postconditions: L_m ends at p. The truncated records are in the quarantine
file, never applied and never replayed, and an audit event records the
range. A_m is unchanged, because A_m ≤ K_m ≤ p.

If condition 4 fails, m stops and keeps its files: an invariant was
broken. Why a truncated record was never committed: a record committed in
epoch t is on every member of the in-sync set at its commit. By INV-3,
that includes ℓ, at the same position and with tag t. That contradicts
condition 3.

**INV-5. Concurrent changes of the in-sync set.** Only ℓ_e writes RS during
epoch e. Each write is a transaction that compares RS's revision, E = e
and the existence of claim(ℓ_e, e).

- *Shrink:* removing m (I^r → I^{r+1}). ℓ stops waiting for m only after
  the transaction is confirmed. If its outcome is unknown, ℓ keeps waiting
  for m until it reads RS again.
- *Expand:* adding m. ℓ holds g's write lock from the check S_m ≥ K_e
  (with matching epoch tags) until the transaction's outcome is known. No
  commit is decided in between. From the moment ℓ sends the transaction,
  ℓ waits for m, a pending addition, whatever the outcome, until it reads
  RS again.
- *Hence:* the set W that a commit waits for is always a superset of
  I^r', for the newest revision r' that etcd might hold.
- *Shrink or expand racing a promotion:* T_p requires that no claim
  exists, and every RS write requires claim(ℓ_e, e). etcd orders the two
  transactions, so either the RS write lands first and T_p compares its
  revision, or T_p lands first and the RS write fails.
- *Racing a commit:* a commit decided on W before a shrink is confirmed
  waited for the removed member too.
- *Expand racing a commit:* excluded by the write lock.

**INV-6. Epochs.**

- Every message carries its epoch. A node refuses messages from an epoch
  older than one it has learned.
- E only grows.
- Each record's epoch tag is the epoch of the leader that appended it.
- A leader never appends below K_e, and never rewrites its own log.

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
- **Invariants.** The checker tests INV-1 to INV-6 on every history.
  - Audit events carry each etcd revision of RS and of the catalog, so the
    checker reconstructs RS^r and E.
  - Fetch traces give S_n, K_e and the epoch tags.
  - Client histories give ack(w, p).
  - INV-5 has dedicated schedules: a shrink, an expand and a promotion
    interleaved with commits at every step, with the transaction outcome
    lost.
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
  stay Experimental. They become Stable only once the production gate
  ([#413](https://github.com/knotrel/knotrel/issues/413)) has actually been
  passed and the maintainer has decided so explicitly.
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
- **ADR 0037 (#414) and #409:** the key layout of decision 9. Replicas
  write no key and hold no claim, so ADR 0037 needs no replica namespace.
- **[ADR 0045](0045-signed-handover-receipts.md):** which records readers believe (replacing ADR 0037
  decision 4), the receipt field and the operator key registry of
  decision 9, and the justification of a promotion in ADR 0042
  decision 6.
- **[ADR 0047](0047-operator-records-by-epoch.md) (#435):** the operator records of decision 9, keyed by
  graph and epoch, which replace ADR 0045 decision 2.3, and the revocation
  anchoring they use.

## Decided questions

Decided by the maintainer on 2026-12-17. The alternatives and their
consequences are in the history of
[#415](https://github.com/knotrel/knotrel/pull/415).

- **Q1. Protocol: (a).** Log shipping of the per-graph WAL, with the
  leader and the in-sync set in etcd.
- **Q2. Epoch: (a).** An epoch tag in every record.
- **Q3. Internal TLS: (a).** `mutual` is required for replicated graphs.
- **Q4. `source_managed` graphs: (a).** Out of scope.
- **Q5. Checker: (a).** A Rust checker, with the deterministic simulation.
