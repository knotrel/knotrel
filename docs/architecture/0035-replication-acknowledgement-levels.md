# ADR 0035: acknowledgement levels, visibility, RPO and RTO of replicated graphs

Status: **Proposed** on 2026-12-17, awaiting the maintainer's approval.
Issue: [#403](https://github.com/knotrel/knotrel/issues/403), design for
[#162](https://github.com/knotrel/knotrel/issues/162) and
[#412](https://github.com/knotrel/knotrel/issues/412). Nothing in this ADR
is implemented. Open questions at the end, Q1 to Q6.

Related: [ADR 0034](0034-per-graph-replication-protocol.md) (protocol),
[ADR 0036](0036-read-consistency-from-replicas.md) (reads),
[ADR 0037](0037-replica-lifecycle-and-placement.md) (lifecycle),
[ADR 0038](0038-promotion-and-fencing.md) (promotion),
[ADR 0019](0019-durable-writes.md) (visibility after durability,
idempotency), [ADR 0021](0021-backup-restore-and-format-upgrade.md)
(RPO and RTO are measured, not promised),
[ADR 0027](0027-owner-routing-and-no-effect-answers.md) (answers).

## Context

ADR 0019 decision 3 fixes the order for a durable graph: the record is
synced, then the change becomes visible, then the answer is sent. It is
synced under the write lock, so no reader sees a change that a crash
could lose. With replicas, "durable" also has to say on which nodes a
record is synced before a client is told it succeeded. #162 and #403
require RPO and RTO to be stated per level, and forbid presenting
asynchronous replicas as zero-loss.

The lease settings these RTOs depend on are the 1.5 defaults, which the
maintainer kept on 2026-12-10: a 10 s time-to-live, a renewal every 3 s,
and a 10 % drift margin.

## Decision

1. **Two acknowledgement levels per graph**, set in the graph's
   `replication` setting (ADR 0037 decision 1) and changed only by a record
   update:
   - **`in_sync`** (the default when replication is enabled): a write
     succeeds only after the leader and every member of the in-sync set
     have synced its record, and the set has at least `min_in_sync` members
     ([ADR 0034](0034-per-graph-replication-protocol.md) decision 6).
     `min_in_sync` defaults to 2: the leader and one replica (Q4).
   - **`leader`**: a write succeeds after the leader's own sync, as for an
     unreplicated durable graph. Replicas follow asynchronously.

   There is no per-request override in 1.9.0 (Q5).
2. **Visible only after commit at the graph's level.** This extends
   ADR 0019 decision 3. The order becomes:
   1. the record is committed at the graph's level;
   2. the change becomes visible;
   3. the answer is sent.

   The leader keeps the graph's write lock until the commit. Group commit
   (ADR 0019 decision 4) carries over: the jobs queued on the graph are
   applied in order, each with its own record, and one replication round
   commits them all. For `leader` this is exactly ADR 0019. For `in_sync`,
   reads and writes of that graph wait for the slowest in-sync member, until
   the lag timeout removes it (Q2).
3. **A replica acknowledges after its own sync.** It reports a synced
   position, never a received one. The `always` policy of ADR 0019
   decision 4 applies on every copy (Q3).
4. **When a commit cannot complete.** This can happen at level `in_sync`.
   - **Trigger.** The in-sync set falls below `min_in_sync` while records
     are applied and synced on the leader but not committed. The applied
     state cannot be rolled back: engines have no undo.
   - **What the graph answers.** Until the commit completes, the graph
     answers new writes, and the reads behind them, with 503
     `replication_unavailable` and `Retry-After`. These requests are
     refused before admission, so nothing is applied (ADR 0027
     decision 4). The writes already waiting get 503 `commit_unconfirmed`
     when their deadline passes. Their outcome is unknown, and a client
     retries them with the same `Idempotency-Key`.
   - **How it ends.** The commit completes when a replica catches up and is
     added back. Otherwise the leader loses its claim, and the next leader
     decides (ADR 0038).
   - **Outside a blocked commit.** When no commit is pending and the set is
     below `min_in_sync`, new writes are refused with the same 503, and
     reads keep being served.
5. **What is promised, per level.** The RPO below counts acknowledged
   writes lost. The RTO runs until the first acknowledged write on the new
   leader.

   | Level | Acknowledged when | RPO if an in-sync replica is promoted | RPO if every in-sync copy is lost | RTO, manual (1.9.0) | RTO, automatic (1.10.0) |
   | --- | --- | --- | --- | --- | --- |
   | none (durable, 1.4–1.8) | leader synced | — | 0 if the owner's disk survives and is adopted; else back to the last backup | the owner's return or an adoption, both operator-driven | — |
   | `leader` | leader synced | **not zero**: the writes acknowledged and not yet synced on the promoted replica, at most the lag bound of ADR 0037 decision 6 | back to the last backup, or adoption of a surviving disk | operator time + lease expiry (≤ 10 s after a crash, 0 after a graceful release) + promotion | only with the opt-in of ADR 0038 Q2; then as `in_sync`, with the same RPO as manual |
   | `in_sync` | leader and every in-sync member synced, at least `min_in_sync` copies | **0** | back to the last backup, or adoption of a surviving disk | operator time + lease expiry + promotion | lease expiry (≤ 10 s) + promotion and re-replication; expected 10–15 s, measured in #190 |

   - **The RTO depends on clients too.** In every row, clients still have
     to follow the hint to the new leader (ADR 0027 decision 7).
   - **What "0" means for `in_sync`.** At least one in-sync copy survives
     with its disk, and the faults stay within the deployment conditions
     (synced writes reach the disk; clock rates within the drift margin;
     ADR 0029).
   - **`leader` is never zero-loss.** The documentation, the API reference
     and the admin routes never describe it so.
   - **Numbers are criteria, not promises.** As in ADR 0021 decision 8,
     the RTO figures become criteria declared before collection in #190,
     not promises in the API contract.
6. **What the operator sees.** Each replicated graph exposes:
   - its level, `min_in_sync` and the in-sync set;
   - per replica, the synced and applied positions, the lag in records and
     bytes, and the time since the replica's last acknowledgement;
   - counters of commits blocked under decision 4.

   At a manual promotion, the admin route shows the candidate's position
   and whether it is in the in-sync set. When the leader is lost, the loss
   for level `leader` is unknown to Knotrel. It is bounded only by the lag
   limits, and the admin answer says so.
7. **Idempotency across a promotion.** The idempotency window travels in
   the log, so it is the same on every replica.
   - **At `in_sync`**, a write answered `commit_unconfirmed` or timed out
     and retried with the same key on the new leader returns its original
     outcome if it committed, and applies once otherwise. At-most-once
     holds (ADR 0027 decision 5).
   - **At `leader`**, a write that was acknowledged and then lost in a
     promotion loses its key too, so a retry applies it again. The
     documentation states this with the RPO.

## Interactions

- **Migration (ADR 0028).** A planned switchover waits for the target to
  have synced up to the final position P. It loses nothing at either level
  ([ADR 0038](0038-promotion-and-fencing.md) decision 4).
- **Owner loss (ADR 0031).** The table above replaces "no availability
  promise" for replicated graphs only.
- **Backups (ADR 0021).** Unchanged, and still mandatory. They bound the
  RPO when every copy is lost. The backup position exposure of ADR 0021
  decision 8 stays per graph.
- **Feeder (ADR 0012).** Not applicable: durable graphs have no feeder.
- **Residency (ADR 0020).** A blocked commit (decision 4) keeps the batch's
  growth reservation until the commit or the loss of the claim, as
  ADR 0023 decision 3 requires for a durable graph's commit.

## Compatibility

- Without replication, writes keep ADR 0019's behavior and latency.
- `replication_unavailable` is a new Experimental 503 code, given only by
  replicated graphs. `commit_unconfirmed` keeps its meaning from ADR 0027.
- A graph switched from `in_sync` to `leader` by a record update takes the
  new level for writes admitted after the update. A switch back to
  `in_sync` takes effect once `min_in_sync` members are in sync.

## Verification

With the checker of [ADR 0034](0034-per-graph-replication-protocol.md):

- At `in_sync`:
  - no acknowledged write is lost across any promotion;
  - no read returns a state that a later read, on any leader, contradicts;
  - writes refused with `replication_unavailable` leave the state,
    `state_version` and idempotency window unchanged on every copy.
- At `leader`, the writes lost at a promotion are exactly the acknowledged
  writes beyond the promoted replica's synced position. The checker
  measures them, and the lag bound limits them.
- Crashes of the leader:
  - after its sync and before replication;
  - after replication and before the answer;
  - after the answer.

  Also an in-sync replica crashing during a commit, and a commit blocked
  below `min_in_sync` that completes later.
- Idempotent retries after `commit_unconfirmed` across a promotion, at both
  levels.

## Qualification (#190 cells)

- **Write latency.** Median and p99, and throughput, of single writes and
  batches, for each level: unreplicated durable, `leader` with R = 1,
  `in_sync` with R = 1 and R = 2. Same hardware, the network RTT recorded.
- **Reads.** Read latency on the leader under a concurrent write load, per
  level, since readers wait for the commit (decision 2).
- **Data loss per level** at a forced promotion, under a steady write load
  (with #412): must be 0 for `in_sync`, and is reported for `leader`.

## Alternatives considered

- **Visible on the leader after its local sync, committed later.** Faster
  reads, but a reader could see a write that the next leader does not
  have. Rejected for `in_sync`, like visibility before durability in
  ADR 0019.
- **A majority-quorum level** (2 of 3 copies). It needs Raft-style
  elections to be safe, which conflicts with ADR 0034. Rejected.
- **Replica acknowledgement on receipt, before its sync.** Lower latency,
  but a correlated power loss could lose an acknowledged write. Rejected
  for 1.9.0 (Q3).
- **Roll back a batch that cannot commit.** Engines have no undo. Recovery
  from disk would bring the batch back from the leader's log. Rejected.

## Consequences

- At `in_sync`, every write of a replicated graph pays at least one network
  round trip and one remote sync. Group commit amortizes this under load.
- An `in_sync` graph with `min_in_sync` = 2 and one replica stops accepting
  writes while that replica is down. That is the price of RPO 0 with two
  copies. Three copies keep writes available through one loss.
- The API contract gains the levels, the replication fields and
  `replication_unavailable`, Experimental.

## Open questions for the maintainer

- **Q1. Which levels in 1.9.0.**
  - **Alternatives:**
    - (a) `leader` and `in_sync`;
    - (b) `in_sync` only;
    - (c) also a quorum level.
  - **Recommendation:** (a).
  - **Operational consequences:**
    - (a): operators choose between RPO 0 and lower latency, and `leader`
      is documented as lossy.
    - (b): simpler, but there is no asynchronous standby for
      latency-sensitive graphs.
    - (c): needs a different protocol (ADR 0034 Q1).
- **Q2. Visibility at `in_sync`.**
  - **Alternatives:**
    - (a) visible only after commit, holding the lock;
    - (b) visible after the leader's local sync.
  - **Recommendation:** (a).
  - **Operational consequences:**
    - (a): reads on a replicated graph wait for the replication round of
      the writes ahead of them.
    - (b): faster reads, but a reader can see a write that a promotion
      later loses, and "RPO 0" would apply to acknowledgements only, not to
      what readers saw.
- **Q3. When a replica acknowledges.**
  - **Alternatives:**
    - (a) after its fsync;
    - (b) on receipt.
  - **Recommendation:** (a).
  - **Operational consequences:**
    - (a): adds the replica's sync latency to every `in_sync` write.
    - (b): a power loss of the leader and the replica together loses
      acknowledged writes.
- **Q4. Default `min_in_sync`.**
  - **Alternatives:**
    - (a) 2;
    - (b) 1, as Kafka's default: keep writing on the leader alone.
  - **Recommendation:** (a).
  - **Operational consequences:**
    - (a): with one replica, a replica outage stops writes. Operators who
      want writes to continue choose R = 2.
    - (b): writes continue on a single copy, and the RPO silently falls to
      "the leader's disk" until the replica returns.
- **Q5. A per-request override of the level.**
  - **Alternatives:**
    - (a) none in 1.9.0;
    - (b) a request header that may only strengthen the level.
  - **Recommendation:** (a).
  - **Operational consequences:**
    - (a): one level per graph, easy to reason about and to qualify.
    - (b): more flexible, with more cells to qualify.
- **Q6. The RTO statement in the documentation.**
  - **Alternatives:**
    - (a) a formula, with the measured values from #190 and no promise;
    - (b) a target, such as "under 15 s at p99", promised in the API
      contract.
  - **Recommendation:** (a), consistent with ADR 0021 decision 8.
  - **Operational consequences:**
    - (a): operators size from measurements.
    - (b): a promise that depends on etcd and the network, which Knotrel
      does not control.
