# ADR 0039: acknowledgement levels, visibility, RPO and RTO of replicated graphs

Status: Accepted on 2026-12-17 (knotrel/knotrel#415). The maintainer
chose option A for Q1 to Q6. The same decision made `in_sync` the default,
with `min_in_sync` = 2 counting the leader, required an explicit operator
choice for `leader`, and asked for separate durability and availability
guarantees and a stated enforcement of the loss bound (decisions 1, 5
and 6). Issue: [#403](https://github.com/knotrel/knotrel/issues/403),
design for [#162](https://github.com/knotrel/knotrel/issues/162) and
[#412](https://github.com/knotrel/knotrel/issues/412). Implemented
for 1.9.0 as amended by ADR 0056, with manual promotion only.

Amended on 2026-12-29 by
[ADR 0056](0056-replicated-commits-and-the-turn.md): the leader does not hold the write lock until the commit
(decision 2), and reads continue while a commit is blocked (decision 4).

Related: [ADR 0038](0038-per-graph-replication-protocol.md) (protocol),
[ADR 0040](0040-read-consistency-from-replicas.md) (reads),
[ADR 0041](0041-replica-lifecycle-and-placement.md) (lifecycle),
[ADR 0042](0042-promotion-and-fencing.md) (promotion),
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

1. **Two acknowledgement levels per graph.** The level is part of the
   graph's `replication` setting
   ([ADR 0041](0041-replica-lifecycle-and-placement.md) decision 1), and
   only a record update changes it. Each change emits an audit event
   ([ADR 0038](0038-per-graph-replication-protocol.md) decision 11).
   - **`in_sync` is the default.** Enabling replication without naming a
     level gives `in_sync`. A write succeeds only after every member of the
     in-sync set has synced its record, the leader included. The set must
     also have at least `min_in_sync` members (ADR 0038 decision 6 and
     INV-1).
   - **`min_in_sync` counts the leader.** It is the number of copies,
     leader included, that must have synced each acknowledged write. The
     default and the minimum is 2: the leader and at least one replica. A
     value of 1 is refused, because it would make `in_sync` acknowledge on
     the leader alone. That is level `leader`, which must be chosen by
     name.
   - **`leader` needs an explicit operator choice.** It is set only by
     naming `ack: "leader"` in the setting, never by default and never as
     a fallback. A write succeeds after the leader's own sync, and replicas
     follow asynchronously, within the limits of decision 6.

   There is no per-request override.
2. **Visible only after commit at the graph's level.** This extends
   ADR 0019 decision 3. The order becomes:
   1. the record is committed at the graph's level;
   2. the change becomes visible;
   3. the answer is sent.

   The leader keeps the graph's write lock until the commit. Group commit
   (ADR 0019 decision 4) carries over: the jobs queued on the graph are
   applied in order, each with its own record, and one replication round
   commits them all. For `leader`, this is exactly ADR 0019. For `in_sync`,
   reads and writes of the graph wait for the slowest in-sync member, until
   the lag timeout removes it.
3. **A replica acknowledges after its own sync.** It reports a synced
   position, never a received one. The `always` policy of ADR 0019
   decision 4 applies on every copy.
4. **When a commit cannot complete.** This can happen at level `in_sync`.
   - **Trigger.** The in-sync set falls below `min_in_sync` while records
     are applied and synced on the leader but not committed. The applied
     state cannot be rolled back: engines have no undo.
   - **What the graph answers.** Until the commit completes, it answers new
     writes, and the reads behind them, with 503 `replication_unavailable`
     and `Retry-After`. They are refused before admission, so nothing is
     applied (ADR 0027 decision 4). Writes already waiting get 503
     `commit_unconfirmed` when their deadline passes. Their outcome is
     unknown, and a client retries them with the same `Idempotency-Key`.
   - **How it ends.** The commit completes when a replica catches up and is
     added back. Otherwise the leader loses its claim, and the next leader
     decides ([ADR 0042](0042-promotion-and-fencing.md)).
   - **Outside a blocked commit.** When no commit is pending and the set is
     below `min_in_sync`, new writes are refused with the same 503, and
     reads keep being served.
5. **Guarantees, stated separately for durability and availability.**

   **Durability:** acknowledged writes lost, per failure.

   | Level, copies | One node lost, disk included | Leader lost, a replica promoted | Every copy that holds a write lost |
   | --- | --- | --- | --- |
   | unreplicated durable (1 copy) | everything since the last backup, unless the disk is recovered and adopted (ADR 0031) | — | the same |
   | `leader`, 2 or 3 copies | 0 if a replica was lost; if the leader was lost, see the next column | **not zero**: the acknowledged writes beyond the promoted replica's synced position, at most the bound of decision 6, and only with consent (ADR 0042 decision 8) | everything since the last backup |
   | `in_sync`, 2 or 3 copies | 0 | **0**: an in-sync replica holds every acknowledged write (INV-2) | everything since the last backup |

   - **What "0" assumes.** At least one in-sync copy survives with its
     disk, and the faults stay within the deployment conditions: synced
     writes reach the disk, and clock rates stay within the drift margin
     (ADR 0029).
   - **`leader` is never zero-loss.** The documentation, the API reference
     and the admin routes never describe it so.

   **Availability:** what keeps being served, per failure.
   [ADR 0041](0041-replica-lifecycle-and-placement.md) decision 10 gives
   the same matrix by copy count.

   | Level, copies | One replica lost | Every replica lost | Leader lost |
   | --- | --- | --- | --- |
   | `leader`, 2 copies | writes continue until a lag limit is reached, then they are refused (decision 6); reads continue | same | unavailable until a promotion (with consent) or the leader's return |
   | `leader`, 3 copies | writes and reads continue while the other replica keeps up | writes continue until a lag limit is reached, then they are refused; reads continue | same |
   | `in_sync`, 2 copies | writes refused (below `min_in_sync`); reads continue | same | unavailable until a promotion of the in-sync replica |
   | `in_sync`, 3 copies | writes continue after the lag timeout removes the lost replica; reads continue | writes refused; reads continue | unavailable until a promotion |

   **Recovery time (RTO).** It is made of these terms, each measured in #190:
   - *Manual promotion (1.9.0):* the operator's decision, plus the end of
     the old lease, plus the promotion transaction, plus re-replication up
     to `min_in_sync`.
   - *Automatic failover (1.10.0):* the end of the old lease, plus the
     promotion transaction, plus re-replication.
   - *The end of the old lease:* at once after a graceful release;
     normally its expiry, one time-to-live after the last keep-alive; or a
     root `lease revoke`.

   No time is promised (ADR 0021 decision 8, and the maintainer's rule
   against time guarantees that tests have not shown). etcd does not
   authorize lease keep-alives (ADR 0033 decision 7), so a failed leader's
   lease can be kept alive by any holder of an accepted client
   certificate. That blocks promotion until a root `lease revoke`. Safety
   is unaffected (ADR 0042 decision 5;
   [ADR 0043](0043-leader-liveness-key-for-fencing.md) proposes a design
   that removes this dependency). Clients also have to follow the hint to
   the new leader (ADR 0027 decision 7).
6. **How the loss bound of level `leader` is enforced.**
   - **What is measured.** The leader measures, under the graph's write
     lock, the lag of its most advanced replica. Let S* be the highest
     synced position that any member of `replicas` has reported in a fetch
     of the current epoch, or the epoch's start if none has. Three
     measures:
     - *records:* the number of log records in (S*, S_ℓ];
     - *bytes:* the log bytes of those records;
     - *time:* the time, on the leader's monotonic clock, since the oldest
       of those records was synced on the leader. It is zero when there are
       none.
   - **Three limits,** with initial values to be checked in qualification:
     `KNOTREL_CLUSTER_REPLICA_MAX_LAG_RECORDS` (10 000),
     `KNOTREL_CLUSTER_REPLICA_MAX_LAG_BYTES` (64 MiB) and
     `KNOTREL_CLUSTER_REPLICA_MAX_LAG_MS` (5 000).
   - **When a limit is reached.** If any measure is at or above its limit,
     the leader refuses the write before admission with 503
     `replication_lagging` and `Retry-After`. Nothing is applied, as in
     ADR 0027 decision 4. Reads continue, and writes are admitted again as
     soon as the measures fall below the limits. A refusal and the end of
     a refusal period each emit an audit event.
   - **The resulting bound.** Limits are checked at admission, and a group
     commit can add the jobs already admitted. So the acknowledged writes
     that no replica holds are at most:
     - the record limit plus one group commit's records;
     - the byte limit plus one group commit's bytes;
     - the writes of the time limit plus one commit duration.

     This bound is the RPO of level `leader` at a promotion with consent,
     whichever replica is promoted, provided it is the most advanced one.
     The admin route of ADR 0042 decision 2 shows each candidate's
     position, so the operator can choose it.
   - **When every replica is unavailable.** No replica fetches, so S*
     stops. The time measure reaches its limit within the time limit, and
     writes are refused from then on. The RPO stays at the bound above.
     The graph never continues on the leader alone by itself.
   - **Continuing alone takes a choice.** To keep writing on the leader
     alone, the operator disables replication (`replicas: 0`), which
     emits an audit event. The graph is then an unreplicated durable
     graph. Its RPO is the leader's disk: the writes since the last backup
     if that disk is lost. Re-enabling replication bootstraps new replicas
     ([ADR 0041](0041-replica-lifecycle-and-placement.md) decision 3).
   - **Level `in_sync` needs no lag limit for its bound.** Its commit rule
     already gives RPO 0. When every replica is unavailable, writes are
     refused because the set is below `min_in_sync` (decision 4).
7. **What the operator sees.** Each replicated graph exposes:
   - its level, `min_in_sync` and the in-sync set;
   - per replica, the synced and applied positions, the lag in records and
     bytes, and the time since the replica's last acknowledgement;
   - counters of commits blocked under decision 4.

   At a manual promotion, the admin route shows the candidate's position
   and whether it is in the in-sync set. When the leader is lost, the exact
   loss at level `leader` is unknown to Knotrel. It is bounded by
   decision 6, and the admin answer says so.
8. **Idempotency across a promotion.** The idempotency window travels in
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
  ([ADR 0042](0042-promotion-and-fencing.md) decision 4).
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

With the checker of [ADR 0038](0038-per-graph-replication-protocol.md):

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
  elections to be safe, which conflicts with ADR 0038. Rejected.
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

## Decided questions

Decided by the maintainer on 2026-12-17, all option (a). The alternatives
and their consequences are in the history of
[#415](https://github.com/knotrel/knotrel/pull/415).

- **Q1. Levels:** `leader` and `in_sync`, with `in_sync` the default.
- **Q2. Visibility:** only after commit at the graph's level.
- **Q3. Replica acknowledgement:** after the replica's fsync.
- **Q4. `min_in_sync`:** 2, counting the leader.
- **Q5. Per-request override:** none.
- **Q6. RTO:** given as terms, with the values measured in #190.
