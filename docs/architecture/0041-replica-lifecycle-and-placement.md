# ADR 0041: replica lifecycle, placement and memory cost

Status: **Proposed** on 2026-12-17, awaiting the maintainer's approval.
Issue: [#403](https://github.com/knotrel/knotrel/issues/403), design for
[#162](https://github.com/knotrel/knotrel/issues/162). Nothing in this ADR
is implemented. Open questions at the end, Q1 to Q6.

Related: [ADR 0038](0038-per-graph-replication-protocol.md) (protocol),
[ADR 0039](0039-replication-acknowledgement-levels.md) (levels),
[ADR 0042](0042-promotion-and-fencing.md) (promotion),
[ADR 0019](0019-durable-writes.md) (checkpoints and retention),
[ADR 0020](0020-memory-budgets-and-whole-graph-residency.md) and
[ADR 0023](0023-growth-reservation-and-reconciliation.md) (budgets),
[ADR 0028](0028-planned-migration-and-bounded-cutover.md) (migration copy),
[ADR 0030](0030-graph-creation-in-cluster-mode.md) (placement),
[ADR 0031](0031-owner-loss-and-catalog-cleanup.md) (quarantine).

## Context

A replica must start from a consistent state, follow the leader, and stay
close enough to be promoted. It costs memory and disk on another node, and
it must be placed where one failure does not take it together with its
leader.

- **Placement today.** 1.5 places graphs from advertised capacities, with
  `KNOTREL_CLUSTER_ANTI_AFFINITY=tenant` to spread a tenant's graphs. It
  has no notion of failure domain.
- **Memory budgets.** They are per node, at three scopes: global, tenant
  and graph (ADR 0020).
- **Log retention.** It keeps the log after the older of the two newest
  published checkpoints. Non-persisted holds keep segments that a backup or
  a migration is reading (ADR 0019 decision 7, ADR 0028 decision 2).

## Decision

1. **Enabling replication.**
   - **The setting.** A durable graph's record gains a `replication`
     setting: `replicas` (R, from 0 to 2 in 1.9.0, Q1), `ack` and
     `min_in_sync` ([ADR 0039](0039-replication-acknowledgement-levels.md)).
     It can be set at creation or by a record update (`PATCH`), and the
     leader applies it.
   - **When it is refused.** Before anything changes, with 409 and a code
     that names the reason, when:
     - the graph is not durable;
     - the capability gate of ADR 0038 is not met;
     - internal mTLS is off on the leader;
     - no placement satisfies decision 2.
2. **Placement.** The leader chooses the replica nodes from the advertised
   capacities, with these rules:
   - **Distinct nodes.** A replica is never on the leader's node, and never
     on the same node as another replica of the graph.
   - **Failure domains.** A node may advertise `KNOTREL_CLUSTER_ZONE` in its
     own registration. Placement prefers replicas in zones other than the
     leader's and each other's. With `KNOTREL_CLUSTER_REPLICA_ZONES=required`
     it refuses a placement that cannot achieve that (Q2). The label is
     written only by its node (ADR 0035), so a node can
     misstate only its own zone.
   - **Room.** The target must have room for the whole graph:
     - in memory, under its global budget and the tenant's budget on that
       node (decision 5);
     - on disk;
     - within `KNOTREL_CLUSTER_MAX_REPLICAS`, a per-node count of replicas,
       separate from `KNOTREL_MAX_GRAPHS` and `KNOTREL_TENANT_MAX_GRAPHS`
       (Q4).

     The target reserves that room before the copy starts, as a migration
     destination does (ADR 0028 decision 6).
   - **Draining nodes.** `KNOTREL_CLUSTER_ANTI_AFFINITY=tenant` keeps its
     meaning for leaders. A node with a drain in progress takes no new
     replica.
3. **Bootstrap.** It reuses the migration copy of ADR 0028 decision 2:
   1. **Copy the checkpoint.** The new replica copies the leader's newest
      published checkpoint, which carries the idempotency window.
   2. **Fetch the log.** It then fetches the records after it
      ([ADR 0038](0038-per-graph-replication-protocol.md) decision 5).
   3. **Mark the copy.** The local catalog marks the copy as a **replica
      copy**, with the graph's epoch and the leader's node ID. A replica
      copy:
      - is never adopted (ADR 0031);
      - is never served as a leader;
      - becomes a leader only by promotion
        ([ADR 0042](0042-promotion-and-fencing.md)).
   4. **Build the state.** The replica builds its in-memory state by
      replaying through the recovery path, which checks every recorded
      outcome (ADR 0019 decision 7). A mismatch fails the replica, never
      the leader. The leader removes a failed replica from `in_sync`, and
      the replica keeps its files for the operator.
4. **Catch-up and joining the in-sync set.** A new or returning replica is
   in `replicas` but not in `in_sync`. The leader adds it to `in_sync` only
   when its synced position reaches the commit position, under the graph's
   write lock (ADR 0038 decision 6).
   - Until then it is a candidate only for a promotion that accepts data
     loss ([ADR 0042](0042-promotion-and-fencing.md) decision 2).
   - Until then it does not count towards `min_in_sync`.
5. **Hot replicas, counted under the budgets.**
   - **Hot by default.** A replica keeps its applied state in memory, so a
     promotion needs no load (Q3).
   - **How the replica is counted.** Its accounted bytes count, on its own
     node, against:
     - the global budget;
     - the tenant's budget;
     - the graph budget, which a replica inherits from the record.

     Applying a batch reserves its growth bound and reconciles afterwards,
     as a write does (ADR 0023 decisions 2 and 3).
   - **A replica over budget.** If a record's growth reservation is refused
     on the replica, the replica stops applying. It keeps fetching and
     syncing the log, reports `memory_budget_exceeded` in its replica
     status, and leaves `in_sync` only through the lag timeout. A replica
     never refuses a record the leader committed.
   - **`bounded` graphs.** The replica of a `bounded` graph can be evicted
     like an inactive graph (ADR 0020 decision 3): replicas first, before
     any leader graph of the same priority. An evicted replica keeps
     fetching and syncing the log, so it stays in `in_sync` if it keeps
     up, and a promotion then includes a load. A replica of a `resident`
     graph is never evicted.
   - **Disk.** A replica stores the checkpoint and the retained log, like
     its leader.
6. **Lag and backpressure.**
   - **Level `in_sync`.** A member that has not acknowledged the leader's
     durable position within `KNOTREL_CLUSTER_REPLICA_LAG_TIMEOUT_MS`
     (proposed default 5 s, below the 10 s lease time-to-live, Q6) is
     removed from `in_sync` (ADR 0038 decision 6). Writes then continue,
     or stop under ADR 0039 decision 4.
   - **Level `leader`.** The leader bounds the lag of its most advanced
     replica by records, by bytes, and by the time since its last
     acknowledgement, with three settings. Past any bound, the leader
     refuses new writes with 503 `replication_lagging` and `Retry-After`.
     They are refused before admission, so nothing is applied. This bounds
     the RPO of ADR 0039 decision 5 (Q5).
   - **Retention.** The leader keeps every segment that a member of
     `replicas` has not synced, up to
     `KNOTREL_CLUSTER_REPLICA_MAX_RETAINED_BYTES`. Past that limit,
     truncation proceeds as in ADR 0019, and a replica that falls behind
     the retained log gets `snapshot_needed` and bootstraps again. This
     hold lives in memory like the others. After a restart of the leader,
     a replica that finds the log truncated bootstraps again.
7. **Restarts and returns.**
   - **A replica that restarts** keeps its copy. It resumes fetching from
     its synced position under the catalog's current epoch, truncating any
     divergent suffix first (ADR 0038 decision 7).
   - **A replica whose registration expires** is removed from `in_sync` by
     the leader at once, without waiting for the lag timeout.
   - **An old leader that returns after a promotion** finds itself in
     `replicas`, outside `in_sync` ([ADR 0042](0042-promotion-and-fencing.md)
     decision 1). It turns its copy into a replica copy: it truncates the
     suffix it wrote after the new leader's last matching record and
     catches up. At level `leader`, that suffix can hold acknowledged
     writes. They are kept in the quarantine file, counted in the metric of
     lost acknowledged writes, and logged. They are never replayed. A copy
     that cannot be matched (a gap, a corrupt record, a truncation below its
     checkpoint) is quarantined as in ADR 0026 decision 5, and a fresh
     replica copy is bootstrapped.
8. **Removing replicas, disabling, deleting.** Each of these transitions
   emits an audit event ([ADR 0038](0038-per-graph-replication-protocol.md)
   decision 11).
   - **Removing a replica.** The leader removes it from `replicas` and
     `in_sync` in one transaction. The replica deletes its copy after it
     reads that change, or the next time it starts.
   - **Disabling replication** (R = 0) removes every replica.
   - **Deleting the graph** deletes every copy. Copies on lost nodes are
     handled at their return as in ADR 0031 decision 4.
9. **Drains and moves.**
   - **Draining a node that holds replicas.** Its replicas are re-placed:
     each new replica is added and catches up, then the old one is removed.
     The number of in-sync copies therefore never drops during a drain.
   - **Draining a leader's node** switches the leader over
     ([ADR 0042](0042-promotion-and-fencing.md) decision 4).

## Interactions

- **Migration (ADR 0028).** The bootstrap reuses the copy and its
  verification. Moving a replicated graph's leader is a switchover, and a
  move request that names a node not in `in_sync` first adds it as a
  replica.
- **Owner loss (ADR 0031).** Covered by promotion. Replica copies are never
  adopted.
- **Backups (ADR 0021).** Unchanged: taken on the leader. Taking backups
  from a replica, to offload the leader, can come with #406 and #411.
- **Feeder (ADR 0012).** Not applicable.

## Compatibility

- Graphs without `replication` and nodes without replicas behave as in 1.8.
  No budget, count or placement changes for them.
- New settings (`KNOTREL_CLUSTER_ZONE`, `KNOTREL_CLUSTER_REPLICA_ZONES`,
  `KNOTREL_CLUSTER_MAX_REPLICAS`, `KNOTREL_CLUSTER_REPLICA_LAG_TIMEOUT_MS`,
  the lag bounds, `KNOTREL_CLUSTER_REPLICA_MAX_RETAINED_BYTES`), the
  `replication` record field, the replica status and
  `replication_lagging` are Experimental. Like every `KNOTREL_CLUSTER_*`
  setting, they fail startup without cluster mode.
- The local catalog's "replica copy" mark needs a new catalog format
  version. It is written only after the opt-in upgrade of ADR 0021
  decision 7, like the epoch record of ADR 0026.

## Verification

With the checker of [ADR 0038](0038-per-graph-replication-protocol.md), and
deterministic tests:

- **Bootstrap.** A bootstrap that crashes at every step, on either end,
  never leaves a replica in `in_sync` without every committed record.
- **Catch-up.** A replica that catches up during writes joins `in_sync`
  only at or beyond the commit position.
- **Stale rejoin.**
  - An old leader that returns after a promotion, at both levels, with a
    divergent suffix: the suffix is quarantined, never served or replayed.
  - At `leader`, the count of lost acknowledged writes matches the
    checker's.
- **Retention.** A replica behind the retained log bootstraps again. A
  leader restart drops the holds without losing a committed record.
- **Budgets.** A replica over its budget stops applying without blocking
  the leader. Eviction of a `bounded` replica keeps it in sync.
- **Drains.** A drain of a replica's node never lowers the in-sync count
  below `min_in_sync`.

## Qualification (#190 cells)

- **Replica lag.** Median, p99 and maximum lag in records and milliseconds
  under a steady write load, at both levels, with R = 1 and R = 2.
- **Bootstrap time and throughput** for fixed graph sizes, and the leader's
  write latency during a bootstrap.
- **Resources.** Extra RAM (accounted bytes and RSS) and disk per replica,
  against the same graph unreplicated.
- **Re-placement.** The time to re-place the replicas of a drained node.

## Alternatives considered

- **Warm replicas: log only, state built at promotion.** They use no RAM,
  but the RTO grows with the graph's size: a full replay at promotion.
  Offered only through eviction of `bounded` graphs (Q3).
- **Bootstrap from a backup.** A backup is an operator artifact in a
  per-node directory (ADR 0021), not a live checkpoint. Rejected.
- **Count replicas in `KNOTREL_TENANT_MAX_GRAPHS`.** It would reduce the
  graphs a tenant can create by its replication factor, without the
  operator choosing it. Rejected in favour of a separate replica count
  (Q4).
- **Persist the retention holds.** That needs a durable record per replica
  on the leader, only to save a bootstrap after a leader restart. Rejected
  for 1.9.0.

## Consequences

- Each replica needs, on its node, the graph's full memory and disk. The
  deployment guide's sizing gains "room for replicas" next to "room for
  moves".
- Zones, when set, give placement a failure domain. Without them, a rack or
  zone failure can take the leader and its replicas together.

## Dependencies

- ADR 0035 (#414): the zone label and the capability version live in the
  node's own registration, writable only by that node.
- ADRs 0033 and 0034 (#414): peer authentication for bootstrap and fetch.

## Open questions for the maintainer

Each question gives its alternatives, the recommendation with its reasons, and the consequences of each alternative for performance, consistency, availability and data-loss risk.

- **Q1. Maximum replicas per graph in 1.9.0.**
  - **Alternatives:**
    - (a) 2, so three copies;
    - (b) 1;
    - (c) unbounded.
  - **Recommendation:** (a). With `min_in_sync` = 2, writes survive the loss of one copy.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | up to three times the RAM and two streams per graph | no difference | writes continue through one loss | survives two losses |
    | (b) | twice the RAM | no difference | at `in_sync` with `min_in_sync` = 2, one loss stops writes | survives one loss |
    | (c) | unbounded RAM and leader CPU | no difference | more cells to qualify, for little gain | survives more losses |

- **Q2. Failure domains (zones).**
  - **Alternatives:**
    - (a) preferred by default, required by a setting;
    - (b) always required when zones are set;
    - (c) no zones in 1.9.0.
  - **Recommendation:** (a). Placement succeeds in small clusters and can be made strict.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | cross-zone round trips in `in_sync` commits when zones are far apart | no difference | placement succeeds wherever a node has room | correlated loss only when the preferred placement failed |
    | (b) | same as (a), always | no difference | replication is refused when there are fewer zones than copies | lowest correlated-loss risk |
    | (c) | no cross-zone cost | no difference | a zone failure can take every copy | correlated loss of every copy |

- **Q3. Hot or warm replicas.**
  - **Alternatives:**
    - (a) hot, with eviction of `bounded` replicas under memory pressure;
    - (b) warm only: log on disk, state built at promotion;
    - (c) a per-graph choice.
  - **Recommendation:** (a). A short RTO is the reason replication exists.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | RAM ×(1 + R) for resident graphs, plus CPU to apply records | no difference | RTO in seconds; an evicted replica needs a load first | no difference |
    | (b) | little RAM | no difference | RTO is a full replay: minutes for large graphs | no difference |
    | (c) | one more setting | no difference | both, chosen per graph | no difference |

- **Q4. How replicas count against limits.**
  - **Alternatives:**
    - (a) memory budgets as for any graph, plus a separate `KNOTREL_CLUSTER_MAX_REPLICAS` outside the graph counts;
    - (b) count replicas in `KNOTREL_MAX_GRAPHS` and the tenant counts.
  - **Recommendation:** (a). Replication never reduces how many graphs a tenant may create, and memory stays bounded.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | no difference | no difference | creations are unaffected by replication | no difference |
    | (b) | no difference | no difference | enabling replication can refuse creations | no difference |

- **Q5. Backpressure at level `leader`.**
  - **Alternatives:**
    - (a) refuse writes past the lag bounds;
    - (b) let the lag grow and only alert.
  - **Recommendation:** (a). The RPO stays bounded.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | writes are refused (503, retryable) while replicas stall | no difference | writes stop while every replica is past the bounds | bounded by the lag limits |
    | (b) | never refuses | no difference | writes never stop | unbounded |

- **Q6. Default lag timeout at `in_sync`.**
  - **Alternatives:**
    - (a) 5 s;
    - (b) 30 s, as Kafka's default;
    - (c) 1 s.
  - **Recommendation:** (a). It is below the lease time-to-live and limits write stalls, without flapping on a busy network.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | a stalled member holds writes for about 5 s plus an etcd transaction | no difference: commits always wait for the recorded set | short stalls | no direct effect |
    | (b) | stalls up to 30 s | no difference | long write stalls | no direct effect |
    | (c) | short stalls | no difference | membership flaps, and writes stop more often below `min_in_sync` | more time near the minimum number of copies |
