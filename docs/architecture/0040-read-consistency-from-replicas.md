# ADR 0040: read consistency on leaders and replicas

Status: **Proposed** on 2026-12-17, awaiting the maintainer's approval.
Issue: [#403](https://github.com/knotrel/knotrel/issues/403), design for
[#162](https://github.com/knotrel/knotrel/issues/162) and
[#412](https://github.com/knotrel/knotrel/issues/412). Nothing in this ADR
is implemented. Open questions at the end, Q1 to Q4.

Related: [ADR 0038](0038-per-graph-replication-protocol.md) (protocol),
[ADR 0039](0039-replication-acknowledgement-levels.md) (visibility after
commit), [ADR 0026](0026-ownership-epochs-and-fencing.md) (lease
deadline), [ADR 0027](0027-owner-routing-and-no-effect-answers.md) (hints,
no forwarding), [ADR 0029](0029-migration-transport-trust-boundary.md)
(bounded clock rate).

## Context

#162 asks operators to "scale eligible reads with explicit consistency
guarantees". #412 schedules read consistency levels for replicas in
1.10.0. Today only the owner serves a created graph's data routes. Every
answer carries `state_version`, which for a durable graph is the commit
position (ADR 0038).

A replica holds its state in memory and applies only committed records
(ADR 0038 decision 6). Its state is therefore always a committed prefix
of the leader's history, possibly an older one.

## Decision

1. **Leader reads are linearizable.**
   - Changes become visible only after commit (ADR 0039 decision 2).
   - The leader serves only before its local lease deadline (ADR 0026
     decision 4), and a promotion needs the old claim gone by etcd's clock
     (ADR 0042 decision 1).

   So a read on the leader observes every write acknowledged before it
   began. This rests on the bounded clock rate of ADR 0029 condition 5,
   like the rest of fencing. It is the default, and it is the only
   consistency level in 1.9.0.
2. **1.9.0: replicas serve no client reads.** A data route of a replicated
   graph sent to a replica answers 421 `graph_not_owned` with the leader's
   hint, as any non-owner does today (ADR 0027).
3. **1.10.0: opt-in replica reads.** A read request may carry
   `X-Knotrel-Read-Consistency: replica`. Writes, feeder, snapshot and backup
   routes ignore the header and keep the leader rules. A replica serves such
   a read only when all of these hold:
   - it is listed in `replicas` at the catalog's current epoch;
   - it has applied state, which excludes a replica that is bootstrapping
     or unloaded;
   - its last accepted fetch answer from the leader of the current epoch is
     younger than `max_staleness_ms`, measured on its own monotonic clock.
     The request may set that value, and it defaults to a per-node setting
     (Q2);
   - if the request carries `X-Knotrel-Min-State-Version: v`, its applied
     `state_version` is at least v. Otherwise it waits for at most a short,
     configured time, then refuses.

   Otherwise it answers 421 with the leader's hint, so the client falls back
   to a linearizable read. A replica never forwards (ADR 0027 decision 1).
4. **What a replica read guarantees.**
   - **A committed state.** The answer is a state the leader committed at
     the returned `state_version`: never an uncommitted or divergent state,
     never a mix of two positions.
   - **Bounded staleness.** The replica had heard from the current leader
     within `max_staleness_ms` before it answered. The answer may miss
     writes acknowledged after that contact.
   - **Read-your-writes and monotonic reads.** These hold when the client
     sends the highest `state_version` it has seen as
     `X-Knotrel-Min-State-Version`. A write's answer already returns it.
   - **No causal order across graphs.** Each graph has its own positions.
   - **Unchanged headers.** The answer carries `X-Knotrel-State-Version`
     as today, and also `X-Knotrel-Read-Source: replica` and the epoch.
5. **Linearizable reads from replicas are not offered.** Making one would
   need a round trip to the leader for its commit position (a read index),
   which a leader read already gives.
6. **Which replicas a client may use.**
   - **The replica list.** The graph resource (`GET /v1/graphs/{graph_id}`)
     and the 421 answer list the client URLs of the replicas, read from
     their own registrations (ADR 0027 decision 3). The list is given only
     after the checks of ADR 0027 decision 2, so it reveals nothing to a
     principal outside the tenant.
   - **The client's choice.** Clients choose a replica themselves. SDK
     support comes with #412.

## Interactions

- **Migration and promotion.**
  - At a change of epoch, a replica stops serving replica reads until it
    has accepted a fetch answer from the new leader. Its earlier state is a
    committed prefix, but its staleness bound restarts.
  - A replica that truncates (ADR 0038 decision 7) never served the
    truncated records, because they were not committed.
- **Owner loss.** While no leader serves, replicas keep answering replica
  reads until `max_staleness_ms` passes, then answer 421 with the last
  known leader's hint. That is a stale-read window bounded by the setting
  (Q3).
- **Backups (ADR 0021).** Unchanged: backups stay leader routes.
- **Feeder (ADR 0012).** Not applicable. The `X-Knotrel-Sync-Status` header
  of `source_managed` graphs is not involved.
- **Residency (ADR 0020).** A replica read on an unloaded `bounded` replica
  answers 421 rather than starting a load, so reads never displace a
  leader graph's memory on the replica node (Q4).

## Compatibility

- Without the header, every read goes to the leader as in 1.8. Existing
  clients see no change, apart from the replica list added to the graph
  resource, an additive field.
- The headers, fields and settings are Experimental.

## Verification

With the checker of [ADR 0038](0038-per-graph-replication-protocol.md):

- **Leader reads** are linearizable in every history. That includes a
  paused old leader past its deadline, and a promotion during the read.
- **Replica reads** return a committed state at the returned
  `state_version`:
  - no state the leader did not commit;
  - no state older than the request's `X-Knotrel-Min-State-Version`;
  - no answer after more than `max_staleness_ms` without contact from the
    current leader. The simulated clock checks this at the edge of the
    drift margin.
- **Partitions.** Partitions between a replica and its leader turn replica
  reads into 421 within the bound.

## Qualification (#190 cells, with #412)

- Read throughput and p99 latency of a fixed read mix, served by the leader
  alone against the leader plus one and two replicas, under a steady write
  load.
- The distribution of replica lag in `state_version` and in milliseconds
  under that load. The lag cells themselves are in ADR 0041.
- The 421 fallback rate for a given `max_staleness_ms`.

## Alternatives considered

- **Replica reads in 1.9.0.** They would widen 1.9.0, whose purpose is safe
  replication and manual promotion. Deferred to #412 (Q1).
- **Staleness from the leader's wall-clock timestamp.** It needs
  synchronized clocks, which ADR 0026 explicitly does not assume. Rejected
  in favour of the replica's own monotonic clock.
- **Session tokens issued by the server.** They duplicate what
  `state_version` already provides. Rejected.
- **Replicas forward to the leader when they are too stale.** That would
  contradict ADR 0027 decision 1. Rejected.

## Consequences

- Scaling reads needs clients or a gateway that understand the header and
  the replica list.
- A replica that serves reads uses CPU on its node. Its memory is already
  counted under ADR 0041.

## Dependencies

- ADR 0035 (#414): replica client URLs come from registrations that only
  their node can write. That keeps a node from advertising
  another node's URL as a replica endpoint.

## Open questions for the maintainer

Each question gives its alternatives, the recommendation with its reasons, and the consequences of each alternative for performance, consistency, availability and data-loss risk.

- **Q1. When replica reads arrive.**
  - **Alternatives:**
    - (a) 1.10.0, with #412;
    - (b) 1.9.0.
  - **Recommendation:** (a). It keeps 1.9.0 focused on safe replication and manual promotion.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | no read scaling in 1.9.0 | one read path to verify in 1.9.0 | replicas only add failover in 1.9.0 | none |
    | (b) | read scaling earlier | more read paths to verify and qualify in 1.9.0 | reads available from replicas during an outage | none |

- **Q2. The staleness bound.**
  - **Alternatives:**
    - (a) time since the last contact with the current leader, on the replica's monotonic clock; a node default of 5 s and a per-request value;
    - (b) a lag in records;
    - (c) no bound.
  - **Recommendation:** (a). It gives an upper bound without synchronized clocks.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | a tight bound sends more reads back to the leader | an answer at most the bound old, within the drift margin | replica reads continue up to the bound during an outage | none: reads only |
    | (b) | the replica must learn the leader's position | meaningless when the leader is unreachable | undefined during partitions | none |
    | (c) | no fallback traffic | unbounded staleness | always available | none |

- **Q3. Replica reads while the leader is lost.**
  - **Alternatives:**
    - (a) serve until the staleness bound passes;
    - (b) stop at once when the leader's claim disappears.
  - **Recommendation:** (a). The bound already limits staleness, and reads that stay available add nothing to failover risk.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | no effect | at most the bound stale | a few seconds of read availability into an outage | none |
    | (b) | no effect | stricter | reads stop at once | none |

- **Q4. Replica reads on an unloaded `bounded` replica.**
  - **Alternatives:**
    - (a) answer 421 to the leader;
    - (b) load the replica.
  - **Recommendation:** (a). Replica reads then never evict graphs on the replica node.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | the leader takes the read | no difference | replica reads unavailable until the replica is loaded for another reason | none |
    | (b) | load latency, and eviction churn on the replica node | no difference | replica reads warm the replica, but can evict other graphs | none |
