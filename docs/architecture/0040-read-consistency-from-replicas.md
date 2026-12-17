# ADR 0040: read consistency on leaders and replicas

Status: **Proposed** on 2026-12-17. On 2026-12-17 the maintainer approved
the general direction, chose option A for Q1 (replica reads in 1.10.0) and
Q4, and kept linearizable reads as the default, with possibly stale reads
only by explicit opt-in. The maintainer asked for Q2 and Q3 to be revised:
time since the last contact with the leader does not, on its own,
guarantee freshness. The freshness mechanism is now a separate decision,
proposed in
[ADR 0044](0044-verifiable-freshness-of-replica-reads.md). This ADR stays
Proposed until final approval. Issue:
[#403](https://github.com/knotrel/knotrel/issues/403), design for
[#162](https://github.com/knotrel/knotrel/issues/162) and
[#412](https://github.com/knotrel/knotrel/issues/412). Nothing in this ADR
is implemented.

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
   like the rest of fencing. It is the default in every release, and the
   only consistency level in 1.9.0. A read is never served stale unless
   the request opts in (decision 3).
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
   - it holds a **freshness proof** for the request's bound
     `max_staleness_ms`, as defined in
     [ADR 0044](0044-verifiable-freshness-of-replica-reads.md). The proof
     ties three things together: the leader's epoch, the commit position
     that leader reported, and the replica's applied position. The request
     may set the bound, which otherwise defaults to a per-node setting;
   - if the request carries `X-Knotrel-Min-State-Version: v`, its applied
     `state_version` is at least v. Otherwise it waits for at most a short,
     configured time, then refuses.

   Otherwise it answers 421 with the leader's hint, so the client falls back
   to a linearizable read. A replica never forwards (ADR 0027 decision 1).
4. **What a replica read guarantees.**
   - **A committed state.** The answer is a state the leader committed at
     the returned `state_version`: never an uncommitted or divergent state,
     never a mix of two positions.
   - **Bounded staleness, demonstrated.** The answer contains every write
     acknowledged before its own time minus `max_staleness_ms`, as proven
     by ADR 0044. It may miss writes acknowledged after that point. When
     the replica cannot demonstrate the bound, during a partition for
     example, it does not serve the read.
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
- **Owner loss and partitions.** A replica serves replica reads only while
  its freshness proof covers the request's bound (ADR 0044). Without
  answers from a leader, the proof ages out and the replica answers 421.
  Nothing is served whose guarantee cannot be demonstrated.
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
  - no answer that misses a write acknowledged more than
    `max_staleness_ms` before it, which is the property of ADR 0044. The
    simulated clock checks it at the edge of the drift margin.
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
- **Staleness from the time since the last contact alone.** A contact does
  not show that the replica has applied what the leader had committed.
  Rejected by the maintainer, and replaced by the proof of ADR 0044.
- **Staleness from the leader's wall-clock timestamp.** It needs
  synchronized clocks, which ADR 0026 explicitly does not assume. Rejected.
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

## Decided and moved questions

Decided by the maintainer on 2026-12-17. The alternatives and their
consequences are in the history of
[#415](https://github.com/knotrel/knotrel/pull/415).

- **Q1. When replica reads arrive: (a).** In 1.10.0, with #412.
- **Q2. The staleness bound: revised.** Contact age alone was not
  accepted. The mechanism is proposed in
  [ADR 0044](0044-verifiable-freshness-of-replica-reads.md), with its own
  questions.
- **Q3. Replica reads while the leader is lost: revised.** A replica
  serves them only while it can demonstrate the bound (ADR 0044).
- **Q4. An unloaded `bounded` replica: (a).** It answers 421 to the
  leader.
