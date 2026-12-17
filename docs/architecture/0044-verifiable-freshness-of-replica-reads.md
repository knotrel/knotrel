# ADR 0044: verifiable freshness of replica reads

Status: **Proposed** on 2026-12-17, awaiting the maintainer's approval. It
answers the maintainer's request of 2026-12-17 to revise Q2 and Q3 of
[ADR 0040](0040-read-consistency-from-replicas.md):

- **Q2:** time since the last contact with the leader does not, on its
  own, guarantee freshness;
- **Q3:** during a partition, a replica serves reads only while it can
  demonstrate the declared guarantee.

Issue: [#403](https://github.com/knotrel/knotrel/issues/403), for
[#412](https://github.com/knotrel/knotrel/issues/412) (1.10.0: replica
reads). Nothing in this ADR is implemented. Open questions at the end,
Q1 to Q3.

Related: [ADR 0038](0038-per-graph-replication-protocol.md) (protocol and
invariants), [ADR 0039](0039-replication-acknowledgement-levels.md)
(visibility after commit), [ADR 0040](0040-read-consistency-from-replicas.md)
(read levels), [ADR 0026](0026-ownership-epochs-and-fencing.md) (lease
deadline), [ADR 0029](0029-migration-transport-trust-boundary.md)
(bounded clock rate).

## Context

ADR 0040 offers opt-in replica reads in 1.10.0, with a bound
`max_staleness_ms`. A replica that has recently heard from its leader is
not necessarily fresh, for two reasons:

- the answer may report a commit position that the replica has not applied
  yet;
- the replica may not know whether the node that answered was still the
  leader.

The guarantee must be something the replica can show from facts it holds.

Facts this ADR builds on:

- **Every fetch answer carries the leader's epoch e and its commit position
  K_e.** A leader answers a fetch only while it holds its claim and its
  local deadline is valid (ADR 0038 decision 8; INV-1).
- **A promotion to e + 1 needs the claim of e gone.** The old leader's
  deadline ends before that, by the drift margin (INV-3).
- **K_e only grows, and every acknowledgement follows its commit**
  (INV-1).
- **A replica applies only committed records,** so A_m ≤ K_e (INV-1).

## Decision

1. **The freshness point.**
   - **What the replica records.** For each fetch it sends, the replica
     records t_s, its monotonic time when it sent the request. When the
     answer arrives from a leader with epoch e and commit position K, the
     replica records the candidate point (t_s, e, K). It keeps only the
     newest few candidates.
   - **When a candidate is usable.** A candidate is usable once the
     replica's applied position satisfies A_m ≥ K. The replica's freshness
     point is the usable candidate with the latest t_s.
   - **An on-demand refresh** (Q2). A replica with no usable candidate that
     is recent enough may send a fetch that the leader answers at once,
     without long-polling. It then waits for at most the request's wait
     budget for a new point.
2. **What a freshness point proves.** If (t_s, e, K) is the replica's
   freshness point, its applied state contains every write acknowledged,
   by any leader, before real time t_s.

   Proof:
   - The leader of e answered after t_s, and only while its deadline was
     valid. So at the moment it answered, no leader of a later epoch
     existed (INV-3).
   - Every write acknowledged before t_s was therefore committed in epoch
     e, or earlier and included in e's starting log, at a position at most
     the K_e of that moment. K_e only grows, and the answer reported K.
   - A_m ≥ K, and replicas apply committed records in order.

   The proof needs no current knowledge of the epoch: it is a fact about
   the past, which ages.
3. **Serving a replica read.** A replica serves a read with bound B only
   if its freshness point satisfies `(now − t_s) × (1 + ρ) ≤ B`, where ρ
   is the drift margin of ADR 0026 (10 %). The factor (1 + ρ) turns the
   replica's local elapsed time into an upper bound on real time.
   - **What the answer guarantees.** It contains every write acknowledged
     more than B before the answer.
   - **What the answer carries.** The answer reports:
     - `X-Knotrel-State-Version`, the applied position;
     - `X-Knotrel-Read-Source: replica`;
     - the epoch e;
     - `X-Knotrel-Fresh-Within-Ms`: the bound the replica could prove,
       which may be lower than B.
   - **When it refuses.** Otherwise the replica answers 421 with the
     leader's hint, and the client falls back to a linearizable read on the
     leader.
4. **Partitions and owner loss.**
   - **No answer, no point.** Without fetch answers from a leader, no new
     freshness point appears. The newest one ages, and replica reads stop
     once it is older than B.
   - **A partition never extends a guarantee.** Because the proof rests on
     answers from a fenced leader, a partition can never make a replica
     claim a freshness it does not have. This is the maintainer's rule:
     reads only while the guarantee can be demonstrated.
5. **Read-your-writes.** `X-Knotrel-Min-State-Version` (ADR 0040) is
   independent of the freshness point. A replica serves the read only when
   both conditions hold.
6. **etcd is not consulted per read.** The proof uses the leader's fenced
   answers, so no etcd traffic grows with reads.

## Interactions

- **Promotion (ADR 0042).**
  - A freshness point taken under epoch e stays valid after a promotion to
    e + 1: it is a fact about the past.
  - The new leader's first answer gives a new point. Until the replica has
    applied that answer's K, its newest point keeps ageing.
- **Truncation (ADR 0038 decision 7).** It never touches applied state, so
  it never invalidates a point.
- **Migration, backups, feeder.** Not affected.
- **Residency.** An unloaded `bounded` replica has no applied state and
  answers 421 (ADR 0040 Q4).

## Compatibility

New Experimental response header `X-Knotrel-Fresh-Within-Ms`, and the
replica-read behavior of ADR 0040, both in 1.10.0. Nothing changes for
leader reads.

## Verification

With the checker of [ADR 0038](0038-per-graph-replication-protocol.md):

- **Freshness.** For every replica read answered with bound B at real time
  T, the answer contains every write whose acknowledgement completed
  before T − B. The checker tests this on the simulated clock, with clock
  rates at the edge of ρ.
- **Partitions.** Partitions of the replica from its leader, of the leader
  from etcd, and a promotion during the partition: no replica answer
  violates the property, and answers stop within B.
- **Applied state.** Answers that arrive before the replica has applied K
  never make a usable point.

## Qualification (#190 cells, with #412)

- The 421 fallback rate and the reported `X-Knotrel-Fresh-Within-Ms`, as a
  function of B and of the write load.
- The cost of on-demand refreshes: their latency and the extra fetches on
  the leader.

## Alternatives considered

- **The time since the last contact alone** (the first draft of ADR 0040).
  It does not show that the replica has applied what the leader had
  committed. Rejected by the maintainer.
- **Commit positions published in etcd.** It costs etcd writes per commit,
  or per interval, and still needs a time reference. Rejected (Q1).
- **A lease granted by the leader to each replica** (a read lease). It adds
  a second lease to fence, beside the node lease. Rejected.

## Consequences

- A replica read costs nothing extra while the write stream flows, because
  fetch answers keep refreshing the point.
- On an idle graph, the long-poll fetch returns periodically, at an
  interval below the default bound, so points stay fresh.

## Open questions for the maintainer

Each question gives its alternatives, the recommendation with its reasons, and the consequences of each alternative for performance, consistency, availability and data-loss risk.

- **Q1. The freshness mechanism.**
  - **Alternatives:**
    - (a) a freshness point from the fenced leader's fetch answers: send time, epoch and commit position, usable once applied;
    - (b) commit positions published in etcd by the leader;
    - (c) the time since the last contact alone.
  - **Recommendation:** (a). It is provable from facts the replica holds, it rests on the fencing already in place, and it costs no etcd traffic.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | no extra traffic while writes flow; periodic answers on idle graphs | every answer contains all writes acknowledged before its time minus B | replica reads stop within B of losing the leader | none: reads only |
    | (b) | etcd writes per commit or per interval | provable, but still needs a time reference | depends on etcd as well as the leader | none |
    | (c) | lowest | not provable: the replica may not have applied what the leader committed | reads continue with no guarantee | none |

- **Q2. On-demand refresh.**
  - **Alternatives:**
    - (a) allowed: a replica without a recent enough point sends an immediate fetch and waits up to the request's wait budget;
    - (b) none: only the periodic long-poll answers.
  - **Recommendation:** (a). Tight bounds stay usable on idle graphs, at the cost of one round trip only when it is needed.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | one extra round trip for a read that needs it; extra fetches on the leader under many such reads | same proof | fewer 421 fallbacks | none |
    | (b) | no extra fetches | same proof | more 421 fallbacks with tight bounds | none |

- **Q3. Default bound and idle answer interval.**
  - **Alternatives:**
    - (a) default B of 5 s, with an idle long-poll answer every 1 s, both initial values to be checked in qualification;
    - (b) a default B of 1 s;
    - (c) no default: the request must name B.
  - **Recommendation:** (a). A loose default stays useful under normal network jitter, and requests can tighten it.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | one idle answer per second per replica | answers up to 5 s stale by default | few fallbacks | none |
    | (b) | more refreshes | answers up to 1 s stale | more fallbacks | none |
    | (c) | no effect | explicit per request | requests without B are refused | none |
