# ADR 0044: verifiable freshness of replica reads

Status: Accepted on 2026-12-17 (knotrel/knotrel#415). The maintainer
chose option A for Q1 to Q3. It answers the maintainer's request of
2026-12-17 to revise Q2 and Q3 of
[ADR 0040](0040-read-consistency-from-replicas.md):

- **Q2:** time since the last contact with the leader does not, on its
  own, guarantee freshness;
- **Q3:** during a partition, a replica serves reads only while it can
  demonstrate the declared guarantee.

Issue: [#403](https://github.com/knotrel/knotrel/issues/403), for
[#412](https://github.com/knotrel/knotrel/issues/412) (1.10.0: replica
reads). Nothing in this ADR is implemented.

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
  local deadline is valid (ADR 0038 decision 8; INV-1). As for every answer
  in ADR 0026 decision 4, it reads K_e first and checks its deadline
  after, before sending.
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
   if its freshness point satisfies `(now − t_s) / (1 − ρ) ≤ B`, where ρ
   is the drift margin of ADR 0026 (10 %). The replica's clock runs at
   least 1 − ρ as fast as real time, so dividing by (1 − ρ) turns its
   local elapsed time into an upper bound on real time.
   - **The order of a replica read.** The replica first reads its applied
     state, then evaluates the condition on its clock, then sends. The
     instant of that evaluation, T_c, lies between the request's arrival
     and the answer's departure.
   - **What the answer guarantees.** It contains every write acknowledged
     more than B before T_c. A client that needs the bound relative to its
     own receipt of the answer adds the time the answer took to reach
     it.
   - **What the answer carries.** The answer reports:
     - `X-Knotrel-State-Version`, the applied position;
     - `X-Knotrel-Read-Source: replica`;
     - the epoch e;
     - `X-Knotrel-Fresh-Within-Ms`: the bound the replica could prove at
       T_c, `(T_c − t_s) / (1 − ρ)` rounded up, which may be lower than B.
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

## Clock assumptions

Decision 2 is a statement about real time, proved from the replica's
clock and from the leader's fencing. These obligations say which clock,
and what happens when a clock or a process does not behave. Each comes
with cases for the history checker of
[ADR 0038](0038-per-graph-replication-protocol.md) (Verification).

- **C1. One monotonic clock that counts suspension; never wall-clock
  time.**
  - t_s, the age `now − t_s` and T_c are read from one clock per process.
    It is monotonic and keeps counting while the host is suspended, as in
    [ADR 0043](0043-leader-liveness-key-for-fencing.md) PO8:
    `CLOCK_BOOTTIME` on Linux, `mach_continuous_time` on macOS, and on
    Windows a clock the implementation names and tests.
  - Wall-clock time is never used. The leader sends no timestamp, and the
    replica compares only two readings of its own clock. So the leader's
    clock enters only through its own fencing (ADR 0026 decision 4).
  - A clock that stops while the host sleeps would make a resumed replica
    under-count the age of its point, and serve a read the point no
    longer proves. The 1.5 lease clock has this gap (ADR 0043 PO8, known
    gap), and replica reads cannot ship before it is closed, since the
    leader's fencing depends on the same clock.
  - **Checker cases.** A host suspension of the replica longer than B,
    and one of the leader longer than its lease, each with a clock that
    counts it and with one that does not.
- **C2. Drift is bounded by ρ, a deployment condition.**
  - ρ is the drift margin of
    [ADR 0026](0026-ownership-epochs-and-fencing.md) decision 4, 10 %. Every
    clock runs at a rate between 1 − ρ and 1 + ρ of real time, condition 5
    of [ADR 0029](0029-migration-transport-trust-boundary.md).
  - Only the lower bound matters to the replica's own condition, hence the
    division by (1 − ρ). The leader's side rests on INV-3, which uses both
    bounds.
  - **When ρ is exceeded,** the deployment is unsupported. A replica whose
    clock runs slower than 1 − ρ can serve an answer staler than B, by at
    most the excess rate error times the point's age. A leader past its
    rate bound can answer a fetch after a promotion (ADR 0043 PO9), and a
    point taken from that answer may miss writes of the new epoch.
  - **Checker cases.** Clock rates at 1 − ρ and 1 + ρ, which must pass;
    rates past the bound, which must show the excess staleness.
- **C3. A suspension between a check and an action.**
  - **On the replica.**
    - t_s is read before the fetch is sent. A suspension between reading
      it and sending only makes the point older than it could be.
    - A suspension after recording a candidate is counted in the
      candidate's age (C1). A resumed replica therefore sees an aged
      point, and refuses with 421 any read whose bound it no longer meets.
    - The condition is evaluated after the state is read (decision 3). A
      suspension before the evaluation is counted in it. A suspension
      after it delays an answer that was true at T_c, like a delay in the
      network.
    - So a replica never serves a read with a freshness point older than
      its bound allows at T_c.
  - **On the leader.** It reads K_e, then checks its deadline, then sends
    (Context). A suspension before the check makes the check fail, and the
    fetch gets no answer. A suspension after it delays an answer whose K_e
    was read while the leader was valid, and after t_s, since the request
    left at t_s. The proof of decision 2 is unchanged.
  - **Checker cases.** A pause injected at each of these points:
    - the replica between reading t_s and sending;
    - the replica between receiving an answer and applying up to K;
    - the replica between reading its state and evaluating the condition;
    - the replica between the evaluation and the answer;
    - the leader between reading K_e and its deadline check;
    - the leader between that check and the answer.
- **C4. An epoch change between recording a point and using it.**
  - A candidate (t_s, e, K) taken under epoch e stays valid after a
    promotion or a switchover to e + 1, because it is a fact about the
    past (Interactions).
  - K was committed in e, so the leader of every later epoch holds the
    same records up to K, with their original epoch tags (INV-1, INV-2).
    A_m ≥ K therefore means the same prefix whichever epoch's log the
    replica follows. A truncation never goes below the commit position the
    replica learned (INV-4, condition 4), so it never removes what a point
    covers.
  - An answer the old leader sent before its deadline, but that arrives
    after the replica learned e + 1, still gives a valid candidate.
  - A re-bootstrap (ADR 0041) replaces the applied state, so the replica
    discards all its candidates and waits for the first answer after it.
  - **Checker cases.** A promotion and a switchover between recording a
    candidate and serving from it; an old leader's answer delivered after
    the promotion; a re-bootstrap with candidates pending.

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

- **Freshness.** For every replica read answered with bound B, the answer
  contains every write whose acknowledgement completed before T_c − B,
  where T_c is the real time of the replica's evaluation (decision 3).
  The checker tests this on the simulated clock with the cases of C1 to
  C4: clock rates at and past the edge of ρ, pauses and host suspensions
  at each point of C3, and epoch changes between a point and its use.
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

## Decided questions

Decided by the maintainer on 2026-12-17. The alternatives and their
consequences are in the history of
[#415](https://github.com/knotrel/knotrel/pull/415).

- **Q1. The freshness mechanism: (a).** A freshness point from the fenced
  leader's fetch answers: send time, epoch and commit position, usable
  once applied. No etcd traffic per commit or per read.
- **Q2. On-demand refresh: (a).** Allowed. A replica without a recent
  enough point sends an immediate fetch and waits up to the request's
  wait budget.
- **Q3. Default bound and idle answer interval: (a).** A default B of 5 s,
  with an idle long-poll answer every 1 s, both initial values to check in
  qualification.
