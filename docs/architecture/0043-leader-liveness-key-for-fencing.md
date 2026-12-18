# ADR 0043: a leader-written liveness key for fencing (design to evaluate)

Status: **Approved only as a design to evaluate in the #409 model; not
committed to implementation.** Approved on 2026-12-17
(knotrel/knotrel#415) and reconfirmed on 2026-12-18, with decision 6 added
from the #409 model. The maintainer chose option A for Q1 to Q3. Its
implementation depends on the outcome of that evaluation: proof
obligations PO1 to PO11 discharged in the deterministic control plane, and
the costs measured. Implementing it needs a further maintainer decision.
Until then, option A of
[ADR 0042](0042-promotion-and-fencing.md) Q7 is the state. Issue:
[#403](https://github.com/knotrel/knotrel/issues/403), with
[#409](https://github.com/knotrel/knotrel/issues/409) and
[#412](https://github.com/knotrel/knotrel/issues/412).

Related: [ADR 0026](0026-ownership-epochs-and-fencing.md) (claims and
local deadlines), [ADR 0038](0038-per-graph-replication-protocol.md)
(invariants), [ADR 0042](0042-promotion-and-fencing.md) (promotion), and
the identity ADRs merged in
[#414](https://github.com/knotrel/knotrel/pull/414): ADR 0033 decisions 6
and 7 (revocation; the keep-alive residual), ADR 0035 (per-node etcd users), ADR 0037
(per-node write isolation, #409), and [ADR 0045](0045-signed-handover-receipts.md) (which records readers
believe, replacing ADR 0037 decision 4).

## Context

Today a node's claims die with its etcd lease. ADR 0026 decision 4 bases
the node's local deadline on its own successful renewals, and a promotion
needs the old claim gone.

etcd does not authorize lease keep-alives: they succeed with another
user's token, an expired token, or none (ADR 0035, Verification).
Anyone holding an accepted client certificate can therefore keep a failed
leader's lease alive.

- **Safety holds.** The old leader stops at its own deadline.
- **Failover does not.** The claim never disappears, automatic promotion
  never starts, and only a root `etcdctl lease revoke` ends it.

Key writes, unlike keep-alives, are authorized. Under #409, only node n
can write under `/knotrel/n/<n>/`.

## Design

1. **The liveness key.** Each node n writes `n/<n>/alive` every renewal
   interval: a plain put, authorized by n's own etcd user under the #409
   layout. The key is not bound to a lease. Its value is a counter; its
   meaning is its etcd `mod_revision`.
2. **The leader's deadline.** A node's local deadline becomes
   `D = min(D_lease, D_alive)`:
   - D_lease is the deadline of ADR 0026 decision 4;
   - D_alive is the send time of n's last *confirmed* write of
     `n/<n>/alive`, plus T_live, minus the drift margin ρ × T_live.

   A node serves only before D. A write whose answer was lost does not
   extend D_alive.
3. **Promotion without the claim gone.** The promotion transaction T_p of
   ADR 0042 decision 1 gains a second way to satisfy its precondition 2.
   Either:
   - the old claim is gone, as today; or
   - candidate X observed `n/<ℓ>/alive` at revision r_obs, at its local
     time t_obs. Since then, X's monotonic clock has advanced by at least
     T_live × (1 + ρ). T_p compares `mod_revision(n/<ℓ>/alive) == r_obs`.

   The second path replaces only the fencing precondition. X's record
   still needs a lasting justification under [ADR 0045](0045-signed-handover-receipts.md) decision 2:
   the operator record for a manual promotion. For automatic failover that
   justification is open, to be decided before #412
   ([ADR 0042](0042-promotion-and-fencing.md) decision 6).
4. **Old claims become void by epoch.** After a promotion through the
   second path, the old claim may still exist, kept alive by someone. A
   claim counts only when it is the current record's node's claim at the
   catalog epoch E, in routing, in serving checks and in every transaction
   that requires "no claim". Under the #409 layout this rule is already
   part of [ADR 0045](0045-signed-handover-receipts.md) decision 2, where E is the epoch of the current
   record. This ADR applies it to the 1.5 claims of ADR 0026 decision 3,
   and to ADR 0037 decision 5 unchanged. The stale claim disappears when
   its lease ends, or by a root revoke, with no effect meanwhile.
5. **Scope.** Automatic and manual promotion of replicated graphs.
   Adoption (ADR 0031) does not use the second path (Q2).
6. **Resuming after a lapse.** Once D_alive has passed, a leader may
   resume serving a graph only after a linearizable read from etcd
   confirms both:
   - it is still the owner: the current record names it, at catalog
     epoch E;
   - it holds a valid claim for the graph at E.

   The read is sent after the answer of the liveness write that gives the
   new D_alive, or is part of the same transaction.
   - **Why.** While D_alive was passed, a candidate may have promoted
     itself through the second path, at a higher epoch. A leader whose
     liveness writes succeed again, for example when a partition heals,
     would otherwise extend D_alive and serve at its old epoch next to
     the new leader: two leaders, against PO1. The node lease does not
     prevent it, since the second path does not wait for the old claim
     to go.
   - **Why the order.** If the promotion committed before the new
     liveness write, the read follows it and sees the new owner. If it
     comes after, the candidate observed that write or a later one, so it
     waits T_live × (1 + ρ) from then, and PO1 applies to the new D_alive
     as written.
   - If the read shows another owner, a higher epoch or no valid claim,
     the node stops serving the graph and follows the current owner, as a
     fenced leader does in ADR 0042 decision 7.

## Proof obligations

Each must be shown in the deterministic in-memory control plane before
any implementation is approved. The tests include an attacker actor that
keeps any lease alive and writes anything under its own name. PO1 to PO7
cover the design; PO8 to PO11 state the clock assumptions it rests on.

- **PO1. No two leaders.**
  - Let W be ℓ's last confirmed liveness write, sent at real time s_W.
    Every clock runs at a rate between 1 − ρ and 1 + ρ of real time
    (PO9). ℓ's local time from s_W to D_alive is (1 − ρ) × T_live, so
    D_alive ends in real time no later than s_W + T_live.
  - T_p's comparison succeeds only if no write of `n/<ℓ>/alive` was applied
    after r_obs. So s_W precedes X's observation, which precedes t_obs in
    real time.
  - X waits until local elapsed time ≥ T_live × (1 + ρ), which is at least
    T_live of real time.
  - So T_p commits after D_alive has ended, and ℓ no longer serves.
  - **After a lapse,** ℓ serves again only once the read of decision 6
    confirms it is the owner with a valid claim at E. A later liveness
    write that succeeds does not by itself let it serve again: without
    that read, a promotion made during the lapse would leave two
    leaders. The checker includes a leader whose liveness lapses, a
    promotion through the second path, and then a liveness write of the
    old leader that succeeds.
- **PO2. Unconfirmed writes only delay.** A write by ℓ whose answer was
  lost, but which etcd applied, changes `mod_revision`. T_p then fails.
  Such writes can delay a promotion, never allow an unsafe one.
- **PO3. Void claims are void everywhere.**
  - No route, serving check, handover, adoption or creation treats a claim
    with an epoch below E as live. Under the #409 layout, E is the epoch of
    the current record of ADR 0045 decision 2.
  - A partitioned node that has not yet learned E is already past D,
    because its liveness writes fail.
- **PO4. Liveness.** A leader whose liveness writes keep succeeding is
  never promoted over, so no false failover happens while etcd accepts its
  writes.
- **PO5. Interplay with handover.** Switchover, migration cutover, and
  graceful release keep their rules. A switchover record blocks T_p as
  today (ADR 0042 decision 5).
- **PO6. Invariants kept.** INV-1 to INV-6 of ADR 0038 hold unchanged, with
  "claim exists" read as "a claim at epoch E exists", and E as the epoch
  of the current record of ADR 0045 decision 2 under the #409 layout.
- **PO7. Revocation outcomes.** "Revoke ownership" in ADR 0033 decision 6
  removes the node's write role. That stops its liveness writes, so its
  graphs become promotable after T_live, with no root lease revoke and
  whatever keep-alives others send. "Stop service" alone (a lease revoke)
  does not stop liveness writes, so it does not authorize a promotion
  through the second path. This keeps the three outcomes apart.

### Clock assumptions

PO1 is a statement about real time, proved from local clocks. These four
obligations say which clocks, and what happens when a clock or a process
does not behave. Each comes with cases for the history checker of
[ADR 0038](0038-per-graph-replication-protocol.md).

- **PO8. One monotonic clock that counts suspension; never wall-clock
  time.**
  - Every deadline (D_lease, D_alive), every send time (s_W, the renewal
    send time of ADR 0026 decision 4), the candidate's t_obs and its
    T_live × (1 + ρ) wait are read from one clock per process. It is
    monotonic and keeps counting while the host is suspended:
    `CLOCK_BOOTTIME` on Linux and `mach_continuous_time` on macOS. On
    Windows, the implementation names the clock it uses and tests that it
    counts sleep.
  - Wall-clock time (`SystemTime`) is never used, for a deadline, a wait,
    or a comparison between nodes. It can step backwards or forwards
    (NTP, an operator, a VM restore). No node compares its clock with
    another node's: each compares two readings of its own clock.
  - **Why suspension matters.** A clock that stops while the host sleeps
    errs in opposite directions on the two sides:
    - a candidate whose clock stopped waits longer in real time, which is
      safe;
    - a leader whose clock stopped resumes with its deadline apparently
      still ahead, while real time, and etcd's lease clock, moved on. It
      would serve after another node was promoted.
  - **Known gap in the 1.5 implementation.** The lease clock of ADR 0026
    (`SystemClock` in `knotrel-runtime`) reads Rust's `std::time::Instant`.
    That is `CLOCK_MONOTONIC` on Linux and `CLOCK_UPTIME_RAW` on macOS,
    and neither counts host suspension. The gap exists today, with or
    without this design. It was reported to the maintainer with this ADR.
    It is not changed here, and this design cannot be implemented before
    it is closed.
  - **Checker cases.** A suspension of the leader's host longer than
    T_live, with a clock that counts it and with one that does not. The
    first must never give two leaders; the second must show the gap.
- **PO9. Drift is bounded by ρ, a deployment condition.**
  - ρ is the drift margin of
    [ADR 0026](0026-ownership-epochs-and-fencing.md) decision 4: 10 %, so
    1 s on the 10 s lease. Every node's clock runs at a rate between
    1 − ρ and 1 + ρ of real time. This is condition 5 of
    [ADR 0029](0029-migration-transport-trust-boundary.md).
  - The design uses ρ on both sides of PO1. The leader shortens D_alive by
    ρ × T_live; the candidate waits T_live × (1 + ρ). Q3 = A keeps T_live
    equal to the lease time-to-live, so the margin is the same 1 s as the
    lease's.
  - **When ρ is exceeded,** the deployment is unsupported, as ADR 0029
    states. PO1 then no longer holds. A leader running slower than 1 − ρ,
    or a candidate running faster than 1 + ρ, can overlap by at most the
    excess rate error times T_live. During that overlap, the old leader
    may serve linearizable reads that miss the new leader's writes, and
    may acknowledge writes at the `leader` level that are then lost.
    Writes at the `in_sync` level still need replicas, which stop fetching
    from the old leader once they learn the new epoch.
  - A VM pause that the guest's clock does not count is, for this proof,
    an unbounded rate error. The deployment guide states that hypervisors
    must keep the guest's boot-time clock advancing across pauses and live
    migrations. Qualification checks it on the supported platforms.
  - **Checker cases.** Clock rates at 1 − ρ and 1 + ρ on every pair of
    nodes, which must pass. Rates past the bound, which must show the
    overlap, so the limit of the proof is tested and not assumed.
- **PO10. A suspension between a check and an action.** A process can
  stop at any instruction: a GC pause, `SIGSTOP`, a VM pause, or laptop
  sleep. The design keeps the order of ADR 0026 decision 4, so each check
  follows the action it guards, and the clock of PO8 counts the pause.
  - **The leader checks after the work.** The deadline
    D = min(D_lease, D_alive) is checked again after the log sync, the
    apply or the read, and before the answer.
    - A suspension before that check: on resume, the check sees D passed.
      A write then gets the unknown-outcome answer of
      [ADR 0027](0027-owner-routing-and-no-effect-answers.md); a read is
      not served.
    - A suspension after that check: the answer was decided before D, when
      no later leader existed (PO1). It leaves late, like an answer
      delayed by the network. A read's linearization point stays before D.
    - So a suspended leader never serves after its deadline. A write that
      was acknowledged at the `leader` level and then delayed is in the
      old leader's log only. That is the loss the `leader` level accepts
      ([ADR 0039](0039-replication-acknowledgement-levels.md)).
  - **The liveness write takes its send time first.** s_W is read before
    the put is sent, as the renewal send time is in ADR 0026.
    - A suspension between reading s_W and sending only moves D_alive
      earlier in real time.
    - A suspension after etcd applied the put but before its answer leaves
      D_alive unextended until the answer arrives. D_alive still counts
      from s_W, which precedes the apply.
  - **The candidate reads t_obs after the observation.** t_obs is read
    once etcd's answer with r_obs has arrived, so it follows the
    observation in real time.
    - A suspension of X before T_p only lengthens its wait.
    - T_p's comparison on `mod_revision` still catches any liveness write
      made meanwhile.
  - **Checker cases.** A pause injected at each of these points:
    - the leader between the work and the check;
    - the leader between the check and the answer;
    - the leader between reading s_W and the put;
    - the leader between the put's apply and its answer;
    - the candidate between its observation and T_p.
- **PO11. An epoch change between a liveness write and its use.**
  - The liveness key belongs to a node, not to a graph, and carries no
    epoch. T_p always uses it together with the epoch comparison of
    [ADR 0042](0042-promotion-and-fencing.md) decision 1: the catalog
    still names ℓ at epoch e.
  - Suppose the graph moves to a higher epoch after X observed r_obs and
    before T_p: by a switchover, a manual promotion, a migration cutover, or
    another candidate's promotion. T_p then fails on the epoch comparison,
    whatever the liveness key says. X starts again from the new leader's
    key at the new epoch.
  - If ℓ wins the graph back at a later epoch, its liveness writes since
    r_obs have changed `mod_revision`, so a stale observation fails.
  - A claim left over from an earlier epoch is void by decision 4.
  - **Checker cases.** Between X's observation and T_p:
    - a switchover commits;
    - another candidate is promoted;
    - ℓ regains the graph at a later epoch.

## Costs to evaluate

- **etcd write load.** One put per node per renewal interval, replicated
  and synced by etcd: N / interval writes per second, for example 33/s for
  100 nodes at 3 s. Lease keep-alives cost etcd no disk write. To be
  measured on a three-member etcd, with the latency of other control-plane
  writes under that load.
- **Revision growth and compaction.** Every put creates a revision.
  Compaction keeps the store bounded, and `mod_revision` comparisons need
  no history.
- **Watches.** Replicas watch the liveness keys of the leaders they
  follow: one key per leader node, not per graph.
- **Complexity.** A second deadline across ADRs 0026, 0031 and 0042. The
  void-by-epoch claims are already part of ADR 0045 under the #409
  layout.

## Compatibility

It requires the #409 layout and per-node etcd authentication. Without
them, any node could write another node's liveness key. It changes the
fencing rule of every node, so it ships with a capability gate (ADR 0038
Compatibility): the second promotion path is used only when every node
writes liveness keys.

## Verification and qualification

- **Verification.** The history checker of ADR 0038, with the attacker
  actor, over partitions, process pauses and host suspensions past T_live
  at each point of PO10, lost write answers, epoch changes during a
  promotion (PO11), and clock rates at and past the edge of ρ (PO9).
- **Qualification.** Control-plane write latency, and failover time with
  an attacker keeping the old lease alive, with and without the liveness
  key.

## Alternatives considered

- **Accept the residual** (option A of ADR 0042 Q7). Document it, alert on
  it, and publish a runbook with a root `lease revoke`. It is the state
  until this design is approved.
- **A Knotrel command holding root etcd credentials.** That would put a
  root credential inside the cluster it protects. Not chosen in #414
  (Q13 = A).
- **A per-graph lease.** It has the same keep-alive weakness. Rejected.

## Decided questions

Decided by the maintainer on 2026-12-17. The alternatives and their
consequences are in the history of
[#415](https://github.com/knotrel/knotrel/pull/415).

- **Q1. Whether to pursue the design: (a).** Evaluate it with #409 and
  #412: discharge PO1 to PO11 in the deterministic control plane and
  measure the costs, then decide on implementation for 1.10.0. Until
  then, option A of ADR 0042 Q7 holds: the residual, an alert and the
  root-revoke runbook.
- **Q2. Scope of the second promotion path: (a).** Promotion of
  replicated graphs only. Adoption (ADR 0031) keeps waiting for the old
  lease, or a root revoke.
- **Q3. Liveness interval and T_live: (a).** The lease's renewal interval
  (3 s) and time-to-live (10 s), both initial values to measure.
