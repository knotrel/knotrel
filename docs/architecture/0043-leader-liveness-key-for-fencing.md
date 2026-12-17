# ADR 0043: a leader-written liveness key for fencing (proposed design)

Status: **Proposed design** on 2026-12-17, **not approved**. On 2026-12-17
the maintainer preferred to design option B of
[ADR 0042](0042-promotion-and-fencing.md) Q7 together with
[#409](https://github.com/knotrel/knotrel/issues/409) and
[#412](https://github.com/knotrel/knotrel/issues/412). Its costs and
invariants are to be evaluated before any approval of its
implementation. This ADR states the design and its proof obligations; it
decides nothing yet. Issue:
[#403](https://github.com/knotrel/knotrel/issues/403). Open questions at
the end, Q1 to Q3.

Related: [ADR 0026](0026-ownership-epochs-and-fencing.md) (claims and
local deadlines), [ADR 0038](0038-per-graph-replication-protocol.md)
(invariants), [ADR 0042](0042-promotion-and-fencing.md) (promotion), and
the identity ADRs proposed in
[#414](https://github.com/knotrel/knotrel/pull/414): ADR 0033 decisions 6
and 7 (revocation; the keep-alive residual), ADR 0035 (per-node etcd users), ADR 0037
(per-node write isolation, #409).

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

## Proposed design

1. **The liveness key.** Each node n writes `n/<n>/alive` every renewal
   interval: a plain put, authorized by n's own etcd user under the #409
   layout. The key is not bound to a lease. Its value is a counter; its
   meaning is its etcd `mod_revision`.
2. **The leader's deadline.** A node's local deadline becomes
   `D = min(D_lease, D_alive)`:
   - D_lease is the deadline of ADR 0026 decision 4;
   - D_alive is the send time of n's last *confirmed* write of
     `n/<n>/alive`, plus T_live, minus the drift margin.

   A node serves only before D. A write whose answer was lost does not
   extend D_alive.
3. **Promotion without the claim gone.** The promotion transaction T_p of
   ADR 0042 decision 1 gains a second way to satisfy its precondition 2.
   Either:
   - the old claim is gone, as today; or
   - candidate X observed `n/<ℓ>/alive` at revision r_obs, at its local
     time t_obs. Since then, X's monotonic clock has advanced by at least
     T_live × (1 + ρ). T_p compares `mod_revision(n/<ℓ>/alive) == r_obs`.
4. **Old claims become void by epoch.** After a promotion through the
   second path, the old claim may still exist, kept alive by someone. A
   claim therefore counts only when its epoch equals the catalog epoch E,
   in routing, in serving checks and in every transaction that requires
   "no claim". This amends ADR 0026 decision 3 and ADR 0037 decision 5. The
   stale claim disappears when its lease ends, or by a root revoke, with no
   effect meanwhile.
5. **Scope.** Automatic and manual promotion of replicated graphs. Whether
   adoption (ADR 0031) also uses the second path is Q2.

## Proof obligations

Each must be shown in the deterministic in-memory control plane before
approval. The tests include an attacker actor that keeps any lease alive
and writes anything under its own name.

- **PO1. No two leaders.**
  - Let W be ℓ's last confirmed liveness write, sent at real time s_W. With
    clock rates bounded by ρ, D_alive ends in real time no later than
    s_W + T_live.
  - T_p's comparison succeeds only if no write of `n/<ℓ>/alive` was applied
    after r_obs. So s_W precedes X's observation, which precedes t_obs in
    real time.
  - X waits until local elapsed time ≥ T_live × (1 + ρ), which is at least
    T_live of real time.
  - So T_p commits after D_alive has ended, and ℓ no longer serves.
- **PO2. Unconfirmed writes only delay.** A write by ℓ whose answer was
  lost, but which etcd applied, changes `mod_revision`. T_p then fails.
  Such writes can delay a promotion, never allow an unsafe one.
- **PO3. Void claims are void everywhere.**
  - No route, serving check, handover, adoption or creation treats a claim
    with an epoch below E as live.
  - A partitioned node that has not yet learned E is already past D,
    because its liveness writes fail.
- **PO4. Liveness.** A leader whose liveness writes keep succeeding is
  never promoted over, so no false failover happens while etcd accepts its
  writes.
- **PO5. Interplay with handover.** Switchover, migration cutover, and
  graceful release keep their rules. A switchover record blocks T_p as
  today (ADR 0042 decision 5).
- **PO6. Invariants kept.** INV-1 to INV-6 of ADR 0038 hold unchanged, with
  "claim exists" read as "a claim at epoch E exists".
- **PO7. Revocation outcomes.** "Revoke ownership" in ADR 0033 decision 6
  removes the node's write role. That stops its liveness writes, so its
  graphs become promotable after T_live, with no root lease revoke and
  whatever keep-alives others send. "Stop service" alone (a lease revoke)
  does not stop liveness writes, so it does not authorize a promotion
  through the second path. This keeps the three outcomes apart.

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
- **Complexity.** A second deadline, and void-by-epoch claims, across
  ADRs 0026, 0031, 0037 and 0042.

## Compatibility

It requires the #409 layout and per-node etcd authentication. Without
them, any node could write another node's liveness key. It changes the
fencing rule of every node, so it ships with a capability gate (ADR 0038
Compatibility): the second promotion path is used only when every node
writes liveness keys.

## Verification and qualification

- **Verification.** The history checker of ADR 0038, with the attacker
  actor, over partitions, pauses past T_live, lost write answers, and clock
  rates at the edge of ρ.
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

## Open questions for the maintainer

Each question gives its alternatives, the recommendation with its reasons, and the consequences of each alternative for performance, consistency, availability and data-loss risk.

- **Q1. Whether to pursue the design.**
  - **Alternatives:**
    - (a) evaluate it with #409 and #412: discharge PO1 to PO7 in the deterministic control plane and measure the costs, then decide on implementation for 1.10.0;
    - (b) drop it and keep option A of ADR 0042 Q7: the residual, an alert and the root-revoke runbook.
  - **Recommendation:** (a). It is the maintainer's stated preference, and it is the only design found that removes the keep-alive denial of failover without a root credential in the cluster.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | one etcd put per node per interval once implemented; none before | a second deadline and void-by-epoch claims to prove | failover no longer blocked by keep-alives | none: safety holds either way |
    | (b) | none | unchanged | a compromised node or a stolen certificate can block failover until a root revoke | none |

- **Q2. Scope of the second promotion path.**
  - **Alternatives:**
    - (a) promotion of replicated graphs only;
    - (b) also adoption of a lost owner's graph (ADR 0031).
  - **Recommendation:** (a). Adoption already needs the operator, who can run a root revoke. Promotion is where an automatic decision is blocked.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | no difference | fewer rules changed | adoption still waits for the old lease | none |
    | (b) | no difference | ADR 0031 also amended | adoption no longer waits for the old lease | none |

- **Q3. Liveness interval and T_live.**
  - **Alternatives:**
    - (a) the lease's own renewal interval (3 s) and time-to-live (10 s), both initial values to measure;
    - (b) a longer interval (5 s) with T_live of 15 s.
  - **Recommendation:** (a). Same detection time as today, and no new tuning dimension.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | about N/3 etcd writes per second | same proof either way | RTO as with leases | none |
    | (b) | about N/5 etcd writes per second | same proof | a longer RTO | none |
