# ADR 0026: ownership epochs and lease fencing

Status: Accepted on 2026-12-05 (knotrel/knotrel#292). On 2026-12-05 the
maintainer required a new epoch for every change of owner, a stated way of
excluding the previous owner, and the handover invariant of decision 1.
Issue: [#161](https://github.com/knotrel/knotrel/issues/161).
Decision 2 amended by the maintainer on 2026-12-07
([amendment](#amendment-of-2026-12-07)).
Decision 2 amended again on 2026-12-24 by
[ADR 0035](0035-per-node-etcd-authentication.md); a further amendment is
proposed in [ADR 0034](0034-internal-listener-mutual-tls.md)
([amendments](#amendments-from-adr-0034-adr-0035-and-adr-0037)).
Decision 3 amended on 2026-12-24 for adoptions on control-plane layout 2 by
[ADR 0051](0051-adoption-over-an-excluded-holders-cutover.md).
Decision 5 amended on 2026-12-29 by [ADR 0053](0053-rebuilding-the-catalog-and-releasing-copies.md): the operator may return a
quarantined copy to service, by a catalog rebuild or by releasing it as a new
graph.

Related: [ADR 0024](0024-whole-graph-distribution.md) (scope),
[ADR 0025](0025-etcd-control-plane.md) (control plane),
[ADR 0027](0027-owner-routing-and-no-effect-answers.md) (answers),
[ADR 0028](0028-planned-migration-and-bounded-cutover.md) (migration),
[ADR 0030](0030-graph-creation-in-cluster-mode.md) (creation),
[ADR 0031](0031-owner-loss-and-catalog-cleanup.md) (owner loss),
[ADR 0019](0019-durable-writes.md), [ADR 0021](0021-backup-restore-and-format-upgrade.md).

## Context

A created graph must never have two nodes producing valid commits or answers
for it. A write that was confirmed must never disappear under the same
`GraphId`. Clocks of different machines are not synchronized, processes
pause, disks stall and networks partition.

## Decision

1. **Handover invariant.** Every claim of a graph, a re-claim by the same
   node included, creates a new ownership epoch: a 64-bit counter that only
   grows. A node accepts writes under a new epoch only when both of these
   hold:
   - no earlier claim can still produce a valid commit;
   - the state it starts from contains every commit confirmed under earlier
     epochs.
2. **What the control plane holds.**
   - A catalog entry per created graph: tenant, record, owner, epoch.
   - A node registration bound to the node's single lease.
   - Per graph, an **ownership claim** for (owner, epoch). The claim is
     bound to the owner's node lease, so it disappears in exactly two
     cases: the owner deletes it (release), or the node lease expires.

   etcd does not restrict which node writes a claim or a registration: any
   node with an accepted client certificate can write any Knotrel key
   ([ADR 0025](0025-etcd-control-plane.md) decision 3, as amended). Nodes
   create and delete only their own claims and registration because the
   code does so. Every message between nodes about a graph carries the
   epoch, and a message with an older epoch is refused.
3. **Claiming.** A node claims epoch e + 1 in a transaction that sets the
   catalog epoch to e + 1 and requires:
   - the catalog to name it as owner;
   - the catalog epoch to be e;
   - no claim to remain for the graph;
   - no migration of the graph to be in cutover.

   Before the transaction, the node records the epoch it is about to claim,
   with its own node ID, in its data directory. A graph without persistence
   keeps that record in memory, because it never moves and is never adopted.
   The node serves only once that record and the catalog agree. The old claim is gone only after a release by its owner, which
   stops serving first, or after the expiry of that owner's node lease.
   Expiry is decided by etcd's clock, and the old owner's local deadline
   (decision 4) ended earlier, by the drift margin.
4. **A node serves a graph only while it holds the claim and its node
   lease.** The node computes a local lease deadline from its monotonic
   clock: the time it **sent** the last successful renewal, plus the
   time-to-live, minus a margin for clock-rate drift. The deadline is
   checked:
   - at admission;
   - under the graph's write lock, before a batch or an import is applied;
   - before every answer, after the work: after the log sync of a durable
     graph, after an in-memory apply, after a read.

   Nothing is applied without a valid deadline. When the deadline passes
   after a change was applied and before its answer, the answer is the
   unknown outcome of [ADR 0027](0027-owner-routing-and-no-effect-answers.md),
   and the change stays in the owner's state. A node past its deadline
   answers the routes of every created graph as described in ADR 0027,
   until its deadline is valid again: after a renewal while its lease is
   alive, or after claiming again (decision 5) once the lease expired.
5. **After a restart, a long pause or a partition**, a node whose lease
   expired holds no claim any more. It creates a new lease, resolves any
   migration record of each graph
   ([ADR 0028](0028-planned-migration-and-bounded-cutover.md)), then claims
   again as in decision 3. If the catalog names another owner, or an epoch
   that is neither its newest recorded epoch nor one less (a claim recorded
   locally whose transaction failed), the node **quarantines** its copy. The files are kept for the operator, never served, never adopted
   ([ADR 0031](0031-owner-loss-and-catalog-cleanup.md)), and reported. A
   node whose lease did not expire keeps its claims and resumes after a
   successful renewal.

## Amendment of 2026-12-07

Decided by the maintainer on 2026-12-07. Decision 2 first said that etcd's
access rules let a node create and delete only its own claims and
registration. etcd cannot enforce that in 1.5 (see the
[amendment of ADR 0025](0025-etcd-control-plane.md#amendment-of-2026-12-07)):
a claim's key is named after the graph, not the node, and etcd's user
authentication does not work with Knotrel's client. A node holding an
accepted certificate can therefore write any claim. The handover invariant
still holds among nodes that run Knotrel's code; a compromised node is
outside it. Per-node key isolation is deferred to [#333](https://github.com/knotrel/knotrel/issues/333),
together with native mTLS ([#223](https://github.com/knotrel/knotrel/issues/223)).

## Amendments from ADR 0034, ADR 0035 and ADR 0037

- **From [ADR 0035](0035-per-node-etcd-authentication.md)**, accepted on
  2026-12-24, the second paragraph of decision 2 reads: "With etcd's user
  authentication on, etcd lets only node N write its registration `nodes/N`.
  Any node can still write any claim, catalog entry or migration record:
  nodes create and delete only their own claims because the code does so.
  etcd does not authorize lease keep-alives, so another node can delay the
  expiry of a lease. That costs availability, never a second owner, because
  an owner's local deadline (decision 4) is extended only by its own
  renewals."
- **From [ADR 0034](0034-internal-listener-mutual-tls.md)**, proposed, it
  would add: "With internal mutual TLS on, a message between nodes comes from
  the node whose registered internal URL the peer's certificate names."
- **From [ADR 0037](0037-per-node-write-isolation.md)**, accepted on
  2026-12-24: on control-plane layout 2, every claim and handover moves under
  the writing node's own keys, so what the ADR 0035 point says about
  other nodes' claims, catalog entries and migration records applies to
  layout 1 only.
  Decisions 1, 3 and 4 are kept.

## Alternatives considered

- **Check ownership at admission only.** A request admitted just before a
  handover could be applied after the new owner started. Rejected.
- **Re-claim under the same epoch.** An older copy of the data, taken
  before a re-claim, would carry the same epoch as the newer state and
  could be adopted, losing confirmed writes. Rejected: every claim
  increments the epoch.
- **One lease per graph.** Renewal traffic grows with the number of graphs,
  for no gain: claims bound to the node lease are released one by one
  anyway. Rejected.
- **Renew an expired lease on return.** An expired etcd lease cannot be
  renewed, and re-binding without a compare-and-set races with an operator's
  adoption. Rejected.

## Consequences

- Leases assume clock rates bounded by the drift margin. This is a
  deployment condition
  ([ADR 0029](0029-migration-transport-trust-boundary.md)).
- A node that loses etcd stops serving all its created graphs once its
  deadline passes. Its default graph keeps serving.
- The epoch record in the node-local catalog needs a new catalog format
  version. It is written only in cluster mode, after the operator's opt-in
  upgrade of ADR 0021 decision 7
  ([#294](https://github.com/knotrel/knotrel/issues/294)). A server not in
  cluster mode keeps writing version 1. The version is added to section 7.1
  of the compatibility policy with its implementation.
- The deterministic fault-injection tests check the invariant (test plan on
  #161). They include a write synced by an owner that loses its lease
  before the answer, then retried with the same `Idempotency-Key` on the
  new owner.
