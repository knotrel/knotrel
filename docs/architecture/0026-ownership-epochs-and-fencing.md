# ADR 0026: ownership epochs and lease fencing

Status: Accepted on 2026-12-05 (knotrel/knotrel#292). On 2026-12-05 the
maintainer required a new epoch for every change of owner, a stated way of
excluding the previous owner, and the handover invariant of decision 1.
Issue: [#161](https://github.com/knotrel/knotrel/issues/161).

Related: [ADR 0024](0024-whole-graph-distribution.md) (scope),
[ADR 0025](0025-etcd-control-plane.md) (control plane),
[ADR 0028](0028-planned-migration-and-bounded-cutover.md) (migration),
[ADR 0019](0019-durable-writes.md) (durable writes),
[ADR 0021](0021-backup-restore-and-format-upgrade.md) (backup and format
upgrade), [ADR 0022](0022-persistent-catalog-and-idempotent-creation.md)
(catalog).

## Context

A created graph must never have two nodes producing valid commits or answers
for it. A write that was confirmed must never disappear under the same
`GraphId`. Clocks of different machines are not synchronized, processes
pause, disks stall and networks partition.

## Decision

1. **Handover invariant.** Every change of owner creates a new ownership
   epoch, a 64-bit counter that only grows. The new owner accepts writes
   only when both of these hold:
   - the previous owner can no longer produce a valid commit;
   - the state the new owner starts from contains every commit the previous
     owner confirmed.

   The rules below enforce the invariant.
2. **What the control plane holds.**
   - A catalog entry per created graph: tenant, record, owner, epoch.
   - A node registration bound to that node's single lease.
   - Per graph, an **ownership claim** for (owner, epoch). The claim is
     bound to the owner's node lease, so it disappears in exactly two
     cases: the owner deletes it (release), or the node lease expires.

   etcd's access rules let a node create and delete only its own claims and
   registration. Every message between nodes about a graph carries the
   epoch, and a message with an older epoch is refused.
3. **A node serves a graph only while it holds the claim and its node
   lease.** The node computes a local lease deadline from its monotonic
   clock: the time it **sent** the last successful renewal, plus the
   time-to-live, minus a margin for clock-rate drift. The deadline is
   checked:
   - at admission;
   - under the graph's write lock, before a batch is applied;
   - after a durable graph's log sync, before the success answer;
   - after a read, before its answer.

   A batch is never applied without a valid deadline. When the deadline
   passes between the sync and the answer, the write may be committed, and
   the answer is an unknown outcome
   ([ADR 0027](0027-owner-routing-and-no-effect-answers.md)). The write
   stays in the owner's log.
4. **The new owner claims only when the old claim is gone.** A node creates
   its claim for epoch e + 1 in a transaction that requires:
   - the catalog to name it as owner at e + 1;
   - no claim to remain for the graph.

   The old claim is gone only after a release by the previous owner, which
   stops serving first, or after the expiry of the previous node's lease.
   Expiry is decided by etcd's clock. The previous owner's local deadline
   ended earlier, by the drift margin.
5. **Re-acquiring after a restart or a reconnect.** A node whose lease
   expired, after a restart, a long pause or a partition, holds no claim
   any more. It creates a new lease. Before serving each graph again it:
   1. resolves any migration record of that graph
      ([ADR 0028](0028-planned-migration-and-bounded-cutover.md));
   2. re-claims in a transaction that requires: the catalog names it as
      owner at its locally stamped epoch e, no claim exists, and no
      migration of the graph is in cutover or committed.

   If the transaction fails because the epoch moved or another node owns
   the graph, the node **quarantines** its copy: the files are kept for the
   operator, the graph is never served, and the copy is reported. A node
   whose lease did not expire keeps its claims and resumes after a
   successful renewal.
6. **The local catalog stamps the epoch, in cluster mode only.** The
   node-local catalog of ADR 0022 records the epoch under which the node
   holds each graph. That needs a new catalog format version. Cluster mode,
   and joining a cluster, write it only after the operator's opt-in upgrade
   of ADR 0021 decision 7
   ([#294](https://github.com/knotrel/knotrel/issues/294)). A server not in
   cluster mode keeps writing version 1.
7. **Ownership starts at creation, at epoch 1.** A creation writes:
   - the catalog entry naming the chosen owner;
   - the creation idempotency entry of ADR 0022;
   - a capacity reservation.

   It answers 201 only once the owner has claimed the graph and published
   its local record, a durable graph's empty log included. Until then the
   record is `loading`, an existing status. If the owner does not confirm
   within the request timeout, the outcome is unknown. A retry with the same
   `Idempotency-Key` then returns the same graph, and the owner finishes
   pending creations when it restarts. A graph whose owner is lost before
   that confirmation is handled as in decision 8.
8. **Losing an owner.** Nothing reassigns a graph on its own. When the owner
   is lost, the graph keeps its identity on another node only with that
   owner's final log. The operator either:
   - **Attaches the lost owner's data to another node.** That means the
     volume holding its data directory, or files copied from it, and only
     once the old process is confirmed stopped or its volume detached.
     Knotrel cannot fence another host (ADR 0021 decision 5), so this check
     is the operator's responsibility. The adopting node takes over in a
     transaction that requires the old claim to be gone and the epoch to be
     unchanged, and that sets the epoch to e + 1. It then recovers from that
     log as after a restart.
   - **Restores a backup into a new identity**, the default restore of
     ADR 0021. Writes after the backup are not in it, so the backup gets a
     new `GraphId`. In cluster mode, a restore into the identity of a graph
     whose owner is lost is refused.

## Alternatives considered

- **Check ownership at admission only.** A request admitted just before a
  handover could be applied after the new owner started. Rejected.
- **One lease per graph.** Renewal traffic grows with the number of graphs,
  for no gain: claims bound to the node lease are released one by one
  anyway. Rejected.
- **Renew an expired lease on return.** An expired etcd lease cannot be
  renewed, and re-binding without a compare-and-set races with an operator's
  adoption. Rejected in favour of decision 5.
- **Restore a backup into the same identity after an owner loss.** It would
  silently drop writes confirmed after the backup. Rejected.

## Consequences

- Leases assume clock rates bounded by the drift margin. This is a
  deployment condition ([ADR 0029](0029-migration-transport-trust-boundary.md)).
- A node that loses etcd stops serving all its created graphs once its
  deadline passes. Its default graph keeps serving.
- Refusing a same-identity restore of a graph whose owner is lost changes
  the Experimental backup surface. The release notes list it.
- The deterministic fault-injection tests check the invariant (test plan on
  #161). They include a write synced by an owner that loses its lease
  before the answer, then retried with the same `Idempotency-Key` on the
  new owner.
