# ADR 0031: owner loss and catalog cleanup

Status: Accepted on 2026-12-05 (knotrel/knotrel#292), as part of the
maintainer's decision of 2026-12-05: no automatic failover, and a new owner
starts from a state that contains every confirmed commit. Issue:
[#161](https://github.com/knotrel/knotrel/issues/161).
Amended on 2026-12-24 for adoptions on control-plane layout 2 by
[ADR 0051](0051-adoption-over-an-excluded-holders-cutover.md): the open
cutover of an excluded holder no longer blocks the adoption.
Amended on 2026-12-29 by [ADR 0053](0053-rebuilding-the-catalog-and-releasing-copies.md), which adds the release of a
quarantined copy as a new graph.

Related: [ADR 0024](0024-whole-graph-distribution.md) (no failover),
[ADR 0026](0026-ownership-epochs-and-fencing.md) (claims and epochs),
[ADR 0021](0021-backup-restore-and-format-upgrade.md) (restore),
[ADR 0022](0022-persistent-catalog-and-idempotent-creation.md) (catalog).

## Context

Without replication, the only copy of a graph's latest commits is on its
owner. When the owner is lost, its graphs become unavailable. The operator
needs a safe way to bring a graph back, or to remove it, and catalog
entries must not outlive what they describe.

## Decision

1. **Nothing reassigns a graph on its own.** While its owner holds no claim
   and no other node does, the graph is unavailable on every node.
2. **Adoption keeps the identity only with the lost owner's final data.**
   The operator attaches that owner's data to another node: the volume
   holding its data directory, or files copied from it. This is allowed only
   once the old process is confirmed stopped or its volume detached.
   Knotrel cannot fence another host (ADR 0021 decision 5), so this check is
   the operator's responsibility. The adopting node claims as in
   [ADR 0026](0026-ownership-epochs-and-fencing.md) decision 3, except that
   the same transaction makes it the owner. Knotrel checks that the adopted
   data was recorded by the catalog's owner node (not a migration copy, not
   a quarantined copy), and that its newest recorded epoch is the catalog
   epoch, or one more for a claim the catalog never recorded. These checks
   reject any copy made under an earlier claim, because every claim
   increments the epoch. They cannot tell apart two states taken under the
   same claim. That the files are the owner's final state, taken after the
   process stopped and not from an earlier snapshot of the volume, is the
   operator's responsibility, like the stop itself.
3. **A backup restores into a new identity.** That is the default restore of
   ADR 0021. Writes after the backup are not in it, so it gets a new
   `GraphId`. In cluster mode, a restore that keeps the identity of a graph
   still in the catalog is refused with the existing 409 `graph_id_taken`.
4. **Any node can delete what no owner can.** With `graph-admin` on the
   tenant, `DELETE /v1/graphs/{graph_id}` on any node removes from the
   catalog a graph whose owner is lost, including a creation that owner
   never confirmed ([ADR 0030](0030-graph-creation-in-cluster-mode.md)). A returning owner
   that finds its graph deleted removes its files instead of quarantining
   them. A forced drain deletes, in the catalog, the graphs it gives up.
5. **Graphs whose content does not survive a restart keep their 1.4
   lifetime.** A `standalone` graph's entry is removed when its owner
   restarts, as its content is lost then in 1.4 too. A lease lost and
   claimed again within the same process keeps the graph and its content. A
   `source_managed` graph without persistence keeps its entry, comes back
   uninitialized on its owner as in 1.4, and can be deleted like any other
   graph whose owner is lost.

## Alternatives considered

- **Restore a backup into the same identity.** Writes confirmed after the
  backup would silently disappear. Rejected.
- **Adopt any copy of the files.** An older copy would lose confirmed
  writes under the same `GraphId`. Rejected in favour of the epoch check.

## Consequences

- An owner that is lost makes its graphs unavailable until it returns or
  the operator adopts or deletes them. There is no availability promise.
- In cluster mode, a same-identity restore of a catalogued graph answers 409
  `graph_id_taken`. This changes the Experimental backup surface, and the
  release notes list the change.
