# ADR 0024: opt-in distribution of whole created graphs

Status: Accepted on 2026-12-05 (knotrel/knotrel#292). The maintainer set the
compatibility constraints on 2026-12-05 and approved, the same day, that
`standalone` graphs do not move in v1.5.0 (Q3). Issue:
[#161](https://github.com/knotrel/knotrel/issues/161), parent
[#153](https://github.com/knotrel/knotrel/issues/153).

Related, all from the same decision of 2026-12-05:
[ADR 0025](0025-etcd-control-plane.md) (control plane),
[ADR 0026](0026-ownership-epochs-and-fencing.md) (ownership and fencing),
[ADR 0027](0027-owner-routing-and-no-effect-answers.md) (routing and
answers), [ADR 0028](0028-planned-migration-and-bounded-cutover.md)
(migration), [ADR 0029](0029-migration-transport-trust-boundary.md)
(migration transport), [ADR 0030](0030-graph-creation-in-cluster-mode.md)
(creation), [ADR 0031](0031-owner-loss-and-catalog-cleanup.md) (owner
loss), [ADR 0032](0032-cluster-code-in-the-published-binary.md)
(packaging). Earlier: [ADR 0015](0015-graph-runtime-and-registry.md),
[ADR 0019](0019-durable-writes.md),
[ADR 0021](0021-backup-restore-and-format-upgrade.md),
[ADR 0022](0022-persistent-catalog-and-idempotent-creation.md).

## Context

In 1.4 a process holds a default graph and the graphs created through
`/v1/graphs`, and their total size is bounded by one machine. v1.5.0 lets an
operator add nodes and move complete graphs between them. There is no
vertex-level sharding, no cross-graph transaction and no replication.
Replication and automatic failover are
[#162](https://github.com/knotrel/knotrel/issues/162).

v1.5.0 is a minor release. With the default configuration, it must not
change any Stable contract of the
[compatibility policy](../compatibility.md).

## Decision

1. **Cluster mode is opt-in** and off by default. Without it, a 1.5 server
   behaves as a 1.4 server.
2. **Only created graphs are distributed.** Each node keeps its own default
   graph. That graph is not in the cluster catalog, never moves, and the
   single-graph routes keep serving it as in 1.4. A created graph lives on
   exactly one node at a time, its owner.
3. **Compatibility constraints:**
   - With the default configuration, 1.4 behavior is kept unchanged: every
     Stable contract, and also the Experimental contracts of created graphs.
     That covers graph IDs; feeder cursors (`generation`, `state_version`,
     `applied_source_position`, delivery sequences); the meaning of every
     `/v1/info` field; HTTP statuses and error codes for every existing
     condition.
   - Every route, setting, field, metric and answer that only cluster mode
     has starts Experimental.
   - Each backup, restore, WAL or budget surface this work changes keeps its
     own class in `docs/stability.md`. An Experimental surface may change,
     listed in the release notes and, for HTTP, in `docs/openapi.yaml`. A
     Stable one follows section 3 of the policy, and a storage format
     follows section 7.1.
   - A need to break a Stable contract goes to the maintainer before it is
     implemented, with an additive alternative or a deprecation path to 2.0.
4. **Which created graphs can move (Q3):**

   | `mode` | `authority` / `persistence` | Movable in v1.5.0 |
   | --- | --- | --- |
   | `durable` | `knotrel` / `wal` | yes |
   | `source_managed` | `external` / `snapshot` | yes |
   | `source_managed` | `external` / `none` | no: nothing carries its cursors |
   | `standalone` | `direct` / `none` | no: no log for catch-up and no idempotency for retries |

   A move preserves the graph's identity and cursors. A graph that cannot
   move preserves them by staying where it is.
5. **No automatic failover.** A graph whose owner is lost is unavailable
   until the owner returns or the operator acts
   ([ADR 0031](0031-owner-loss-and-catalog-cleanup.md)).

## Alternatives considered

- **Distribute the default graph too.** It would change where the Stable
  single-graph routes are served and what `/ready` describes. Rejected.
- **Vertex-level sharding or cross-graph transactions.** Out of scope by
  #161: connectivity across shards needs a distributed algorithm.
- **Move `standalone` graphs by refusing writes for the whole copy.** The
  write stop would grow with the graph, and retries would not be safe.
  Rejected for v1.5.0 (Q3).
- **Fail over to the last copy when an owner is lost.** It would serve stale
  data before a replication contract exists. Rejected: #162.

## Consequences

- Single-node users see no change in behavior or configuration.
  Contract tests check this on a binary that contains the cluster code with
  cluster mode off. They check the 1.4 behavior of IDs, cursors, retries and
  HTTP answers, besides the `public API` and `API compatibility` CI checks
  (test plan on #161).
- Clients of created graphs in cluster mode handle the answers of
  [ADR 0027](0027-owner-routing-and-no-effect-answers.md).
- Graphs that cannot move block a drain until they are deleted, unless the
  operator forces the drain and accepts their loss.
- Placement of graphs, cluster-wide tenant quotas, anti-affinity and
  capacity reservations are scoped on #161. Routes and settings are in the
  [API contract](../http-api.md#cluster-mode-experimental-new-in-15), marked
  planned.
