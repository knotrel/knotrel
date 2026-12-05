# ADR 0030: graph creation in cluster mode

Status: Accepted on 2026-12-05 (knotrel/knotrel#292), as part of the
maintainer's decision of 2026-12-05 on whole-graph distribution. Issue:
[#161](https://github.com/knotrel/knotrel/issues/161).

Related: [ADR 0022](0022-persistent-catalog-and-idempotent-creation.md)
(catalog and creation idempotency),
[ADR 0026](0026-ownership-epochs-and-fencing.md) (claims),
[ADR 0027](0027-owner-routing-and-no-effect-answers.md) (no forwarding),
[ADR 0031](0031-owner-loss-and-catalog-cleanup.md) (cleanup).

## Context

In 1.4, `POST /v1/graphs` answers 201 only once the graph's record is
published, together with a durable graph's empty log (ADR 0022 decision 2).
In cluster mode the node that receives the request may not be the one that
should own the graph, and nodes do not forward requests
([ADR 0027](0027-owner-routing-and-no-effect-answers.md)).

## Decision

1. **The creation is coordinated through the control plane.** The node that
   receives `POST /v1/graphs` writes, in one transaction:
   - the catalog entry, which names the chosen owner, with the record in
     `loading`;
   - the creation idempotency entry of ADR 0022, with the same window and
     limit, now cluster-wide;
   - a capacity reservation on the owner;
   - the cluster-wide tenant quota check.
2. **201 only after the owner confirms.** The chosen owner claims the graph
   at epoch 1 ([ADR 0026](0026-ownership-epochs-and-fencing.md)), publishes
   its local record (a durable graph's empty log included) and marks the
   entry `active`, in a transaction that requires the entry to be still
   `loading`. A creation deleted meanwhile is therefore never finished. The
   receiving node answers 201 once it sees that mark.
3. **When the owner does not confirm within the request timeout, the
   outcome is unknown.** A retry with the same `Idempotency-Key` returns the
   same graph. An owner finishes its pending creations when it restarts. An
   entry whose owner is lost before confirming can be deleted by any node
   ([ADR 0031](0031-owner-loss-and-catalog-cleanup.md)).
4. **Placement.** The receiving node chooses the owner from the advertised
   capacities, preferring itself when it has room. Placement rules,
   cluster-wide quotas and anti-affinity are scoped on #161. On each node,
   `KNOTREL_TENANT_MAX_GRAPHS` and `KNOTREL_MAX_GRAPHS` keep counting that
   node's graphs.

## Alternatives considered

- **Answer 201 when the catalog entry is written.** The graph could then
  never materialize, and a durable graph would have no log after a success
  answer, unlike 1.4. Rejected.
- **Create only on the node that receives the request.** Placement would
  then be left to clients and gateways. Rejected: #161 asks for
  resource-aware placement.

## Consequences

- A creation in cluster mode waits for a round trip through the control
  plane and the owner. Its latency is measured in #189.
- The creation idempotency entries move from the node-local catalog to the
  control plane in cluster mode.
