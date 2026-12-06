# ADR 0027: owner hints and answers that guarantee no effect

Status: Accepted on 2026-12-05 (knotrel/knotrel#292). The maintainer chose
owner hints without forwarding (Q2) and 421 `graph_not_owned` on the
Experimental routes of created graphs (Q4) on 2026-12-05. The same decision
reserves the no-effect answers to cases where the server can guarantee that
nothing was applied. Issue:
[#161](https://github.com/knotrel/knotrel/issues/161).

Related: [ADR 0024](0024-whole-graph-distribution.md) (scope),
[ADR 0026](0026-ownership-epochs-and-fencing.md) (fencing),
[ADR 0028](0028-planned-migration-and-bounded-cutover.md) (migration),
[ADR 0017](0017-authentication-and-trust-boundary.md) (trust boundary),
[ADR 0019](0019-durable-writes.md) (idempotency),
[ADR 0031](0031-owner-loss-and-catalog-cleanup.md) (cleanup).

## Context

In cluster mode a request can reach a node that does not own its graph, or
reach a graph that is moving or whose owner is lost. In 1.4, a failed write
has an unknown outcome unless the error says otherwise. A client must know,
for each answer, whether resending the request is safe.

## Decision

1. **Nodes never forward a request to another node.** A node that does not
   own the graph answers with a hint to the owner. Clients, SDKs or a
   gateway follow the hint.
2. **A hint never comes before the 1.4 checks.** The order stays:
   authentication, role on the resolved tenant (403), lookup in the tenant's
   scope. A graph outside that scope answers the same 404 `graph_not_found`
   as in 1.4. Only then is ownership checked, so a hint reveals where a
   graph lives only to a principal allowed to see that it exists.
3. **A hint names only an authorized client endpoint.** That is the client
   URL the owner registered in the control plane under its own identity,
   which the operator configured on that node. A hint URL is never taken
   from a request, and it is never the internal migration listener.
4. **Answers that guarantee no effect.** These answers are given only when
   the request was refused before admission, or under the write lock before
   anything was applied:
   - 421 `graph_not_owned`, with the hint, when the node can read the
     catalog and it names another owner (Q4);
   - 503 `graph_moving`, with `Retry-After`, during a planned cutover, and
     on the destination between the commit of a move and its claim;
   - 503 `graph_owner_unavailable` when this node cannot answer for the
     graph: the owner is lost, or this node is past its lease deadline or
     cannot reach the control plane. This node applied nothing. An earlier
     attempt sent to another node keeps an unknown outcome.
5. **When a commit may have happened, the outcome stays unknown, as in
   1.4.** The answer is a distinct 503 `commit_unconfirmed`: the owner's
   lease deadline passed after a change was applied (synced, for a durable
   graph) and before the answer. It is never one of the
   answers above, and the graph does not fail. As for a timeout, a client of
   a durable graph retries with the same `Idempotency-Key` on the current
   owner. The idempotency window moves with the graph, so the retry returns
   the original outcome on the new owner too, and the write applies at most
   once.
6. **Which routes answer where.**
   - **Any node** serves the resource routes from the control-plane catalog:
     `GET /v1/graphs`, `GET`, `PATCH` and `DELETE /v1/graphs/{graph_id}`.
     Listing is cluster-wide within the tenant, and a record update is a
     transaction on the catalog. A deletion is marked in the catalog and
     completed by the owner. A graph that no owner can delete is removed as
     in [ADR 0031](0031-owner-loss-and-catalog-cleanup.md). A deletion
     during a move aborts the move first.
   - **Only the owner** serves the data, feeder, snapshot and backup routes
     of a created graph. While a move of the graph is open, `replace`
     answers 503 `graph_moving`, and nothing is applied.
   - The default graph's routes never give the answers of decisions 4
     and 5.
7. **Clients follow at most three hints.** They stop, and retry later,
   when a hint names the node that gave it, or names the same node as the
   previous hint with an epoch not higher than that hint's.

Codes, bodies and headers are in the
[API contract](../http-api.md#cluster-mode-experimental-new-in-15), marked planned.
They are Experimental and enter `docs/openapi.yaml` with their
implementation.

## Alternatives considered

- **Every node forwards to the owner.** Easier for clients, but it adds a hop
  whose failures turn more writes into unknown outcomes, and a second place
  where identity headers must be trusted. Rejected (Q2).
- **A separate router service.** It can come with
  [#163](https://github.com/knotrel/knotrel/issues/163).
- **409 for the wrong node.** 421 Misdirected Request lets a client retry on
  another connection (RFC 9110), and no existing condition uses it. 409 was
  rejected (Q4).
- **Reuse `durability_failed` for a commit that was not confirmed.** In 1.4
  that code also fails the graph, which is not the case here. Rejected.

## Consequences

- Clients of created graphs in cluster mode handle 421 and the three new
  503 codes. SDK and console support for following hints is part of #161.
  The console keeps forwarding only the routes listed in `AGENTS.md`.
- Contract tests assert, for each answer of decision 4, that the graph's
  `state_version`, contents and idempotency window are unchanged on every
  node.
