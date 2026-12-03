# ADR 0020: memory budgets and whole-graph residency

Status: Accepted on 2026-12-02 (knotrel/knotrel#259). Scope decisions
Q1–Q6 approved by the maintainer on 2026-12-02, with the refinements recorded
in decisions 1, 3, 5, 7, 8 and 9. Issue:
[#159](https://github.com/knotrel/knotrel/issues/159). Decision 5 is
superseded by [ADR 0023](0023-growth-reservation-and-reconciliation.md)
(growth reservation and reconciliation); the other decisions stand.

Related: [ADR 0015](0015-graph-runtime-and-registry.md) (runtime and
registry), [ADR 0016](0016-authority-snapshots-and-restore.md) (authority,
snapshots and restore; residency `resident` and, later, `bounded`),
[ADR 0019](0019-durable-writes.md) (durable writes),
[ADR 0022](0022-persistent-catalog-and-idempotent-creation.md) (persistent
catalog), the
[v1.4 durable storage integration specification](../design/v1.4-durable-storage-integration.md)
(section 2.5, recoverability).

## Context

In 1.3 every registered graph stays in memory until it is deleted. Tenant
quotas bound the number of graphs and jobs (ADR 0015 decision 4), and graph
limits bound nodes and edges, but nothing bounds the memory of all graphs
together. A process with many graphs either runs out of memory or needs
limits low enough to waste most of it.

v1.4.0 makes some graphs recoverable from disk: a `knotrel/wal` graph, and an
`external/snapshot` graph with a published snapshot (integration
specification, section 2.5). Such a graph can leave memory and come back
without losing anything acknowledged. A graph with persistence `none` cannot.

The runtime does not know how much memory a graph uses. The engines expose
node and edge counts, not allocated bytes, and the process RSS also contains
allocator overhead, request buffers and freed memory not yet returned to the
system.

## Decision

1. **Budgets in accounted bytes, at three scopes.** A global budget for the
   process, a budget per tenant and a budget per graph. Each one bounds
   *accounted bytes*. The default graph and every other graph count against
   the global budget; the default graph is exempt from tenant budgets, as
   from tenant quotas. **Q1:** accounted bytes have two disjoint parts, so
   nothing is counted twice:
   - **the engine's part.** Each engine in `knotrel-core` reports the bytes
     of its own allocations: the capacity of the containers that the graph
     owns (adjacency, indexes, forests, the optional node index). It is an
     additive method (ADR 0018), added in a separate PR limited to the core.
   - **the runtime's part.** The runtime adds what lives outside the engine:
     a fixed amount per graph for its registry entry, record, admission
     lanes and synchronization state (including the bounded deduplication or
     idempotency window), and the *reservations* of work in progress (loads,
     imports, restores, replays, rebuilds and growing batches), each
     reserved for its expected peak before it starts.

   The runtime never measures RSS. Request bodies and response buffers are
   not accounted: they are bounded by the existing request limits.

2. **Accounted bytes are not RSS.** The budget governs accounted bytes; the
   container or cgroup limit remains the protection of the whole process.
   Knotrel does not promise a process RSS cap. The global budget is set below
   the cgroup limit, leaving room for allocator overhead, request memory and
   anything the estimates miss. Exceeding the cgroup limit ends the process as
   any OOM kill does: durable graphs recover from disk, catalogued external
   graphs come back through their source, and `direct/none` graphs are lost.
   The deployment guide documents this, and the margin is calibrated in
   [#188](https://github.com/knotrel/knotrel/issues/188), not promised here.

3. **Only whole, inactive, recoverable `bounded` graphs are evicted.**
   **Q2:** a graph is a candidate only if its residency, fixed at creation
   (ADR 0016 decision 1), is `bounded`, and `bounded` is accepted only for
   combinations that are recoverable by section 2.5 (`knotrel/wal`, and
   `external/snapshot`). The default graph is `resident`. A `resident` graph
   counts against the budgets and is never unloaded. A graph is inactive when
   nothing pins it: no handle, no admitted or queued job, no feeder session
   for an external graph, no load, checkpoint or backup in progress. A worker
   that keeps running after its HTTP request timed out keeps its pin until it
   ends (ADR 0015). A `knotrel/wal` graph needs nothing before it is unloaded,
   because every visible change is already durable (ADR 0019 decision 3); a
   checkpoint is taken first if the log since the last one exceeds the
   automatic checkpoint size. An unloaded graph keeps its registry entry and
   record; only its state leaves memory. A graph is never partly unloaded.

4. **Residency states.** A `bounded` graph is `resident`, `unloading`,
   `unloaded` or `loading`. A job for an unloaded graph starts a load, and
   concurrent jobs for the same graph share that load. A loaded `knotrel/wal`
   graph serves at its last commit position. A load that fails leaves the
   graph unloaded and visible as failed to load, without affecting other
   graphs; deletion during a load cancels it and releases its reservation.

5. **Reservations are atomic over the three budgets.** A reservation checks
   the graph, tenant and global budgets and takes the bytes from all three in
   one step, or from none. Two reservations competing for the last bytes of
   a budget cannot both succeed. Loads, imports, restores and creations
   reserve their expected peak before they start, before any state changes,
   and give back the difference once the graph's estimate is known. Loads are
   bounded by a process-wide number of concurrent loads, separate from the
   import permit. When a reservation does not fit, the runtime evicts
   inactive `bounded` graphs, least recently used first: for a tenant over
   its own budget, only that tenant's graphs; for the global budget, any
   tenant's.

   **Q4, writes.** Before a batch that can make a graph grow, the worker
   holds the graph write lock and reserves an upper bound of that growth.
   The engine computes the bound from the batch's possible new nodes and edges
   (at most two nodes and one edge per link, one node per node addition)
   and from its current container capacities, so a reallocation that the
   batch would trigger is counted at its peak, old and new buffers together.
   A batch with no operation that can add a node or an edge reserves nothing.
   The reservation is released after the batch: after its commit for a
   durable graph (ADR 0019 decision 3), after the apply otherwise, and also
   when the batch fails. The graph's accounted bytes are then set to its new
   estimate. A batch whose reservation is refused is refused before it
   applies anything: data and revision are unchanged, and reads keep being
   served. A write never waits for an eviction while it holds the graph lock.

6. **Hysteresis and cooldown.** Eviction starts when accounted bytes exceed a
   high watermark of the global budget and continues down to a lower one, so
   one load does not trigger one eviction at a time. A graph that has just
   been loaded is not evicted again for a cooldown period, unless nothing
   else can be evicted for a reservation that would otherwise be refused.

7. **Temporary saturation is distinct from a graph that is too large.**
   **Q3:**
   - A graph whose estimate alone exceeds an applicable budget (its graph
     budget, its tenant's, or the global one) is refused at once as
     `graph_too_large` (409). Waiting cannot help it.
   - A load that fits alone waits, in a bounded first-come, first-served
     queue and until the request's deadline, as long as evicting inactive
     graphs or finishing work could make room. If nothing evictable or in
     progress could, or the deadline passes, it is refused as temporarily
     saturated (`memory_busy`, 503, retryable).
   - A creation, import or restore whose reservation is refused is refused at
     once, before it changes any state: no catalog entry, no graph, no change
     to an existing graph.
   - A write refused under decision 5 is refused as `memory_budget_exceeded`
     (409) when its graph or tenant budget is the limit, and as `memory_busy`
     (503) when only the global budget is.

   Knotrel does not support a graph larger than the resident budget.

8. **Q5: an `external/snapshot` graph is evicted only after a fresh snapshot
   is published durably.** If the graph changed since its last published
   snapshot, a snapshot is published first. If that publication fails, the
   graph stays resident and its feeder session stays valid. When the eviction
   succeeds the feeder session ends; after the reload the graph starts a new
   generation in the catching-up state and becomes `ready` only after a new
   barrier from the feeder (ADR 0016 decision 5).

9. **Q6: off by default.** Without `KNOTREL_MEMORY_BUDGET` the server keeps
   the behavior of v1.3.0: nothing is accounted, reserved or evicted, and no
   request is refused for memory. A request for residency `bounded` is still
   validated (it is refused for a combination that is not recoverable) and
   recorded, but the graph is never unloaded while no budget is set; it
   reports residency `bounded` and residency state `resident`. A later start
   with a budget makes it a candidate for eviction.

Variables, error codes and the residency state in the graph resource are in
the [API contract](../http-api.md#memory-budgets-and-residency-planned-for-140),
marked as planned. Default values, watermarks, cooldown and the fixed
per-graph amount are settled on
[#159](https://github.com/knotrel/knotrel/issues/159).

## Alternatives considered

- **A hard RSS cap from allocator statistics.** A custom global allocator, or
  reading RSS, could refuse allocations. Neither is exact (fragmentation,
  memory not returned to the system), a refused allocation in the middle of
  a batch cannot be undone, and a custom allocator is a large dependency.
  Rejected: the cgroup enforces RSS, Knotrel enforces accounted bytes.
- **Estimates from node and edge counts times per-engine constants.** No
  engine change, but the constants would be unmeasured claims and ignore
  spare capacity. Rejected for Q1; the engines report their own allocation.
- **Partial residency** (paging parts of a graph in and out). The engines'
  structures are not designed for it, and a query could touch any part of a
  graph. Rejected.
- **Evicting any graph and rebuilding it later.** A `direct/none` graph has
  nothing to rebuild from, and an `external/none` graph would need a full
  import. Rejected by section 2.5.
- **Evicting the largest graph first.** Frees room fastest, but punishes
  large active tenants and causes thrashing. Rejected in favor of least
  recently used with cooldown.
- **Queueing every request that cannot fit.** Creations and imports carry
  large bodies; holding them while waiting moves the memory pressure into
  request buffers. Rejected for Q3.
- **Checking writes against the budget after they apply.** No growth bound
  needed, but a batch cannot be undone, so an over-budget graph would keep
  its growth. Rejected for Q4.
- **Refusing `bounded` when no budget is set** (ADR 0016's rule against
  mapping combinations). `bounded` is a valid, recoverable combination; only
  the pressure is missing. Rejected for Q6.

## Consequences

- Operators can host more recoverable graphs than fit in memory at once. A
  request to an unloaded graph pays a load: a restore and log replay for a
  durable graph, a restore and feeder catch-up for an external graph. Cold
  load and tail latency are measured in #188.
- An evicted external graph is not ready until its feeder re-registers and
  declares a barrier; its feeder session ends at eviction.
- The engines in `knotrel-core` gain an additive estimate of allocated bytes
  (ADR 0018); the runtime gains budgets, reservations, the residency states
  and eviction; the server wires them later (WP-M2 on #183).
- Accounted bytes underestimate RSS by an amount that depends on the
  allocator and the load. The deployment guide states that the budget is not
  an RSS limit and how to set it against the cgroup limit.
- Admission becomes more complex: a request can now be refused, or wait,
  because of memory. The error codes distinguish a retryable wait from a
  permanent refusal.
- The threat model gains "memory exhaustion through graph growth" with the
  budgets as its control, and "eviction thrashing forced by one tenant" with
  tenant budgets and cooldown.
