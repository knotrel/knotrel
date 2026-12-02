# ADR 0020: memory budgets and whole-graph residency

Status: Proposed (knotrel/knotrel#159). Scope decisions Q1–Q6 are open for
the maintainer in the pull request.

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
   *accounted bytes*: the sum of the estimates of resident graphs plus the
   *reservations* of work in progress (loads, imports, restores, replays and
   rebuilds), each reserved for its expected peak before it starts. The
   default graph and every other graph count against the global budget; the
   default graph is exempt from tenant budgets, as from tenant quotas.
   **Q1:** each engine reports an estimate of the bytes it has allocated; the
   runtime reads it through the graph state and never measures RSS.

2. **Accounted bytes are not RSS.** Knotrel does not promise a process RSS
   cap. The hard limit is the container or cgroup limit; the global budget is
   set below it, leaving room for allocator overhead, request memory and
   anything the estimates miss. Exceeding the cgroup limit ends the process as
   any OOM kill does: durable graphs recover from disk, catalogued external
   graphs come back through their source, and `direct/none` graphs are lost.
   The deployment guide documents this, and the margin is calibrated in
   [#188](https://github.com/knotrel/knotrel/issues/188), not promised here.

3. **Only whole, inactive, recoverable graphs are evicted.** **Q2:** a graph
   is evictable only if its residency, fixed at creation (ADR 0016
   decision 1), is `bounded`, and `bounded` is accepted only for combinations
   that are recoverable by section 2.5. A `resident` graph counts against the
   budgets and is never unloaded. A graph is inactive when nothing pins it:
   no handle, no admitted or queued job, no feeder session for an external
   graph, no load, checkpoint or backup in progress. Before it is unloaded:
   - a `knotrel/wal` graph needs nothing more, because every visible change
     is already durable (ADR 0019 decision 3); a checkpoint is taken first
     if the log since the last one exceeds the automatic checkpoint size;
   - **Q5:** an `external/snapshot` graph publishes a snapshot first if it
     changed since the last one, and is not unloaded if that fails.

   An unloaded graph keeps its registry entry and record; only its state
   leaves memory. A graph is never partly unloaded.

4. **Residency states.** A `bounded` graph is `resident`, `unloading`,
   `unloaded` or `loading`. A job for an unloaded graph starts a load, and
   concurrent jobs for the same graph share that load. A loaded
   `knotrel/wal` graph serves at its last commit position; a loaded
   `external/snapshot` graph starts a new generation in the catching-up state
   and is ready only after the feeder's barrier (ADR 0016 decision 5). A load
   that fails leaves the graph unloaded and visible as failed to load, without
   affecting other graphs; deletion during a load cancels it and releases its
   reservation.

5. **Admission against the budgets.** Loads, imports, restores and creations
   take a reservation of their expected peak from the graph, tenant and
   global budgets before they start, and give back the difference once the
   graph's estimate is known. Loads are bounded by a process-wide number of
   concurrent loads, separate from the import permit. When a reservation does
   not fit, the runtime evicts inactive `bounded` graphs, least recently used
   first: for a tenant over its own budget, only that tenant's graphs; for the
   global budget, any tenant's. **Q4:** a write to a resident graph is
   admitted only while the graph and its tenant have room for the growth of
   one batch; otherwise it is refused with an explicit error, and reads keep
   being served.

6. **Hysteresis and cooldown.** Eviction starts when accounted bytes exceed a
   high watermark of the global budget and continues down to a lower one, so
   one load does not trigger one eviction at a time. A graph that has just
   been loaded is not evicted again for a cooldown period, unless nothing
   else can be evicted for a reservation that would otherwise be refused.

7. **A graph that cannot fit is rejected or waits.** **Q3:** a load waits in
   a bounded first-come, first-served queue, within the request timeout,
   while evictions or finishing work free room, and is then refused with a
   retryable error. A creation, import or restore that cannot reserve its
   peak is refused at once. A graph whose estimate exceeds its graph budget,
   its tenant budget, or the global budget minus what cannot be evicted is
   refused permanently: Knotrel does not support a graph larger than the
   resident budget.

**Q6:** residency is off by default. Without a global budget, nothing is
accounted or evicted and 1.3 behavior is unchanged. Variables, error codes
and the residency state in the graph resource are in the
[API contract](../http-api.md#memory-budgets-and-residency-planned-for-140),
marked as planned. Default values, watermarks, cooldown and the estimate of
each engine are settled on [#159](https://github.com/knotrel/knotrel/issues/159).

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
