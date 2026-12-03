# ADR 0023: growth reservation and reconciliation of accounted bytes

Status: Accepted on 2026-12-03 (knotrel/knotrel#268). It records the
maintainer's decision of 2026-12-03 on Q1 (cut-driven growth, option b) and
on the initial defaults:
[#159 comment](https://github.com/knotrel/knotrel/issues/159#issuecomment-7369660600).
Issue: [#159](https://github.com/knotrel/knotrel/issues/159).
Supersedes decision 5 of
[ADR 0020](0020-memory-budgets-and-whole-graph-residency.md); its other
decisions stand.

Related: [ADR 0019](0019-durable-writes.md) (durable writes),
[ADR 0018](0018-additive-core-api-in-1x.md) (additive core API).

## Context

ADR 0020 decision 5 reserved, before a batch, an upper bound of the batch's
growth, computed from its possible new nodes and edges. It said that a batch
with no operation that can add a node or an edge reserves nothing. That is
not true for every engine. While scoping the engine reports, the following
was found in `knotrel-core`:

- **`hdt`.** A cut searches for a replacement edge. Before it finds one, it
  promotes every tree edge of the smaller side at the cut's level, and every
  non-tree edge that turns out to be internal, to the next level. A promotion
  can add a level and adds entries to that level's forest, tree and non-tree
  sets and local index, and to the edge's per-level arcs. A replacement edge
  is linked into every level up to its own. How many edges one cut promotes
  is bounded only by the edges at that level of the smaller component. The
  bound is amortized, O(log N) promotions per edge over its lifetime, not a
  bound per cut.
- **`cluster-forest`.** A cut below the lowest common ancestor's level runs
  a repair. On each level the repair detaches edges, then re-attaches them,
  some at the level below, which can create level lists and buffers. It also
  merges, splits and wraps clusters, which allocates nodes. How many edges
  one repair fetches is not bounded per cut.
- **Lifecycle.** On `cluster-forest`, deactivating a node and disabling an
  edge are cuts. Removing a node can also rebuild the whole engine once
  enough slots are retired, and old and new engine coexist while it does.
- **Other cuts.** `compact-bfs` cuts never allocate. `ett` cuts add at most
  two free-list entries, which a bound computed before the batch covers.

So a cut on some engines makes accounted bytes grow by an amount that cannot
be bounded before the batch at a useful size.

## Decision

1. **Reservations stay atomic over the three budgets.** A reservation checks
   the graph, tenant and global budgets and takes the bytes from all three in
   one step, or from none. Two reservations competing for the last bytes of
   a budget cannot both succeed. Loads, imports, restores and creations
   reserve their expected peak before they start, before any state changes,
   and give back the difference once the graph's estimate is known. Loads are
   bounded by a process-wide number of concurrent loads, separate from the
   import permit. When a reservation does not fit, the runtime evicts
   inactive `bounded` graphs, least recently used first: for a tenant over
   its own budget, only that tenant's graphs; for the global budget, any
   tenant's. (This part of ADR 0020 decision 5 is unchanged.)

2. **A batch reserves the growth its engine can bound beforehand.** Before
   a batch, the worker holds the graph write lock and asks the engine for an
   upfront bound of the batch's growth. The engine bounds what it can compute
   from the batch and its current container capacities, without applying
   anything: the new nodes and edges, including a reallocation those
   additions trigger, counted at its peak, old and new buffers together. The
   engine also says whether the batch can grow beyond that bound: on `hdt`
   and `cluster-forest`, a cut, a node deactivation, an edge disablement or a
   node removal can. The worker reserves the bound atomically over the three
   budgets (decision 1). A refused reservation refuses the batch before it
   applies anything: data and revision are unchanged, and reads are served.
   A write never waits for an eviction while it holds the graph lock.

3. **After every batch, the graph's accounted bytes are reconciled.** When
   the batch ends, the runtime sets the graph's accounted bytes to the
   engine's report, which includes any growth beyond the bound, such as
   promotions on `hdt` and repairs on `cluster-forest`. This happens whether
   the batch applied all its work, part of it, or failed after applying
   some. It happens under the write lock, before the lock and the
   reservation are released. So the new total is published before any other
   work is admitted against the budgets. The reservation is released after
   the batch: after its commit for a durable graph (ADR 0019 decision 3),
   after the apply otherwise. Reading the engine's report costs no traversal
   of the graph, so it can be done after every batch.

4. **Above budget, growth stops until room is made.** When the reconciled
   total exceeds the graph's, its tenant's or the global budget:
   - Reads, and batches whose engine reports no possible growth (a zero
     bound and no growth beyond it), stay available.
   - Batches that could make the overshoot worse are refused, under ADR 0020
     decision 7: `memory_budget_exceeded` (409) when the graph or tenant
     budget is exceeded, `memory_busy` (503, retryable) when only the global
     budget is. This includes the cuts and lifecycle operations of decision 2
     on `hdt` and `cluster-forest`, even with a zero bound. They are refused,
     not queued, because a write never waits holding the lock.
   - Batches already running on other graphs keep running. They were
     admitted under the earlier total, and their reservations are already
     taken. A batch is not interrupted halfway, so each one ends and is
     reconciled, and that can increase the overshoot. Only batches admitted
     after the new total was published are refused.
   - Eviction starts where possible. Over the global high watermark, the
     background eviction of ADR 0020 decision 6 unloads inactive `bounded`
     graphs, any tenant's. Over a tenant budget, it unloads only that
     tenant's. A graph over its own budget cannot be helped by eviction.
   - **When nothing can be evicted**, the operator sees accounted bytes above
     the budget in the graph and memory metrics, reads still served, and
     every batch that could grow refused with the codes above. The total goes
     back under the budget only when graphs are deleted, unloaded later or
     replaced (for example restored into a new graph). It also returns when
     the operator raises the budget. Knotrel promises no maximum overshoot
     in bytes and no recovery time. Neither has a proven bound.

5. **The fixed amount per graph is an accounting amount.** The runtime's
   part of accounted bytes (ADR 0020 decision 1) includes a fixed amount per
   resident graph. It stands for the registry entry, record, admission lanes
   and synchronization state. It is not measured. The engines' reports count
   only the containers each engine owns, never these runtime structures, so
   nothing is counted twice. The initial value and the other defaults are in
   [the HTTP API guide](../http-api.md#memory-budgets-and-residency-planned-for-140).
   They are initial values, and their effects are reported in
   [#188](https://github.com/knotrel/knotrel/issues/188).

## Alternatives considered

- **Keep ADR 0020 decision 5 as written** and reserve nothing for cuts. The
  accounted total would drift above the budget unseen until the next batch
  that adds an edge, and cuts would never be refused, however far over
  budget a graph is.
- **A worst-case bound for every cut.** For `hdt` and `cluster-forest` the
  only per-cut bound found is in the order of all edges of the component.
  Reserving that much would refuse cuts on any large graph long before its
  real growth reached the budget.
- **Interrupt batches already running when a budget is exceeded.** A batch
  applies atomically with respect to publication. Stopping it halfway would
  publish a partial batch, or need a rollback that the engines do not have.
- **Measure growth with a counting allocator.** It would be exact, but the
  library cannot install a global allocator for its embedders, and ADR 0020
  decision 2 keeps the runtime away from process memory measurements.

## Consequences

- `knotrel-core` gains additive engine methods (ADR 0018): the bytes each
  engine owns, readable without a traversal, and a batch's upfront bound with
  whether it can grow beyond it. A separate PR limited to the core adds them.
  `docs/stability.md` lists them.
- A graph can exceed its budget, by an amount that is not bounded in advance.
  The cgroup limit stays the protection of the process (ADR 0020
  decision 2). The margin under it is calibrated in #188.
- Above budget, a graph on `hdt` or `cluster-forest` cannot be cut until room
  is made, while a `compact-bfs` graph can. An `ett` cut reserves its small
  bound like any other growth, so it is refused too.
- Tests cover a cut that increases accounted bytes, two graphs growing
  concurrently on the same budget, and an overshoot where nothing can be
  evicted.
