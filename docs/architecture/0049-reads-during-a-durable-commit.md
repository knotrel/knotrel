# ADR 0049: serve reads of a durable graph while a commit is syncing

Status: Proposed on 2026-12-23 for
[#446](https://github.com/knotrel/knotrel/issues/446). The maintainer asked
for this draft on 2026-12-23 and has approved no decision in it. Nothing here
is implemented or prototyped.

If accepted, it supersedes one point of
[ADR 0019](0019-durable-writes.md): the second paragraph of decision 3, by
which the worker applies, appends and syncs while holding the graph write
lock. The observable order of decision 3 (synced, then visible, then
answered) and every other decision of ADR 0019 stand.

Related: [ADR 0020](0020-memory-budgets-and-whole-graph-residency.md) and
[ADR 0023](0023-growth-reservation-and-reconciliation.md) (memory),
[ADR 0038](0038-per-graph-replication-protocol.md) and
[ADR 0039](0039-replication-acknowledgement-levels.md) (replication, which
rely on the write lock; see Consequences),
[#445](https://github.com/knotrel/knotrel/issues/445) (query latency under
durable updates).

## Context

### The problem

A durable graph has one reader/writer lock. The worker that commits a group
of writes takes it exclusively, applies the batches, appends their records,
syncs the log, and only then releases it (`run_group` in
`crates/knotrel-runtime/src/commit.rs`). A sync takes about 3 ms on the
reference Mac. Every query that arrives meanwhile waits, although it needs a
few microseconds of work.

A short diagnostic of #446 on 2026-12-23 compared main at `2a1c4fa` with the
same commit plus the group commit fix
([#457](https://github.com/knotrel/knotrel/pull/457)). Workload: `cluster-forest`,
100,000 nodes and 200,000 edges, 95 % queries and 5 % single updates offered
at 14,222 requests/s, 60 query connections and 4 writers.

| Median of 3 rounds | Before the fix | With the fix (main today) |
| --- | ---: | ---: |
| Updates/s | 360 | 655 |
| Successful answers/s | 7,083 | 12,980 |
| Requests not sent (client budget of 256 full) | 50.2 % | 8.9 % |
| Query p50 / p99, from the intended time | 33.0 / 44.9 ms | 15.8 / 21.7 ms |
| Query p50 at the server | 9.0 ms | 5.9 ms |
| Server CPU | 0.39 cores | 0.68 cores |

One extra run per version, with counters added, gave 1.08 and 1.97 writes per
sync, about 330 syncs/s in both, and the exclusive lock held for 97 % and
95 % of the time.

**Limits of these figures.** One Mac, one graph, one rate, stages of 20 s and
3 rounds. The host was in desktop use (1-minute load 2.9 to 6.1). They are a
diagnosis, not a campaign result. The same engine without durability answers
this mix with about 35 µs per query at the server (#446, K-CF-M, 16,000
requests/s; that window is descriptive).

### What must hold

- **No query sees a write before the sync that covers it.** A query sees the
  graph after some whole number of committed batches, never part of one.
- **A client sees its own acknowledged write.** Once a write is answered,
  every later request, on any connection, sees it or something newer. A write
  that is not answered yet may or may not be visible, but if it is, it is
  durable.
- **A failed sync fails the graph.** The outcome of the group is unknown,
  because its records may or may not be on disk. The waiting writes get
  `durability_failed`, the graph serves nothing, and it comes back only
  through recovery (ADR 0019 decision 5).

### What the code allows

ADR 0019 rejected "log before apply" because it "needs a dry run in every
engine, and batch preconditions depend on earlier operations in the same
batch". The code today says something different:

- **Outcomes do not depend on the engine.** `ConnectivityGraph` answers a
  mutation from node membership, edge membership, the two counts and the
  limits. The only engine-specific refusal is the capacity of
  `cluster-forest` (2²⁸ elements), which is also a count. One planner outside
  the engines is enough.
- **Half of that planner exists.** `growth_bound` and its `BatchShape` already
  walk a batch in order against `contains_node` and `contains_edge`, with sets
  of the nodes and edges that the batch adds or removes. They do so through a
  shared reference. They run only when a memory budget is set.
- **Recovery already relies on equal outcomes.** `replay` applies each record
  and refuses the graph if any outcome differs from the logged one.
- **One case does need the engine.** A record stores the outcomes of the whole
  request, and `/v1/batch` may mix `connected` queries with mutations. The
  answer of such a query depends on the batches before it.
- **The engines have no undo and no copy.** None of the four implements
  `Clone`, and all update in place. A checkpoint copies the graph's nodes and
  edges, not its engine.

## Decision (proposed)

1. **A group is planned, logged and synced before the engine changes.** Per
   graph, a new *commit token* admits one group at a time. Its holder:
   1. under the **shared** lock, looks up the idempotency keys, reserves the
      growth and plans every queued batch in order. The plan gives each
      batch's outcomes and commit position, using a small overlay of the nodes,
      edges and idempotency keys added or removed so far in the group;
   2. appends the records and syncs the log with **no graph lock held**;
   3. takes the **exclusive** lock, applies the batches, checks that every
      outcome equals the planned one, advances the position and the
      idempotency window, and releases the lock;
   4. delivers the answers.
2. **During the sync, queries read the last durable version.** It is the
   engine itself, still unchanged. No second version exists.
3. **Every path that changes a durable graph's state takes the token first**,
   then the graph lock: write groups, a replace from a backup, and any later
   path. The plan stays valid because only the token holder can change the
   graph.
4. **A batch the planner cannot answer commits as today**, in a group of its
   own, holding the exclusive lock through its sync. That is a batch with
   both a mutation and a query and, in a first version, a batch with a
   lifecycle command (`set_node_active`, `set_edge_enabled`,
   `remove_node`).
5. **A difference between plan and apply fails the graph**, like a failed
   sync. See the risk in Consequences.

## Options compared

Sizes come from the published heap measurement of the same graph shape
(100,000 nodes, 199,994 edges, no lifecycle; v1.2.0 H1 profiling report in
knotrel-benchmarks): **39.3 MB for `cluster-forest`** and **9.8 MB for
`compact-bfs`**. The structures agree at larger sizes: for 1M nodes and 2M
edges they give about 385 to 470 MB and 93 to 109 MB. **Every other number in
this section is an estimate unless it is marked as measured.**

| Option | Extra memory, share of the graph | Extra CPU | Query p50 at the server | Update ceiling, 4 writers |
| --- | --- | --- | --- | --- |
| A. Nothing after #457 | 0 | 0 | 5.9 ms (measured) | about 660/s (655 measured) |
| **B. Plan, sync, then apply** (proposed) | below 0.1 % for single updates | 3 or more hash lookups per operation | about 0.04 ms | about 660/s |
| C. Two copies of the engine | about +100 % | every update applied twice | about 0.04 ms | about 660/s |
| D. Copy-on-write pages | 1 to 5 %, plus new containers | page copies on each update, one more indirection on each read | about 0.04 to 0.05 ms | about 660/s |
| E. In-place apply with an undo view | below 0.1 % | one check per visited node on each read | about 0.04 to 0.05 ms | about 660/s |
| F. Apply, release, withhold the answers | about 0 | about 0 | about 1.5 ms | about 660/s |

The 0.04 ms is the 35 µs measured without durability, plus the short waits for
an apply. An update costs at most about 15 µs on `cluster-forest` (its
measured feeder catch-up of 69,000 to 75,000 events/s, which includes other
work). At 655 updates/s the exclusive lock would be held for about 1 % of the
time instead of 95 %.

**A. Do nothing more.** No risk and no cost. Queries keep waiting for about
two syncs. This is enough for read-mostly graphs: below the update ceiling the
wait shrinks with the share of time spent syncing.

**B. Plan, sync, then apply.**
- *Memory:* the overlay holds the nodes and edges of one group, tens of bytes
  per operation. The largest group with default settings (32 pending jobs of
  1,024 operations each) would take about 1 to 3 MB for the length of a sync,
  and one of 256 pending jobs about 10 to 25 MB. The queued requests and their
  encoded records, already in memory today, are of the same order. A bound on
  the operations per group keeps this small, and the memory budget must count
  it.
- *CPU:* two node lookups and one edge lookup per operation, about 0.05 to
  0.2 µs. For 5 million operations that is 0.25 to 1 s on a load that takes
  7.4 s with 16 connections (measured). On `compact-bfs` the edge lookup is a
  binary search in the adjacency list. With a memory budget set, much of this
  work is already done by `growth_bound`.
- *Engines:* the same planner for all four.
- *Complexity:* moderate, and concentrated in the commit path. `DurableLog`
  must separate the appended position from the applied one.
- *Crash:* a crash before the sync loses only unanswered writes. A crash
  between the sync and the apply leaves a durable write that nobody saw, which
  recovery applies. ADR 0019 already allows this between sync and answer.

**C. Two copies.** Readers use one copy while the writer changes the other,
then they switch.
- *Memory:* +39.3 MB on 39.3 MB (`cluster-forest`), +9.8 MB on 9.8 MB
  (`compact-bfs`). A memory budget would hold about half as many graphs, and
  low memory use is one of Knotrel's advantages.
- *Restart and residency:* a load builds the engine twice. The build is about
  three quarters of a 4 s restart at 1M nodes and 4M edges (measured).
- *Complexity:* moderate and independent of the engine, but the writer must
  wait for the readers of the old copy.

**D. Copy-on-write pages.** The engine's arrays are split into shared pages, and a
version is a list of pages. The memory cost is low, but `cluster-forest` keeps
its state in vectors and two hash maps, and the maps would need
  another structure to be split this way. All containers of all engines would be rewritten, and every read would pay the
indirection. A walk to the root touches scattered nodes, so one update copies
tens of 4 KiB pages.

**E. Undo view.** The group is applied in place and the old values are kept
until the sync ends. Readers check them at each step.
- On `compact-bfs` this is simple: the view is a short list of edges.
- On `cluster-forest`, `ett` and `hdt` one deletion can rewrite many nodes, so
  each engine needs its own versioned read path. That is the most delicate
  code in the project, changed three times.
- It is the only option that would also give the engines a rollback.

**F. Withhold the answers.** The group is applied, the lock is released, and a
query reads the new state but is answered only when the sync that covers it
ends. If the sync fails, the answer is never sent.
- It keeps the guarantee, needs no planner, handles every batch, and keeps
  today's order of apply and append.
- Queries still wait for the rest of the sync: about 1.5 ms at the median and
  3 ms at worst, instead of 5.9 ms.
- It is the fallback if B fails its test.

**Visibility before durability** stays rejected (ADR 0019). A relaxed sync
policy is not considered here.

## What this does not solve

- **The update ceiling.** The log completes about 330 syncs/s. Four writers
  that each wait for their answer split into two halves that alternate, so a
  sync carries about 2 writes: about 660 updates/s. None of the options
  changes that.
- **Most of the remaining unsent requests.** The test offers about 715
  updates/s, above that ceiling. The four writer lanes are therefore always
  busy, and updates pile up in the client until its budget of 256 is full.
  With B, queries would answer in well under a millisecond, but an estimated
  7 to 8 % of the requests would still not be sent (8.9 % today). The median
  update, counted from its intended time, would get slower: about 380 ms
  instead of 40 ms, because the whole budget would then hold updates.
- **What would.** Letting a group wait a fraction of a millisecond for the
  writers just answered could bring about 4 writes per sync and an estimated
  1,200 updates/s. It keeps every guarantee, but it can slow a lone writer. It
  is independent of this ADR and needs its own decision.
- **Long queries.** On `compact-bfs` a query can run for milliseconds. An
  apply waits for the queries already running, and new queries wait behind it.
  That stays as today.
- **Batches of decision 4**, which still block queries during their sync.
- **The duration of a sync**, the restart time and the initial load (#455).

## Consequences

- **A new failure to accept.** Today an engine panic during a batch happens
  before its record is written, so recovery brings back the graph without that
  batch. With B the record is already durable. If the engine panics on it
  every time, or the plan is wrong, recovery fails at the same record and the
  graph stays down until it is restored from a backup or fixed by a new
  version. The answer is a test that compares planner and engines on long
  random sequences, but the risk cannot be removed.
- **Checkpoints and backups.** A checkpoint takes the applied position, the
  window and the engine under the shared lock. All three are durable, so it is
  valid during a sync. The log store holds its own mutex during a sync, so
  listing or removing segments may wait for one.
- **Residency.** A graph with a write in progress is pinned and is not
  unloaded, as today. The growth is reserved before the append, so a refusal
  for memory still leaves no record.
- **Cluster mode.** The ownership fence is checked before the append and the
  lease is confirmed after the sync, as today.
- **Replication (ADRs 0038 and 0039, accepted, not implemented).** ADR 0039
  decision 2 keeps the write lock until the replicas confirm, and ADR 0038
  relies on that lock when it adds a replica (decision 6, INV-5). With B both
  would refer to the commit token, which needs a separate ADR. The gain would
  be larger there: queries would not wait for the network, and the blocked
  commit of ADR 0039 decision 4 would no longer hold an applied state that
  cannot be rolled back.
- **API.** No route, field or setting changes. `docs/http-api.md` describes
  the sync under the write lock and must be updated with the implementation.

## Recommendation

**Choose B, and decide on the product change only after a prototype.** It is
the only option that removes the wait, adds almost no memory and leaves the
engines alone.

**Smallest prototype.** On a research branch: decision 1 for batches of
`link`, `cut` and `add_node`, without lifecycle, cluster mode or metrics, on
`cluster-forest` and `compact-bfs`. Everything else takes today's path. The
short wait for a fuller group is a separate switch, so that each effect is
measured alone and together.

**Measurements needed (none has been run).** Same workload as in Context,
alternating with main, at least 3 rounds, plus the 1M-node, 4M-edge load with
16 connections.

| Check | Go | No-go |
| --- | --- | --- |
| Query p50 at the server | at most 0.2 ms | above 1 ms |
| Query p99 at the server | at most 1 ms | above 3 ms (one sync) |
| Updates/s, wait switch off | at least 95 % of main | below 90 % |
| Commit time of a single writer, median | at most +5 % | above +10 % |
| Load of 1M nodes and 4M edges | at most +10 % | above +20 % |
| Peak process memory, both engines, 1M nodes and 2M edges | at most +1 % | above +3 % |
| Planner against engine, 10 million random operations per engine | no difference | any difference that a planner fix does not remove |
| Kill and failed-sync tests | no acknowledged write lost, no unsynced write seen | any violation |

A result between the two columns goes back to the maintainer. If B fails on
correctness or on load time, F is the next candidate. The commit time of a
single writer varied between 3.1 and 3.9 ms across the runs above, so that
check needs more rounds than the others.

**Release.** The prototype can fit in the 1.8.0 period. The product change
does not fit 1.8.0 realistically: that milestone is about operations and
cluster security, and this change rewrites the commit path that carries the
durability guarantee, with new crash tests on every engine. 1.9.0 is the
better target, before the replication work builds on the current lock.

## Decision requested

1. Whether to build the prototype of B, with the thresholds above.
2. If so, whether it includes the wait for a fuller group, which is the part
   that acts on the unsent requests.
