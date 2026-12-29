# ADR 0049: serve reads of a durable graph while a commit is syncing

Status: Accepted on 2026-12-29, for 1.9.0. Proposed on 2026-12-23 for
[#446](https://github.com/knotrel/knotrel/issues/446) in
[#458](https://github.com/knotrel/knotrel/pull/458). The maintainer accepted
decisions 1 to 5 on 2026-12-29, with the new failure described in
[Consequences](#consequences). A prototype was built and measured on a
research branch before that; see [Prototype results](#prototype-results).
Implemented for 1.9.0 on 2026-12-29: the group commit is in
`crates/knotrel-runtime/src/commit.rs`, the planner in
`crates/knotrel-core/src/plan.rs` and its use in
`crates/knotrel-server/src/plan.rs`. The implementation met every threshold
below but one: the median commit time of a single writer on `cluster-forest`
rose by about 8 % (3.06 to 3.30 ms on macOS), between go and no-go, while the
commits completed in the same time differed by 0.4 %. The maintainer accepted
this on 2026-12-29; the measurements are in
[#500](https://github.com/knotrel/knotrel/pull/500). The text below describes
the state before the implementation.

It supersedes one point of [ADR 0019](0019-durable-writes.md): the second
paragraph of decision 3, by which the worker applies, appends and syncs while
holding the graph write lock. The observable order of decision 3 (synced,
then visible, then answered) and every other decision of ADR 0019 stand.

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

## Decision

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
this section is an estimate unless it is marked as measured.** Option B was
prototyped, so its figures are measured; those of C to F are not.

| Option | Extra memory, share of the graph | Extra CPU | Query p50 at the server | Update ceiling, 4 writers |
| --- | --- | --- | --- | --- |
| A. Nothing after #457 | 0 | 0 | 5.9 ms (measured) | about 660/s (655 measured) |
| **B. Plan, sync, then apply** (chosen) | plan at most 1.1 MiB in the load, but peak process memory +13 to +19 % before a fix, below main after it (measured) | about 0.09 µs per operation (measured) | 0.03 ms (measured) | about 660/s (measured) |
| C. Two copies of the engine | about +100 % | every update applied twice | about 0.04 ms | about 660/s |
| D. Copy-on-write pages | 1 to 5 %, plus new containers | page copies on each update, one more indirection on each read | about 0.04 to 0.05 ms | about 660/s |
| E. In-place apply with an undo view | below 0.1 % | one check per visited node on each read | about 0.04 to 0.05 ms | about 660/s |
| F. Apply, release, withhold the answers | about 0 | about 0 | about 1.5 ms | about 660/s |

The 0.04 ms is the 35 µs measured without durability, plus the short waits for
an apply. An update costs at most about 15 µs on `cluster-forest` (its
measured feeder catch-up of 69,000 to 75,000 events/s, which includes other
work). At about 680 updates/s the prototype held the exclusive lock for
0.4 % of the time, against 96 % with both switches off (one run each).

**A. Do nothing more.** No risk and no cost. Queries keep waiting for about
two syncs. This is enough for read-mostly graphs: below the update ceiling the
wait shrinks with the share of time spent syncing.

**B. Plan, sync, then apply.**
- *Memory:* the overlay holds the nodes and edges of one group, tens of bytes
  per operation. The largest group with default settings (32 pending jobs of
  1,024 operations each) would take about 1 to 3 MB for the length of a sync,
  and one of 256 pending jobs about 10 to 25 MB. The load with 16 connections
  measured at most 1.1 MiB for the plan and its records. The peak memory of the
  process nevertheless grew by 30 to 59 MiB with that load, which this estimate
  missed; a later fix removed it. See Prototype results. The queued requests
  and their
  encoded records, already in memory today, are of the same order. A bound on
  the operations per group keeps this small, and the memory budget must count
  it.
- *CPU:* two node lookups and one edge lookup per operation, estimated at 0.05 to
  0.2 µs. Measured on the load of 5 million operations: +0.45 s on 7.38 s with
  `cluster-forest` and +0.43 s on 3.38 s with `compact-bfs`, about 0.09 µs per
  operation. On `compact-bfs` the edge lookup is a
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

**D. Copy-on-write pages.** The engine's arrays are split into shared pages,
and a version is a list of pages. The memory cost is low, but `cluster-forest`
keeps its state in vectors and two hash maps, and the maps would need another
structure to be split this way. All containers of all engines would be
rewritten, and every read would pay the indirection. A walk to the root
touches scattered nodes, so one update copies tens of 4 KiB pages.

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

- **The update ceiling.** The log completes about 330 syncs/s, and with four
  writers that each wait for their answer a sync carries about 2 writes: about
  660 updates/s. None of the options changes that. The prototype of B measured
  646 to 675 updates/s with four writers sending as fast as they can, against
  624 to 658 with both switches off.
- **Most of the remaining unsent requests.** The test offers about 720
  updates/s, above that ceiling. The four writer lanes are therefore always
  busy, and updates pile up in the client until its budget of 256 is full.
  With B alone 5.3 % of the requests were still not sent (8.4 % with both
  switches off; the estimate was 7 to 8 %). The median update, counted from its
  intended time, got slower as expected: 316 ms instead of 37 ms (the estimate
  was 380 ms), because the whole budget then holds updates.
- **What does.** Letting a group wait up to 0.3 ms for the writers just
  answered. It keeps every guarantee and is independent of this ADR. It was
  measured as a separate switch and needs its own decision. The first estimate
  of 4 writes per sync and 1,200 updates/s was too high; see Prototype results.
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

## Prototype results

Measured on 2026-12-23 on the reference Mac, with two independent switches:
B, and the wait for a fuller group. These are short diagnostic runs, not a
campaign result. "Off" is the prototype with both switches off; one run of
main at `c0a9b86` agreed with it. The 1-minute load average before each run
was 3.1 to 5.0 for the query workload and 1.5 to 2.4 for the loads.

**The wait.** The first writer of a group waits until as many writes are queued
as there were writers around the end of the previous group, at most 0.3 ms
after that end. 0.3 ms is about a tenth of a sync, so a wait in vain costs
little. A lone writer expects only its own write and never waits.

| Median of 3 rounds | Off | B | Wait | Both |
| --- | ---: | ---: | ---: | ---: |
| Query p50 / p99 at the server, ms | 5.86 / 8.86 | 0.029 / 0.071 | 1.32 / 3.39 | 0.029 / 0.063 |
| Query p50 / p99 from the intended time, ms | 15.9 / 20.6 | 0.034 / 0.137 | 1.33 / 3.50 | 0.034 / 0.118 |
| Updates/s (about 720 offered) | 657 | 682 | 720 | 720 |
| Requests not sent | 8.4 % | 5.3 % | 0.0 % | 0.0 % |
| Update p50 from the intended time, ms | 37 | 316 | 5.4 | 5.3 |
| Server CPU, cores | 0.69 | 0.37 | 0.44 | 0.38 |

One of the three rounds with the wait alone left 2.8 % of the requests unsent.

**Against the thresholds.** Changes are between medians, relative to off.

| Check | B | Both | Result for B |
| --- | ---: | ---: | --- |
| Query p50 at the server | 0.029 ms | 0.029 ms | go |
| Query p99 at the server | 0.071 ms | 0.063 ms | go |
| Updates/s, wait switch off | +3.8 % | not applicable | go |
| Commit time of a single writer, median | 0.0 % | 0.0 % | go |
| Load, `cluster-forest` | +6.1 % | +6.0 % | go |
| Load, `compact-bfs` | +12.6 % | +10.1 % | in between |
| Peak memory, `cluster-forest` | +12.7 % | +10.5 % | **no-go** |
| Peak memory, `compact-bfs` | +19.0 % | +44.5 % | **no-go** |
| Planner against engine, 10 million operations per engine | no difference | no difference | go |
| Kill and failed-sync tests | no violation | no violation | go |

- **Memory.** The wait alone also used more: +5.0 % and +7.5 %. The peak varied
  by up to 8 % between equal runs with both switches off, but every run of B
  was above every run without it. The plan itself held at most 1.1 MiB. With
  one connection instead of 16 (2 rounds) the difference was -1.5 % and
  +5.3 %, which suggests that it comes with many large batches at once.
- **Cause of the memory, found later the same day.** The live bytes at the peak
  were the same in every variant, about 101 MiB on `compact-bfs` and 371 MiB on
  `cluster-forest`. The extra was free space kept by the allocator. The thread
  that ran a group allocated the answers of all its batches (32 to 64 KiB each)
  and the overlay tables (up to 1 MiB), and up to 16 threads each kept such
  pages. With one connection a single thread does all the work, so the
  difference disappears; with both switches the groups and the tables are
  larger. The extra follows the group size and the number of threads, not the
  graph. Part of it stayed after 20 s without requests, and the memory budget
  does not count it.
- **After a fix on the research branch** (each request brings the buffer of its
  answer, and a graph reuses one set of tables), 10 rounds against main gave a
  mean of -3.9 % and -8.9 % for B, and -2.0 % and -11.7 % for both switches, on
  `cluster-forest` and `compact-bfs`. The upper ends of the 95 % intervals were
  below zero, so the memory check would now be a go.
- **The load measured again with that fix, on 2026-12-29.** Research branch at
  `28a16e6`, 1M nodes and 4M edges, seed 455, 16 connections, 6 rounds with
  the order of the variants rotated, 1-minute load average 2.1 to 3.6. Median
  load time, and change from both switches off:

  | Engine | Off | B | Both |
  | --- | ---: | ---: | ---: |
  | `cluster-forest` | 7.38 s | 7.79 s, +5.5 % | 7.79 s, +5.5 % |
  | `compact-bfs` | 3.75 s | 4.01 s, +7.0 % | 3.94 s, +5.2 % |

  Both engines are now a go. An earlier single round, run right after a build
  at a load average of 3.8 to 6.1, is left out because its order was not
  balanced; with it B is at +5.5 % and +6.9 %. Single rounds of B on
  `compact-bfs` ranged from +3.8 % to +10.3 %. The peak memory in these loads
  was 4.4 % and 0.3 % below off.
- **The wait and the update ceiling.** Four writers sending as fast as they
  can went from about 690 to 1,090 updates/s with a Rust client, and from about
  660 to 770 with a Python one, probably because its writers often return
  after the 0.3 ms. Under the
  workload above a group carried 2.2 writes, because all the updates offered
  were already served.
- **A lone writer** measured 3.00 ms with every switch setting.
- **A defect found on the way.** With the wait alone, the first version took
  the queue before it had the graph lock, so writes that queued meanwhile went
  to a second group. An existing test caught it. The figures are from the
  corrected version.

## Recommendation

**Adopt B, for 1.9.0.** The prototype removes the wait of the queries and
passed every correctness check. It first failed the memory threshold on both
engines and was between the two columns for the load on `compact-bfs`; after a
small fix both checks are a go. The other checks were not repeated after the
fix. The product version must pass all of them again, on a base that includes
the short wait of ADR 0050 and the lifecycle, cluster and metrics paths that
the prototype leaves out. F would avoid the planner, but it leaves queries
waiting for about half a sync.

**Consider the wait for a fuller group on its own, first.** It is a much
smaller change that leaves the order of apply, sync and visibility as it is,
and in this workload it removed the unsent requests by itself. It is proposed in
[#459](https://github.com/knotrel/knotrel/pull/459).

**The prototype.** On a research branch: decision 1 for batches of
`link`, `cut` and `add_node`, without lifecycle, cluster mode or metrics, on
`cluster-forest` and `compact-bfs`. Everything else takes today's path. The
short wait for a fuller group is a separate switch, so that each effect is
measured alone and together.

**Checks and thresholds, set before the prototype and unchanged.** Same
workload as in Context, alternating with main, at least 3 rounds, plus the
1M-node, 4M-edge load with 16 connections.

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
