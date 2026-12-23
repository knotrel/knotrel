# ADR 0050: a brief wait for a fuller commit group

Status: Proposed on 2026-12-23 for
[#446](https://github.com/knotrel/knotrel/issues/446). The maintainer asked
for a draft of this change on 2026-12-23 and has not approved it.

If accepted, it adds one point to decision 4 of
[ADR 0019](0019-durable-writes.md), under which the worker holding the lock
may also apply the write jobs **already queued** on the graph. That text does
not say that a group may be delayed to gather more of them. Everything else in
ADR 0019 stands: every acknowledgment follows a sync that covers its record,
and each job keeps the order of decision 3.

## Context

Writers that each wait for their answer return shortly after a sync. A group
that starts at once misses them, so four writers split into two halves that
alternate, and each sync carries about two writes. The log completes about 330
syncs/s on the reference Mac, which caps four such writers at about 660
updates/s. Offered 720 updates/s, the server falls behind, and queries wait
for about two syncs.

## Decision (proposed)

1. **One writer at a time has the graph's turn.** It gathers the group, then
   takes the exclusive lock and runs every write queued by then. A writer
   whose result was delivered meanwhile leaves without the turn or the lock.
2. **Before taking the lock, that writer may wait** until as many writes are
   queued as there were writers around the end of the previous group: those it
   answered plus those already queued then. It holds no graph lock meanwhile,
   so reads go on.
3. **The wait ends at the latest a tenth of the previous commit's duration
   after that group's end, and never later than 1 ms after it.** It is not a
   setting.
4. **A lone writer never waits**: it expects one write, its own.

## Why the limit is neither fixed nor configurable

A prototype used a fixed 0.3 ms, about a tenth of a sync on the reference Mac.
Writers that need longer than the limit to return make every group wait in
vain, so the limit is the most a group can lose:

| Duration of a sync | Fixed 0.3 ms: longest loss per group | A tenth of the commit, at most 1 ms |
| ---: | ---: | ---: |
| 0.1 ms | 300 % | 10 % (0.01 ms) |
| 3 ms | 10 % | 10 % (0.3 ms) |
| 10 ms | 3 % | 10 % (1 ms) |
| 100 ms | 0.3 % | 1 % (1 ms) |

On a fast disk a fixed limit could make each group take four times as long. On
a slow one, 0.3 ms may be too short for clients that are farther away. A limit
that follows the commit is right in both cases without anyone measuring their
disk, so a setting would add a way to get it wrong and little else. On a disk
with syncs of 0.1 ms the wait gathers few writers, and matters little.

**Only the 3 ms row was measured.** The others follow from the rule. Nothing
was measured on Linux.

## Measurements

One Mac, main at `c0a9b86` against this change, runs in alternating order.
Short diagnostic runs, not a campaign result.

| Check | main | This change |
| --- | ---: | ---: |
| Updates/s, 720 offered, 4 writers and 60 query connections (6 rounds) | 653 to 658 | 719.5 in every round |
| Requests not sent by the client | 8.4 to 8.9 % | 0 in every round |
| Query p50 / p99 at the server, median | 5.86 / 8.88 ms | 1.34 / 2.92 ms |
| Update p50 from the intended time | 35 to 40 ms | 5.4 to 5.6 ms |
| Commit time of a single writer, `cluster-forest` / `compact-bfs` | 3.05 / 3.07 ms | 3.05 / 3.05 ms |
| Load of 1M nodes and 4M edges, 16 connections (6 rounds) | | +0.1 % / -2.1 % |
| Peak process memory, 1M nodes and 2M edges (80 rounds), 95 % interval | | -2.4 to -1.0 % / -6.9 to -4.5 % |

The lower memory comes with a second change: the buffer of each answer is now
allocated by the thread of its own request. Before, the writer that ran a
group allocated the answers of all of it, and the allocator kept those pages
for each thread that had run one. The two effects were not measured apart.

## Consequences

- When a writer leaves, one group waits in vain, for at most the limit.
- Writers that return later than the limit, for example over a slow network,
  gain nothing and cost each group at most a tenth of a commit.
- Reads wait less, because an answered writer no longer takes the exclusive
  lock only to find its result.
- `knotrel_graph_lock_wait_seconds` of a durable write includes the wait for
  the turn and for the group.
- An early prototype with a fixed limit left 2.8 % of the requests unsent in
  one of three rounds. This did not recur in the six rounds above; its cause
  was not established.

## Alternatives

- **No wait.** Four writers stay at about two writes per sync.
- **A fixed limit or a setting.** See above.
- **Holding the graph lock while waiting.** Simpler, but every read would wait
  too.
- **Plan, sync, then apply**
  ([#458](https://github.com/knotrel/knotrel/pull/458)) removes the wait of the
  reads, not the limit on updates. It is independent of this change.
