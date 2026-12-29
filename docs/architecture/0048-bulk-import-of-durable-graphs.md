# ADR 0048: bulk import of an empty durable graph

Status: Accepted on 2026-12-24 for
[#455](https://github.com/knotrel/knotrel/issues/455)
([#456](https://github.com/knotrel/knotrel/pull/456)), planned for 1.8.0. On
that date the maintainer decided that a dedicated bulk import ships in 1.8.0,
along the design of this ADR. Decisions 1 to 6 were not reviewed one by one
with the maintainer: they are implemented as written, and a change to any of
them goes back to the maintainer.

Related: [ADR 0019](0019-durable-writes.md) (durable writes), whose decisions
this ADR does not change; [ADR 0021](0021-backup-restore-and-format-upgrade.md)
(replace from a backup, whose publication step this ADR reuses);
[#447](https://github.com/knotrel/knotrel/issues/447) (limits of the feeder's
single-request import).

## Context

A durable graph is loaded today through `/v1/batch`. Every batch is one log
record, applied and synced under the graph lock before its answer (ADR 0019
decisions 3 and 4). That is the right contract for ordinary writes, but an
initial load pays it thousands of times for states nobody needs: a loader that
fails halfway starts again. The other durable systems have a bulk path for
this case.

Loading over several connections shares each sync among the batches that wait
for it (group commit, ADR 0019 decision 4). That needs no new contract and is
not part of this ADR. It still writes the whole graph to the log, leaves
partial graphs after a failed load, and needs a loader that sends in parallel.

## Decision

1. **One request loads a whole graph into an empty durable graph.**
   - The graph must be at commit position zero, so it has never been changed.
     Any other graph is refused with a conflict, and nothing is changed.
   - It applies to created durable graphs and to the durable default graph.
   - It is not a feeder import. The graph keeps its own log as the source of
     truth, and the feeder routes stay refused (ADR 0019 decision 1).
2. **The graph is published as one checkpoint, and acknowledged once.**
   - The engine is built outside the graph lock. The checkpoint and an empty
     log are written and synced in a staging directory.
   - Under the exclusive lock, the server checks again that the graph is at
     position zero, then swaps the staged directory in, as a replace from a
     backup does (ADR 0021 decision 6).
   - The success answer follows the directory sync of the swap. The rule of
     ADR 0019 holds: every acknowledgment follows a sync that covers it, and
     no reader sees the graph before it is durable.
3. **After a crash the graph is empty or complete, never partial.**
   - The swap's second rename is the publication point. Before it, startup
     finds or puts back the empty graph and removes the staging directory.
     After it, startup finds the whole graph.
   - A client that got no answer reads the graph's position: zero means the
     import did not happen and can be sent again.
4. **The import ends at a position above zero, and the log starts there.**
   - The position is the number of nodes plus the number of edges, which is
     what the same graph loaded by operations reaches.
   - The import never publishes content at position zero. Recovery treats a
     log that starts at zero as complete without a checkpoint, so an unusable
     checkpoint would bring back an empty graph with no error. With a log that
     starts later, recovery refuses to serve the graph and says why.
5. **The body is streamed.**
   - It is parsed as it arrives, one node or edge per line, and never held
     whole. Memory is bounded by the graph limits and by a reservation in the
     memory budget (ADR 0020), not by a body size limit.
   - The request time limit does not cover the import. A separate limit
     bounds how long the body may make no progress.
   - One import runs at a time, under the server-wide import permit that the
     feeder import already uses.
6. **An import carries no idempotency key.** The precondition of decision 1
   makes a repeated import a conflict, not a second load.

The route, the line format, the error codes and the variables go to the API
contract when this is implemented.

## Alternatives considered

- **Only parallel batches with group commit.** No new API, and most of the
  gain. It stays the recommended path for a load that must be incremental.
  It does not give an all-or-nothing load, and its speed depends on the
  loader. Not rejected: it comes first, and this ADR adds to it.
- **A load session**: batches are logged without a sync, and a final commit
  syncs once. Its answers before the commit would not mean durable, a second
  meaning of success for the same operation. It needs session state, an expiry
  and a rule for readers, and after a crash recovery must find and discard an
  uncommitted prefix of the log. Rejected.
- **Larger batches.** The smallest change, but one batch holds the graph lock
  while it is applied, and its record, request and answer grow with it. The
  graph is still partial after a failed load. Rejected as the bulk path.
- **A checkpoint at position zero, without a swap.** One rename would publish
  it. Rejected for the silent data loss described in decision 4, and because
  two different contents would share one position.
- **The whole graph as one log record.** It would be written twice, to the log
  and later to a checkpoint, and replayed operation by operation at every
  restart until then. Rejected.
- **Restoring a backup set built by an external tool.** It needs no new route,
  but makes the backup format a public writing interface, and needs access to
  the server's backup directory. Rejected.
- **Importing into a graph that already has content.** A merge needs the
  lock for its whole duration or a second copy of the graph. Out of scope.

## Consequences

- Initial load no longer depends on the cost of a sync, on any platform. What
  remains is building the engine, which a restart also pays.
- During an import the server holds the parsed lists, the image and the new
  engine. The peak is above that of a load by batches.
- A graph loaded this way has one checkpoint until the next one is taken.
  If that file is damaged, the graph is refused at startup, as after a restore
  from a backup.
- In cluster mode the import runs on the graph's owner, is fenced like any
  write (ADR 0026) and is refused while the graph is moving (ADR 0028).
- The swap needs every file of the graph closed, so a checkpoint in progress
  refuses it. An empty graph normally has none.
- Crash tests must cover every step: during the upload, while staging, between
  the two renames of the swap, and after them. Killing the process does not
  simulate a power loss, which stays the documented assumption of ADR 0019.
