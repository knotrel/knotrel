# ADR 0019: durable authority, write-ahead log and catalog

Status: Proposed (draft for v1.4.0). Scope questions Q1–Q8 below await the
maintainer's decision; the recommended answer is written into the decisions
and marked as such. Issues:
[#158](https://github.com/knotrel/knotrel/issues/158) (durable mode and WAL),
[#155](https://github.com/knotrel/knotrel/issues/155) and
[#157](https://github.com/knotrel/knotrel/issues/157) (persistence of graph
records and of created graphs), with the contract points that
[#159](https://github.com/knotrel/knotrel/issues/159) (residency) and
[#160](https://github.com/knotrel/knotrel/issues/160) (backup and format
upgrade) build on.

Related: [ADR 0009](0009-graph-limits.md) (graph limits),
[ADR 0012](0012-external-source-of-truth-integration-contract.md)
(source-managed mode), [ADR 0015](0015-graph-runtime-and-registry.md)
(runtime and registry), [ADR 0016](0016-authority-snapshots-and-restore.md)
(authority, snapshots and restore).

## Context

Knotrel 1.3 keeps every graph in memory. An `external` graph can be rebuilt
from its source, and since 1.3 restored from a snapshot and caught up
([ADR 0016](0016-authority-snapshots-and-restore.md)). A `direct` graph has no
source: a restart loses it, and ADR 0016 refused `direct/snapshot` because a
restore would silently drop writes acknowledged after the last snapshot.
Graph resources created through `/v1/graphs` lose their records on restart too
(#155), and only the default graph can be snapshotted (#157).

v1.4.0 adds the authority that ADR 0016 reserved as "later `knotrel`": the
graph's own durable log is the source of truth, and an acknowledged mutation
survives the documented failure model. It also persists graph records, so
created graphs survive a restart, and fixes the on-disk contracts that memory
budgets (#159) and backups (#160) need, so those packages can be built at the
same time as the log.

The write path today: a request is admitted on a lane, a blocking worker takes
the graph write lock, applies each operation to the engine (validation and
graph limits are checked while applying) and increments `state_version` when
the batch changed the graph; the response is built under the lock and sent
after it is released.

## Decision

1. **A new authority `knotrel` with persistence `wal`.** The valid
   combinations become `direct/none`, `external/none`, `external/snapshot`
   and `knotrel/wal`. `direct/snapshot` and `direct/wal` stay rejected:
   `direct` keeps meaning "in memory, lost on restart". A `knotrel/wal` graph
   also takes snapshots, but only as checkpoints of its log (decision 7), not
   as a separate persistence value. Authority and persistence stay fixed at
   creation; there is no transition between authorities in v1.4.0.
   - **Q1 (wire name).** Recommended: a third `mode` value, `durable`, next to
     `standalone` and `source_managed`, in `POST /v1/graphs`, `GET /v1/info`
     and `KNOTREL_MODE`.
   - **Q2 (default graph).** Recommended: the default graph can be durable too
     (`KNOTREL_MODE=durable` with `KNOTREL_DATA_DIR`), so single-graph users
     get durability without the graph resource routes.

2. **Apply, then log, then acknowledge.** Under the graph write lock, the
   worker applies the batch to the engine exactly as today, then, if the
   batch changed the graph, appends one batch record to the graph's log
   buffer in the same critical section, so log order is apply order. It
   releases the lock and waits until the log is durable up to that record
   before the response is sent. A batch that changes nothing writes no
   record. Validation, graph limits and memory accounting therefore happen
   before the commit, and a mutation that fails validation never reaches the
   log.
   - **Q3 (visibility).** Recommended: readers may observe a change applied
     but not yet durable, as with Redis `appendfsync always`. A crash can then
     lose a change that a reader saw but whose writer was never acknowledged.
     The documented guarantee is about acknowledgments, not about what reads
     observed. The alternative (hold reads back to the durable point) costs a
     second version on every read path; see the alternatives.

3. **Group commit without a thread of its own.** The runtime keeps its rule of
   spawning no thread ([ADR 0015](0015-graph-runtime-and-registry.md)). The
   first waiting worker becomes the leader, writes and syncs everything
   appended so far, and wakes every waiter whose record is covered; the next
   waiter leads the next group. Syncing uses the storage crate's existing
   primitive (`fdatasync`/`fsync`, `F_FULLFSYNC` on Apple platforms).
   - **Q4 (relaxed mode).** Recommended: only `KNOTREL_WAL_SYNC=always` in
     v1.4.0. A relaxed `interval` mode, which acknowledges after the write but
     before the sync and states its loss window, is added only if the v1.4.0
     qualification shows that it is needed.

4. **Records and replay.** A record carries the log sequence number (the
   graph's `state_version` after the batch), the `state_version` before it,
   the canonical operations of the batch, the request's idempotency key if any
   (decision 6) and a CRC-32C digest of the batch's outcomes. Replay
   re-applies the operations in order to the restored graph and compares the
   digest: engines are deterministic, so a mismatch means a bug or a damaged
   log, and recovery fails visibly (graph `failed`, nothing served) instead
   of serving a graph that differs from what was acknowledged. Each record
   is replayed exactly once logically: the sequence numbers must be
   contiguous from the checkpoint onward.

5. **A log failure fails the graph.** An append, write or sync error marks the
   graph failed, like a worker panic (ADR 0015, decision 5): the waiting
   requests answer 503 `durability_failed`, other graphs keep serving, and
   the sync is never retried on the same file (after a failed `fsync` the
   kernel may have dropped the dirty pages). The outcome of an unacknowledged
   request is unknown to its client, which retries with the same idempotency
   key. The graph recovers through reload or restart, which replays what is on
   disk.

6. **Request idempotency.** Mutating requests on a `durable` graph accept an
   optional `Idempotency-Key`. The key is stored in the batch record, and a
   bounded per-graph window of recent keys with their outcomes is rebuilt on
   replay, so a retry after a crash or a `durability_failed` gets the
   recorded result instead of applying twice.
   - **Q5 (window bound).** Recommended: the most recent 10 000 keys per
     graph, with no time bound. A key that has left the window is treated as
     new, so the guarantee covers retries within the window only.

7. **Checkpoints and truncation.** A checkpoint is a snapshot in the
   `knotrel-storage` format whose header records the sequence number it
   covers. It is copied under the read lock as in 1.3 and published only
   after the log is durable up to that number. Retention keeps the two
   newest checkpoints, and a log segment is deleted only when every record in
   it is covered by the older of the two, so either checkpoint can be
   restored and replayed. Recovery restores the newest valid checkpoint, falls
   back to the older one, and replays every later record; a gap fails
   visibly.
   - **Q6 (trigger).** Recommended: an automatic checkpoint when the log since
     the last checkpoint exceeds `KNOTREL_WAL_CHECKPOINT_BYTES`, plus the
     on-demand `POST` snapshot route. Without an automatic trigger the log, and
     recovery time, grow without bound.

8. **Log format.** A graph's log is a sequence of segment files. Each segment
   starts with a magic number and a format version; each record is framed
   with its length, sequence number and CRC-32C, and the length is checked
   against a bound before anything is allocated. Only the tail of the last
   segment may be torn: recovery truncates it at the first invalid record. An
   invalid record followed by a valid one, or in an earlier segment, is
   corruption and fails visibly. A full disk fails the graph (decision 5) and
   never truncates or rewrites committed records.

9. **A catalog of persisted graphs.** A process-wide catalog in the data
   directory holds the record of every persisted graph: ID, tenant, creation
   time, record revision, engine, authority, persistence, residency, the
   optional descriptive fields and a lifecycle state (`active` or `deleting`).
   It is a small versioned file in `knotrel-storage`, rewritten whole and
   published atomically (temporary file, sync, rename, directory sync) on
   every change. A new process-wide limit, `KNOTREL_MAX_GRAPHS`, bounds its
   size.
   - **Creation:** the record is durable in the catalog before `201`.
   - **Update:** the new revision is durable before `200`.
   - **Deletion:** the catalog marks the graph `deleting` before `204` or
     `202`, then the graph's files are removed, then its entry. At startup a
     `deleting` entry is finished and never loaded, and a graph directory
     without a catalog entry is never loaded and is removed. A deleted graph
     therefore cannot come back after a crash.
   - **Q7 (what is catalogued).** Recommended: `knotrel/wal` and every
     `external` graph. An `external/none` graph comes back uninitialized and
     its feeder bootstraps it, as the default graph does today.
     `direct/none` graphs stay ephemeral and are not catalogued, because
     bringing one back empty would present lost data as an existing graph.
     Idempotency keys of `POST /v1/graphs` stay in memory, as in 1.3.

10. **One data directory.** `KNOTREL_DATA_DIR` holds `store.lock`, the catalog
    and one directory per graph (`graphs/<graph_id>/` with `snapshots/` and
    `wal/`; the default graph uses `graphs/default/`). The exclusive lock
    rule of the 1.3 snapshot directory applies to the whole data directory.
    `KNOTREL_SNAPSHOT_DIR` keeps its 1.3 meaning for the default graph;
    setting both variables is a startup error, and the deployment guide
    describes moving from one to the other.
    - **Q8 (created `external` graphs).** Recommended: graphs created through
      `/v1/graphs` with `source_managed` get persistence `snapshot` whenever a
      data directory is set, so #157's snapshots of created graphs use this
      same layout.

11. **Authority is enforced per route.** Feeder routes on a `knotrel` graph
    answer 409 `authority_mismatch`, as direct mutations already do on an
    `external` graph. Imports that replace a `durable` graph are logged as
    one replace record, so replay reproduces them.

12. **Versioned files.** Segments, checkpoints and the catalog each start with
    a magic number and a format version. A reader refuses a version it does
    not know, and never rewrites a file to upgrade it. The upgrade and
    rollback policy is defined with backups in #160.

### Contract points for the parallel packages

These are fixed by this ADR so that memory budgets, backups and the
per-graph routes can be built while the log is built:

- **Recoverability, for #159.** The runtime exposes for each graph whether it
  can be unloaded without loss: `knotrel/wal` when the log is durable up to
  the applied sequence number; `external/snapshot` with a valid snapshot (the
  reloaded graph catches up and is not ready until the feeder's barrier);
  never for `none`. Residency evicts only recoverable graphs and designs
  everything else in its own ADR.
- **Backup inputs, for #160.** A consistent backup of a graph is one
  checkpoint, every log segment from its sequence number to a recorded end
  number, and the graph's catalog entry. The log store offers listing
  segments from a sequence number and a truncation hold that keeps them while
  a backup copies them. Manifests, export, restore into a new identity and
  format migration are designed in #160.
- **Request path, for #155 (per-graph data routes).** The log lives behind the
  runtime's write job. Route handlers do not change for durable graphs apart
  from the error codes `durability_failed` (503) and `authority_mismatch`
  (409) and the optional `Idempotency-Key`.

## Alternatives considered

- **Log before apply.** Validating without applying needs a dry run in every
  engine, and batch preconditions depend on the effects of earlier operations
  in the same batch. Rejected: applying first is exact, and a failure after
  apply but before the log is durable is covered by decision 5.
- **Hold the write lock until the sync.** Readers would never see non-durable
  state, but every reader and writer of the graph would wait for disk
  latency, and group commit would be impossible. Rejected.
- **Hold reads back to the durable point (Q3 alternative).** Needs a durable
  version beside the applied one on every read path, and readers wait for
  syncs. Kept as a possible later option if a user needs it.
- **One shared log for all graphs.** Fewer syncs, but couples deletion,
  backup, eviction and the whole-graph migration of v1.5.0 (#161) across
  graphs. Rejected for v1.4.0, and reconsidered only if the qualification
  shows that per-graph syncs are the bottleneck.
- **An embedded key-value store (RocksDB, sled, redb).** Gives a log and
  compaction, but brings a large dependency and a format Knotrel does not
  control, against the minimal-dependency rule. Rejected.
- **Logging in `knotrel-core`.** The core stays synchronous and free of I/O.
  Rejected.
- **Catalog as a log.** Faster updates for very many graphs, but more format
  and recovery code for a file that changes at administrative rates and is
  bounded by `KNOTREL_MAX_GRAPHS`. Rejected for v1.4.0.

## Consequences

- `direct/none`, `external/none` and `external/snapshot` keep their 1.3
  behavior. Durability is opt-in per graph.
- The cost of durability is measured in the v1.4.0 qualification
  ([#188](https://github.com/knotrel/knotrel/issues/188)): write latency and
  throughput of `durable` graphs, recovery time to ready, log growth. They are
  compared against equivalent durability configurations, never against an
  in-memory graph, and nothing is promised before that.
- Power-loss safety depends on the filesystem and the device honoring syncs.
  This is documented as an assumption; process-kill safety is tested by fault
  injection at every boundary (torn tail, crash between apply and sync,
  between checkpoint and truncation, during catalog publication, disk full).
- Logs, checkpoints and the catalog are neither encrypted nor authenticated.
  Checksums detect accidental corruption, not tampering. The threat model gains
  "tampered data directory" with that disposition.
- The integration contract states that `knotrel` graphs accept no feeder, and
  the HTTP API documents `durable`, the new error codes and the idempotency
  window.
- `knotrel-storage` gains the log and catalog modules, still without
  dependencies; `knotrel-runtime` gains the commit path and recovery; both
  remain Experimental.
