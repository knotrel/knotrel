# ADR 0019: durable authority, write-ahead log and catalog

Status: Accepted on 2026-12-02 (knotrel/knotrel#255). Scope decisions Q1–Q8
approved by the maintainer on 2026-12-02. Q3 was decided differently from the
draft: changes become visible only after they are durable. The addition to Q7
(creation idempotency in the catalog, decision 14) was confirmed the same day. Issues:
[#158](https://github.com/knotrel/knotrel/issues/158) (durable mode and WAL),
[#155](https://github.com/knotrel/knotrel/issues/155) and
[#157](https://github.com/knotrel/knotrel/issues/157) (persistence of graph
records and of created graphs). The ADR also fixes the contracts that
[#159](https://github.com/knotrel/knotrel/issues/159) (residency) and
[#160](https://github.com/knotrel/knotrel/issues/160) (backup and format
upgrade) build on. Their own decisions belong to ADR 0020 and ADR 0021.

Related: [ADR 0009](0009-graph-limits.md) (graph limits),
[ADR 0012](0012-external-source-of-truth-integration-contract.md)
(source-managed mode), [ADR 0015](0015-graph-runtime-and-registry.md)
(runtime and registry), [ADR 0016](0016-authority-snapshots-and-restore.md)
(authority, snapshots and restore).

## Context

Knotrel 1.3 keeps every graph in memory. An `external` graph can be rebuilt
from its source, and since 1.3 it can also be restored from a snapshot and
caught up ([ADR 0016](0016-authority-snapshots-and-restore.md)). A `direct`
graph has no source, so a restart loses it. ADR 0016 refused `direct/snapshot`
because a restore would silently drop writes acknowledged after the last
snapshot. Graph resources created through `/v1/graphs` also lose their records
on restart (#155), and only the default graph can be snapshotted (#157).

v1.4.0 adds the authority that ADR 0016 reserved as "later `knotrel`". The
graph's own durable log is the source of truth, and an acknowledged mutation
survives the documented failure model. v1.4.0 also persists graph records, so
created graphs survive a restart, and fixes the on-disk contracts that memory
budgets (#159) and backups (#160) need. Those packages can then be built at
the same time as the log.

The write path today works like this. A request is admitted on a lane. A
blocking worker takes the graph write lock and applies each operation to the
engine, checking validation and graph limits as it goes. It increments
`state_version` when the batch changed the graph. The response is built under
the lock and sent after the lock is released.

## Decision

### Modes and configuration

1. **A new authority `knotrel` with persistence `wal`.** The valid
   combinations become `direct/none`, `external/none`, `external/snapshot`
   and `knotrel/wal`. `direct/snapshot` and `direct/wal` stay rejected,
   because `direct` keeps meaning "in memory, lost on restart". A
   `knotrel/wal` graph also takes snapshots, but only as checkpoints of its
   log (decision 9), not as a separate persistence value. Authority and
   persistence stay fixed at creation. There is no transition between
   authorities in v1.4.0.

2. **Q1: the public name is `mode: durable`.** It is a third `mode` value next
   to `standalone` (`direct/none`) and `source_managed` (`external/none` or
   `external/snapshot`). It is accepted in `POST /v1/graphs` and
   `KNOTREL_MODE`, and reported by `GET /v1/info` and the graph resource.
   `docs/openapi.yaml` and `docs/http-api.md` document how each mode maps to
   authority and persistence. The resource and `GET /v1/info` also report
   `authority` and `persistence` explicitly.

3. **Q2: the default graph can be durable.** `KNOTREL_MODE=durable` requires
   `KNOTREL_DATA_DIR`. Startup fails with an explicit error, before the
   listener opens, in any of these cases:
   - the variable is missing;
   - the directory cannot be created, read or written;
   - its lock is held by another process;
   - the catalog or the default graph's log cannot be opened safely (unknown
     format version, or corruption that recovery must not repair, decision
     10).

   The server never falls back to an in-memory graph.

4. **One data directory.** `KNOTREL_DATA_DIR` holds `store.lock`, the catalog,
   and one directory per graph: `graphs/<graph_id>/`, with `snapshots/` and
   `wal/`. The default graph uses `graphs/default/`. The exclusive lock rule
   of the 1.3 snapshot directory applies to the whole data directory.
   `KNOTREL_SNAPSHOT_DIR` keeps its 1.3 meaning for the default graph.
   Setting both variables is a startup error, and the deployment guide
   describes how to move from one to the other.

### The write path

5. **Q3: a change becomes visible only after it is durable.** For each
   mutating request, which is either one operation or one atomic batch, the
   observable order is:
   1. the log record is synced;
   2. the change becomes visible to readers;
   3. the success response is sent.

   The worker applies the batch to the engine under the graph write lock,
   exactly as today. Validation, graph limits and memory accounting therefore
   run before the commit, and a mutation that fails validation never reaches
   the log. If the batch changed the graph, the worker appends one record and
   syncs the log, **still holding the write lock**. Only then does it release
   the lock, which makes the change visible, and the response is sent after
   that. A batch that changes nothing writes no record. Readers wait for the
   sync of a write that is ahead of them in the lock queue. That cost is
   measured in #188.

6. **Q4: only `always` in v1.4.0, with group commit.** Each acknowledgment
   follows a sync that covers its record. Several commits may share one sync,
   provided each keeps the order of decision 5. The worker that holds the
   write lock also applies the write jobs of the same graph already waiting
   for the lock, in their admission order. Each job is still its own atomic
   batch with its own record and outcome. The worker then syncs once,
   releases the lock and answers every job. The runtime still spawns no
   thread ([ADR 0015](0015-graph-runtime-and-registry.md)). Syncing uses the
   storage crate's existing primitive: `fsync`, which is `F_FULLFSYNC` on
   Apple platforms. A relaxed `interval` mode is not part of v1.4.0; it is
   evaluated separately, based on the #188 qualification.

7. **A sync failure fails the graph before anyone sees uncertain state.** An
   append, write or sync error marks the graph failed while the worker still
   holds the write lock. No reader has seen the batches of that group, and no
   later request, reads included, is served from the in-memory state, whose
   durability is unknown. The waiting requests answer 503
   `durability_failed`. Other graphs keep serving, and the sync is never
   retried on the same file, because after a failed `fsync` the kernel may
   have dropped the dirty pages. The graph recovers through a reload or a
   restart, which rebuilds it from what is on disk (decision 10). The outcome
   of an unacknowledged request is unknown to its client, which retries with
   the same idempotency key.

8. **Q5: request idempotency over the last 10 000 distinct keys per graph.**
   - **Which requests.** Mutating requests on a `durable` graph accept an
     optional `Idempotency-Key`.
   - **What a record stores.** Each record stores the key, a digest of the
     canonical request, and the outcomes of the batch.
   - **The window.** It holds the 10 000 most recent distinct keys of the
     graph, ordered by commit, with no time bound.
   - **Within the window.** The same key with the same request returns the
     original outcome and applies nothing. The same key with a different
     request answers 422 `idempotency_key_reused`, as `POST /v1/graphs`
     already does.
   - **Crash before the response.** A crash after the sync and before the
     response leaves the mutation applied. A retry with the same key then
     returns the recorded outcome.
   - **Restart and checkpoints.** The window survives both: replay rebuilds
     it from the records, and every checkpoint stores the window as it was at
     its position (decision 9), so truncating the log never loses it.
   - **Eviction.** A key that has left the window is treated as new.
     Deduplication is no longer guaranteed for it, and the HTTP API documents
     this.

### Records, checkpoints and recovery

9. **Q6: checkpoints, by size and on demand.**
   - **What a checkpoint is.** A snapshot in the `knotrel-storage` format.
     Its header records the commit position it covers, and it carries the
     idempotency window as it was at that position.
   - **How it is taken.** The graph is copied under the read lock, as in 1.3.
     Every visible change is already durable (decision 5), so the copy never
     contains a change that is not in the log.
   - **When.** A checkpoint is taken automatically when the log since the
     last checkpoint exceeds `KNOTREL_WAL_CHECKPOINT_BYTES`, or on demand
     through `POST /v1/graphs/{graph_id}/snapshots` (and `POST /v1/snapshots`
     for the default graph). The on-demand route requires the `graph-admin`
     role on that graph.
   - **Segment deletion.** Log segments it covers become deletable only after
     the checkpoint has been published durably (decision 12).
   - **Interruptions.** An interrupted checkpoint, at any point, leaves a
     sequence that recovery can use: the previous checkpoint plus every later
     segment.

10. **Recovery.** Recovery restores the newest valid checkpoint, falling back
    to the older retained one, and replays every later record in order.
    Replay re-applies the operations and compares the digest of the outcomes
    stored in each record. Engines are deterministic, so a mismatch means a
    bug or a damaged log. A mismatch, a gap in the commit positions, or an
    invalid record that is not the torn tail (decision 11) fails recovery
    visibly: the graph is `failed` and nothing is served from it, instead of
    serving a graph that differs from what was acknowledged. Each record is
    replayed exactly once logically.

11. **Log format.** A graph's log is a sequence of segment files.
    - Each segment starts with a magic number and a format version.
    - Each record is framed with its length, commit position and CRC-32C. The
      length is checked against a bound before anything is allocated.
    - Only the tail of the last segment may be torn: recovery truncates it at
      the first invalid record. Such a record was never acknowledged, because
      its sync never completed.
    - An invalid record followed by a valid one, or in an earlier segment, is
      corruption.
    - A full disk fails the graph (decision 7). It never truncates or
      rewrites committed records.

### Contracts for the parallel packages

12. **These four contracts are fixed for #158, #159, #160 and the per-graph
    routes.** Everything else about residency and backup is decided in ADR
    0020 and ADR 0021.
    - **Graph identity.** A persisted graph is identified by its graph ID,
      unique and never reused, together with its owning tenant, both recorded
      in the catalog. The graph's directory and the header of every
      checkpoint carry the graph ID. A file whose graph ID differs from its
      directory is refused. The default graph has the reserved ID `default`.
      A restore into another identity is a new graph ID, decided in #160.
    - **Commit position.** Every record has a commit position: the graph's
      `state_version` after the batch, an unsigned 64-bit integer that is
      contiguous from one record to the next. The durable position is the
      highest synced position. Because of decision 5, the visible position
      equals the durable position whenever the write lock is free.
    - **Published checkpoint.** A checkpoint counts only once it has been
      published durably: temporary file, sync, rename, directory sync. It
      records the graph ID, its commit position, the idempotency window and
      the format version. An unpublished or invalid checkpoint is ignored.
    - **Segment retention.** The two newest published checkpoints are kept.
      A segment may be deleted only if every record in it is at or below the
      position of the older of the two, and while no truncation hold covers
      it. The log store offers listing segments from a position and placing a
      truncation hold on them, for backups.

    Two further rules apply to residency and to the routes:
    - **Residency (#159).** A graph may be unloaded without loss only when it
      is recoverable: `knotrel/wal` always, `external/snapshot` with a
      published snapshot, `none` never.
    - **Per-graph routes (#155).** Route handlers do not change for durable
      graphs, apart from the error codes `durability_failed` (503),
      `authority_mismatch` (409) and `idempotency_key_reused` (422), and the
      optional `Idempotency-Key`.

### Catalog and graph lifecycle

13. **Q7: a catalog of persisted graphs.**
    - **Format.** The catalog is a small versioned file in `knotrel-storage`.
      It is rewritten whole and published atomically on every change, and a
      new process-wide limit, `KNOTREL_MAX_GRAPHS`, bounds its size.
    - **Contents.** For each persisted graph it holds the ID, tenant,
      creation time, record revision, engine, authority, persistence,
      residency, the optional descriptive fields, and a lifecycle state,
      `active` or `deleting`.
    - **With a data directory.** The catalog keeps the records of every
      `knotrel/wal` graph and every `external` graph, `external/none`
      included. The record of an `external/none` graph survives a restart,
      and its content is rebuilt from the source: the graph comes back
      uninitialized and its feeder bootstraps it. `direct/none` graphs stay
      ephemeral and are not catalogued.
    - **Without a data directory.** Nothing is persisted. Records live in
      memory as in 1.3. Creating a `durable` graph answers 409
      `persistence_unavailable`, and `KNOTREL_MODE=durable` fails at startup
      (decision 3).
    - **When creation becomes durable.** When the catalog that contains the
      new record has been published, which happens before the 201. For a
      `durable` graph, its empty log is created before that publication.
      Creation idempotency (decision 14) is published in the same catalog
      publication.
    - **When an update becomes durable.** The new record revision is
      published before the 200.
    - **When deletion becomes durable.** When the catalog that marks the graph
      `deleting` has been published, which happens before the 204 or 202.
      The graph's files are then removed, then its entry. At startup a
      `deleting` entry is finished and never loaded. A graph directory
      without a catalog entry is never loaded and is removed. A deleted graph
      therefore cannot come back after a crash.

14. **Creation idempotency is a catalog rule.** It is separate from the Q5
    window, which covers data mutations of one graph.
    - **What is published.** When a persisted graph is created with an
      `Idempotency-Key`, the same catalog publication that adds the graph's
      record also adds a creation entry: tenant, key, a digest of the
      canonical request, the `GraphId` and the creation time. Either both
      become durable or neither does.
    - **Retry.** An authorized retry by the same tenant with the same key and
      the same request returns the same outcome: 201 with the same `GraphId`
      and the graph's current record. This holds after a restart, and also
      when the first 201 was lost. The same key with a different request
      answers 422 `idempotency_key_reused`. Nothing is created in either
      case.
    - **Duration.** A creation entry is kept for 24 hours after the creation
      time, as in 1.3, and at most 256 entries per tenant, the oldest removed
      first. Expiry uses the wall clock recorded in the catalog. A clock that
      jumps forward ends the window early, and the HTTP API documents that.
      After expiry, or after removal by the per-tenant bound, the key is new
      again and deduplication is no longer guaranteed.
    - **Deleted graph.** The creation entry outlives the deletion of its
      graph until it expires. Within the window, a retry of the same request
      answers 404 `graph_not_found` and does not create a new graph, as in
      1.3.
    - **Graphs that are not persisted.** For `direct/none` graphs, and for
      every graph when no data directory is set, creation keys stay in memory
      as in 1.3 and are lost on restart.

15. **Q8: created `source_managed` graphs get snapshots by default.**
    `POST /v1/graphs` accepts an optional `persistence` member. For
    `source_managed`, the allowed values are `none` and `snapshot`, and the
    default is `snapshot` when a data directory is set, `none` otherwise. An
    explicit `none` is respected. The source stays authoritative: a restored
    graph follows ADR 0016 and becomes `ready` only after the feeder's
    barrier. For `durable` the persistence is always `wal`; any other value
    is 422.

16. **Authority is enforced per route.** Feeder routes on a `knotrel` graph
    answer 409 `authority_mismatch`, as direct mutations already do on an
    `external` graph. An import that replaces a `durable` graph is logged as
    one replace record and follows decision 5, so replay reproduces it.

17. **Versioned files.** Segments, checkpoints and the catalog each start with
    a magic number and a format version. A reader refuses a version it does
    not know and never rewrites a file to upgrade it. The checkpoint format
    gains the idempotency window and the commit position, which is a new
    format version of `knotrel-storage`. 1.3 snapshots stay readable. The
    upgrade and rollback policy is defined with backups in #160.

### Recovery verification

18. **The implementation includes deterministic fault-injection tests.** Each
    runs on every supported engine.
    - **R1, crash after commit, before the response.** Stop the process after
      the sync and before the response. After restart the mutation is
      present, and a retry with the same key returns the original outcome
      without applying anything. The same key with a different request
      answers `idempotency_key_reused`.
    - **R2, crash during a checkpoint.** Stop the process at every boundary of
      a checkpoint: during the write, before the rename, after the rename and
      before the directory sync, and during segment deletion. After restart,
      recovery reaches exactly the last committed position, and no segment
      needed by a retained checkpoint is missing.
    - **R3, restart after a graph deletion.** Stop the process before,
      between and after each step of a deletion. After restart the graph is
      either fully present (crash before the `deleting` mark was published)
      or gone, with its directory removed. It never comes back after the mark
      was published.
    - **R4, crash after the catalog publication, before the 201.** Create a
      persisted graph with an `Idempotency-Key` and stop the process after the
      catalog publication and before the response. After restart, a retry of
      the same request by the same tenant answers 201 with the same `GraphId`
      and creates nothing. The same key with a different request answers 422
      `idempotency_key_reused`.

    The plan also covers a torn tail, a sync failure (no state with an
    uncertain outcome is served), a full disk, a corrupt record in the middle
    of the log, an unknown format version, and a crash during catalog
    publication. The final performance qualification stays in
    `knotrel-benchmarks` under #188.

## Alternatives considered

- **Visibility before durability (the draft's proposal for Q3).** The worker
  would release the lock after the append and sync outside it, so readers
  would not wait for disk. A crash could then lose a change that a reader had
  already seen. Rejected by the maintainer.
- **Log before apply.** Validating without applying needs a dry run in every
  engine, and batch preconditions depend on the effects of earlier operations
  in the same batch. Rejected: applying first under the lock is exact, and
  decision 7 covers a failure between the apply and the sync.
- **A durable version beside the visible one on every read path.** Lets
  readers proceed during a sync by reading the last durable version. It needs
  multi-versioned engines. Rejected for v1.4.0.
- **One shared log for all graphs.** Fewer syncs, but it couples deletion,
  backup, eviction and the whole-graph migration of v1.5.0 (#161) across
  graphs. Rejected for v1.4.0, and reconsidered only if the qualification
  shows that per-graph syncs are the bottleneck.
- **An embedded key-value store (RocksDB, sled, redb).** Provides a log and
  compaction, but brings a large dependency and a format Knotrel does not
  control, against the minimal-dependency rule. Rejected.
- **Logging in `knotrel-core`.** The core stays synchronous and free of I/O.
  Rejected.
- **Catalog as a log.** Faster updates for very many graphs, but more format
  and recovery code for a file that changes at administrative rates and is
  bounded by `KNOTREL_MAX_GRAPHS`. Rejected for v1.4.0.
- **A time-bounded idempotency window.** Easier to explain to clients, but the
  number of keys would depend on traffic. Rejected (Q5).

## Consequences

- `direct/none`, `external/none` and `external/snapshot` keep their 1.3
  behavior. With a data directory, created `source_managed` graphs now default
  to `snapshot` (Q8), and their records survive restarts. Durability is opt-in
  per graph.
- Readers of a `durable` graph wait for the sync of a write that is ahead of
  them, and writers of one graph are serialized with their syncs (Q3). Group
  commit amortizes the sync across the writers queued on the same graph. These
  costs are measured in the v1.4.0 qualification
  ([#188](https://github.com/knotrel/knotrel/issues/188)): write latency and
  throughput, read latency under writes, recovery time to ready, log growth,
  and the memory of the idempotency window. They are compared across
  equivalent durability configurations, never against an in-memory graph, and
  nothing is promised before that.
- Power-loss safety depends on the filesystem and the device honoring syncs.
  It is documented as an assumption. Process-kill safety is tested by
  decision 18.
- Logs, checkpoints and the catalog are neither encrypted nor authenticated.
  Checksums detect accidental corruption, not tampering. The threat model
  gains "tampered data directory" with that disposition.
- The integration contract states that `knotrel` graphs accept no feeder. The
  HTTP API and OpenAPI document `durable`, the mapping of modes to authority
  and persistence, the `persistence` member, the new error codes and the
  idempotency window with its eviction rule.
- `knotrel-storage` gains the log and catalog modules and a new checkpoint
  format version, still without dependencies. `knotrel-runtime` gains the
  commit path, group commit and recovery. Both remain Experimental.
