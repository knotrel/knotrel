# ADR 0019: durable writes

Status: Accepted on 2026-12-02 (knotrel/knotrel#255). Scope decisions Q1–Q6
approved by the maintainer on 2026-12-02. Q3 was decided as visibility after
durability. Issue: [#158](https://github.com/knotrel/knotrel/issues/158).

Amended on 2026-12-29: [ADR 0049](0049-reads-during-a-durable-commit.md),
planned for 1.9.0, supersedes the second paragraph of decision 3. The log is
written and synced before the engine changes, without the graph write lock.
A change is still visible only after it is durable.

Related: [ADR 0022](0022-persistent-catalog-and-idempotent-creation.md)
(persistent catalog and idempotent creation), the
[v1.4 durable storage integration specification](../design/v1.4-durable-storage-integration.md)
(shared contracts and recovery checks R1–R5),
[ADR 0015](0015-graph-runtime-and-registry.md) (runtime and registry),
[ADR 0016](0016-authority-snapshots-and-restore.md) (authority, snapshots and
restore). ADR 0020 (residency, #159) and ADR 0021 (backup and format upgrade,
#160) build on the contracts of the integration specification.

## Context

A `direct` graph has no source, so a restart loses it. ADR 0016 refused
`direct/snapshot`, because a restore would silently drop writes acknowledged
after the last snapshot, and reserved a later authority, `knotrel`, in which
the graph's own durable log is the source of truth.

Today a write works like this. A worker takes the graph write lock and applies
the batch to the engine, checking validation and graph limits as it goes. It
increments `state_version` if the batch changed the graph, releases the lock,
and then the response is sent.

## Decision

1. **Q1: a durable mode.** The new authority `knotrel` with persistence `wal`
   is exposed as `mode: durable`, next to `standalone` (`direct/none`) and
   `source_managed` (`external/none` or `external/snapshot`). The mapping is
   documented in the API contract.

   `direct/snapshot` and `direct/wal` stay rejected. Authority and persistence
   are fixed at creation, and there is no transition between authorities in
   v1.4.0. A `knotrel` graph accepts no feeder.

2. **Q2: the default graph can be durable.** It can be durable when a data
   directory is configured. If the directory is missing or inaccessible, or
   the store cannot be opened safely, startup fails explicitly. The server
   never falls back to an in-memory graph.

3. **Q3: a change is visible only after it is durable.** For each mutating
   request (one operation, or one atomic batch) the observable order is:
   1. the log record is synced;
   2. the change becomes visible to readers;
   3. the success response is sent.

   The worker applies the batch under the graph write lock, so validation,
   graph limits and memory accounting run before the commit. It then appends
   the record and syncs the log **while still holding the lock**, and only
   then releases the lock. A batch that changes nothing writes no record. A
   crash after the sync and before the response can leave the mutation
   applied, and decision 6 covers the retry.

4. **Q4: only the `always` sync policy, with group commit.** Every
   acknowledgment follows a sync that covers its record. The worker holding
   the lock may also apply the write jobs already queued on the same graph, in
   their admission order, each as its own atomic batch with its own record. It
   then syncs once for all of them. Every job keeps the order of decision 3.
   A relaxed `interval` policy is evaluated separately, based on the
   qualification [#188](https://github.com/knotrel/knotrel/issues/188).

5. **A sync failure fails the graph before uncertain state is seen.** An
   append, write or sync error marks the graph failed while the lock is still
   held. No reader has seen the uncommitted batches, and no later request,
   reads included, is served from memory. The waiting requests are refused,
   and other graphs keep serving. The sync is never retried on the same file,
   because after a failed `fsync` the kernel may have dropped the dirty pages.
   The graph comes back only through recovery from disk.

6. **Q5: mutation idempotency over the last 10 000 distinct keys of each
   graph.** A mutating request may carry an idempotency key. The record
   stores the key, a digest of the request and the outcomes.
   - Within the window, the same key with the same request returns the
     original outcome and applies nothing.
   - The same key with a different request is an explicit conflict.
   - Keys are ordered by commit and have no time limit.
   - The window survives restarts and checkpoints.
   - Once a key has been evicted, deduplication for it is no longer
     guaranteed.

7. **Q6: checkpoints bound the log.** A checkpoint is a snapshot of the graph
   at a commit position, and it carries the idempotency window. Checkpoints
   are taken when the log exceeds a configured size, and on demand by a
   principal authorized on that graph. Log segments that a checkpoint covers
   become deletable only after that checkpoint has been published durably,
   and an interruption at any point leaves a sequence that recovery can use.
   Recovery restores the newest valid checkpoint and replays the later
   records. A record whose replayed outcome differs, a gap, or a corrupt
   record that is not the torn tail fails the graph visibly.

The exact publication and retention rules, the commit position and the
recovery checks are in the integration specification. Routes, responses and
variables are in the [API contract](../http-api.md#durable-graphs-planned-for-140),
marked as planned.

## Alternatives considered

- **Visibility before durability** (the draft's proposal for Q3). Readers would
  not wait for the sync, but a crash could lose a change that a reader had
  already seen. Rejected by the maintainer.
- **Log before apply.** It needs a dry run in every engine, and batch
  preconditions depend on earlier operations in the same batch. Rejected:
  applying under the lock is exact, and decision 5 covers a failure between
  the apply and the sync.
- **A durable version next to the visible one.** Readers would not wait for
  syncs, but the engines would need to keep several versions. Rejected for
  v1.4.0.
- **One log shared by all graphs.** Fewer syncs, but it couples deletion,
  backup, eviction and the whole-graph migration of v1.5.0 across graphs.
  Rejected for v1.4.0.
- **An embedded key-value store** (RocksDB, sled, redb). A large dependency,
  and a format Knotrel does not control. Rejected.
- **A relaxed sync policy in v1.4.0** (Q4). Deferred to the qualification.

## Consequences

- Durability is opt-in per graph. The 1.3 modes keep their behavior.
- Readers of a durable graph wait for the sync of a write queued ahead of
  them, and the writers of a graph are serialized with their syncs. The costs
  are measured in #188 across equivalent durability configurations, never
  against an in-memory graph.
- Power-loss safety depends on the filesystem and the device honoring syncs,
  and is documented as an assumption. Process-kill safety is tested by fault
  injection (R1 and R2 in the integration specification).
- The log is neither encrypted nor authenticated. The threat model gains
  "tampered data directory".
- `knotrel-storage` gains the log and a new checkpoint format version.
  `knotrel-runtime` gains the commit path and recovery. Both crates stay
  Experimental.
