# ADR 0021: backup, restore and storage format upgrade

Status: Accepted on 2026-12-02 (knotrel/knotrel#260). Scope decisions B1–B8
approved by the maintainer on 2026-12-02 as proposed, with the restore
contract made explicit in decisions 1, 3, 5 and 6. Issue:
[#160](https://github.com/knotrel/knotrel/issues/160). Amended on 2026-12-29
for cluster mode by [ADR 0054](0054-shared-backup-directory.md): where backups
are kept, several nodes using one backup directory, and restoring on another
node.

Related: [ADR 0019](0019-durable-writes.md) (durable writes),
[ADR 0022](0022-persistent-catalog-and-idempotent-creation.md) (persistent
catalog and idempotent creation), the
[v1.4 durable storage integration specification](../design/v1.4-durable-storage-integration.md)
(section 2: graph identity, commit position, published checkpoint, segment
retention), [ADR 0016](0016-authority-snapshots-and-restore.md) (authority,
snapshots and restore).

## Context

From v1.4.0 a durable graph (`knotrel/wal`) keeps acknowledged writes that
exist nowhere else: its checkpoints and log segments in the data directory are
the source of truth. Losing the disk, or deleting the graph by mistake, loses
them. Copying the data directory of a running server is not a backup: a
checkpoint can make segments deletable while they are being copied, and the
copy has no recorded point at which it is consistent. A stopped-server copy
works but costs downtime and covers the whole store at once.

The formats are also new. 1.3 wrote only snapshot format version 1; 1.4 adds
the log, a checkpoint format and the catalog. Every file carries a magic number
and a version, and a reader refuses a version it does not know and never
rewrites a file to upgrade it (integration specification, section 1). What is
missing is when a release may write a newer format into an existing directory,
and how an operator goes back.

## Decision

1. **A backup is one graph at one commit position.** A backup set holds:
   - a copy of one published checkpoint of the graph, at position C;
   - copies of the log segments that cover every record after C up to a
     recorded end position E, cut exactly after record E;
   - the graph's catalog record;
   - a manifest.

   The manifest records the source `GraphId` and tenant, C and E, every file
   with its length and digest, the format version of every file, and the time
   the backup completed. It is written last and published like a checkpoint
   (temporary file, sync, rename, directory sync). A backup set without a
   published, valid manifest does not exist. Creation idempotency entries are
   not part of a backup.

   Backups cover one graph each (B2), durable graphs and `external/snapshot`
   graphs (B1):
   - **Durable graph.** Restoring the backup rebuilds exactly the state at
     commit position E, with every mutation acknowledged up to E and nothing
     after, even when writes committed after E while the copy ran.
   - **`external/snapshot` graph.** The backup holds its published snapshot and
     no segment. The manifest identifies the snapshot and the source position
     it records. The restored graph is never ready by itself: it becomes
     `ready` only after the feeder's barrier (ADR 0016, decision 5).

2. **Backups are taken online without blocking writes.** The backup places a
   truncation hold (specification, section 2.4) before it reads C, so no
   segment it needs can be deleted. It reads E as the durable position, which
   equals the visible position whenever the write lock is free (ADR 0019,
   decision 3), copies the checkpoint and segments, and verifies the copy
   before publishing the manifest. Writers keep committing after E during the
   copy. The hold is released when the backup finishes, fails or is cancelled,
   and holds are not persisted, so a restart drops them. A backup failure, a
   full disk included, never affects the graph. Backups are on demand by a
   principal authorized on the graph, and Knotrel does not schedule or prune
   them (B3).

3. **Off-host export is a copy of plain files.** A backup set is
   self-contained: verifying and restoring it needs only its own files. The
   operator copies it off the host with any tool. HTTP routes never accept a
   filesystem path; they name backups inside the server's backup directory,
   and a backup brought back from elsewhere is copied there first (B3).
   Every file is digested with SHA-256 in the manifest, and the manifest is
   published last, so that an export can be checked with standard tools
   before it is trusted (B4). The digests detect corruption, not tampering:
   backups are neither authenticated nor encrypted by Knotrel. For copies off
   the host, protecting the manifest, controlling access and encrypting are
   the operator's responsibility (B8).

4. **A corrupt or incompatible backup is refused before anything is
   written.** Restore first verifies the whole set: the manifest, the length
   and digest of every file, the format versions, that the checkpoint carries
   the manifest's `GraphId` and position C, and that the records run from
   C + 1 to exactly E without a gap, each with a valid frame and CRC. A short
   or torn segment is corruption here, never a torn tail. Replay then checks
   every recorded outcome (ADR 0019, decision 7). Any failure refuses the
   restore with an explicit error and leaves the data directory and catalog
   unchanged; a staged restore is removed. A backup is never partially
   restored.

5. **Restore creates a new identity by default.** The restored graph gets a
   new `GraphId` (specification, section 2.1), is owned by the backup's
   tenant, counts against that tenant's quotas and keeps the backup's engine,
   limits, authority and persistence. It starts at position E with the
   idempotency window recorded at E. Its files are written under the new
   `GraphId`, and it exists once the catalog containing its record has been
   published, as for any creation (ADR 0022, decision 2). The original graph,
   if it still exists, is untouched. Only a principal of the backup's tenant
   may restore it.

   Recovering the **original** `GraphId` on a rebuilt node needs an explicit
   request, and the catalog must not hold that `GraphId` in any state.
   Knotrel cannot fence another host: the operator makes sure the old node is
   gone (B5).

6. **Replacing an existing graph is a separate, explicit operation.** It names
   the graph to replace, which must have the backup's `GraphId`, and keeps
   that `GraphId`. The backup is verified and staged first, while the graph
   keeps serving. Publication is one exclusive job on that graph: writes
   admitted before it complete first, later ones see the restored graph. The
   restored content is published at a position after the graph's current
   one, and the generation increments, so no position or revision a client
   has seen is reused for different content (B6). If the restore fails before
   the publication, the previous graph stays usable and unchanged. For a
   `knotrel` graph the restored log becomes the only authority. For an
   `external/snapshot` graph the restored graph starts catching up and becomes
   ready only after the feeder's barrier (ADR 0016, decision 5).

7. **Format upgrades are explicit and bounded by backups.**
   - A release reads every storage format version that the releases in its
     supported window wrote, and refuses the others.
   - A release never writes a newer format version into an existing data
     directory unless the operator opts in to the upgrade; without the
     opt-in, startup fails with the versions found and the versions required
     (B7).
   - After an upgrade, the older release can no longer open that directory.
     The rollback boundary is the backup: rolling back means restoring, with
     the older release, a backup taken before the upgrade, and losing what was
     written after it.
   - A release restores the backups written by the releases in its supported
     window, and refuses backups written by a newer release.
   - A backup restores to its end position only. Restoring to an arbitrary
     earlier position (point-in-time recovery) is not offered and not claimed
     until log retention and replay to a position are implemented and tested.

8. **Knotrel reports what RPO and RTO depend on, and promises neither.** Each
   graph exposes the position and time of its last successful backup, so the
   distance from the durable position measures the exposure. A restore reports
   its duration, bytes read and records replayed. RPO and RTO are measured in
   [#188](https://github.com/knotrel/knotrel/issues/188); this ADR states no
   target.

Planned routes, the backup directory variable, metrics and the supported
version matrix go to their natural sources when implemented: the
[API contract](../http-api.md#backup-and-restore-planned-for-140), the
configuration guide, the observability contract and
[compatibility](../compatibility.md#7-what-this-does-not-cover). The manifest
format is documented with its code in `knotrel-storage`. Implementation details
open for review are on [#160](https://github.com/knotrel/knotrel/issues/160).

## Alternatives considered

- **Copy the data directory.** Needs a stopped server for consistency and
  restores all graphs at once. Rejected as the supported method; it stays
  possible offline.
- **Take a fresh checkpoint for every backup.** Replay at restore becomes
  empty, but every backup costs a full graph copy under the read lock. Rejected
  as the default; an operator who wants a short replay requests a checkpoint
  first.
- **Restore in place by default.** Faster for accidental damage, but one
  mistaken request overwrites a live graph. Rejected: replace is explicit.
- **Stream backups over HTTP, or upload to object storage.** No server-side
  space needed, but long responses, partial transfers and credentials for
  external services. Deferred.
- **CRC-32C digests only,** as in the other formats. No new code, but 32 bits
  are weak for multi-gigabyte files moved between hosts, and operators cannot
  check them with standard tools (B4).
- **Upgrade formats automatically.** Simpler for operators, but the first
  start of a new release silently removes the way back. Rejected (B7).
- **Point-in-time recovery from retained segments.** The segments exist, but
  replay to an arbitrary position is untested. Deferred.

## Consequences

- An operator can recover a durable graph after the loss of the node or an
  accidental deletion, to the position of the last backup. Writes after it are
  lost, and the API contract says so.
- A long backup holds log segments and therefore disk space until it finishes;
  the backup directory needs space for a checkpoint and the segments after it.
- A restore into a new identity changes the `GraphId` clients must use.
- Encryption, retention and transport of exported backups are the operator's
  concern. Losing an encryption key at that layer loses the backup, and the
  deployment guide says so.
- `knotrel-storage` gains a `backup` module (manifest, verification) and the
  runtime gains the backup and restore jobs. Both crates stay Experimental.
- `docs/compatibility.md` gains the storage format rules and the supported
  version matrix. Restore tests cover node loss, accidental deletion and each
  kind of corruption, a backup taken during concurrent writes that restores
  exactly E, a truncated segment refused before a replace, and an
  interruption before the manifest is published.
