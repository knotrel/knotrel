# ADR 0054: one backup directory shared by the nodes of a cluster

Status: Accepted on 2026-12-29 for
[#411](https://github.com/knotrel/knotrel/issues/411) and
[#418](https://github.com/knotrel/knotrel/issues/418), milestone 1.9.0. The
maintainer approved it with shared storage as an optional deployment
configuration, on conditions that decisions 2, 3 and 6 to 8 and the validation
below record.

It amends [ADR 0021](0021-backup-restore-and-format-upgrade.md) for cluster
mode. [ADR 0046](0046-backup-discovery-over-the-internal-listener.md) is
unchanged: the internal listener still never carries a backup file.

## Context

Each node keeps its backups in its own `KNOTREL_BACKUP_DIR`, and a move does
not take them along. After a move:

- a restore must be sent to the node that holds the backup, which may not be
  the graph's owner;
- a replace, which only the owner can do, cannot use a backup the previous
  owner took, unless the operator copies the files;
- the backups of a lost node are gone with it, unless they were copied away.

The backup format already allows several writers in one directory. A backup
set is a directory created atomically under a name used once, its manifest is
published last with a rename, nothing locks or cleans the backup directory,
and a restore verifies every file before it writes anything.

What was missing is protection of the graphs from the storage. Up to 1.8 the
server used the backup directory with plain file operations. On a network file
system that hangs, these never return: a stuck backup would hold its graph's
log segments and keep the graph from being unloaded or deleted, a stuck
replace could hold the graph's exclusive lock, enough stuck requests would
take the threads that graph work runs on, and a node could not start.

## Decision

1. **The nodes of a cluster may share one backup directory, if the operator
   chooses to.** The operator mounts the same directory on every node and
   names it in each node's `KNOTREL_BACKUP_DIR`. Every node then lists,
   restores and replaces from every backup, under the same roles and tenant
   checks as before. Nothing depends on it: a directory per node stays the
   default and stays supported, and the layout is the same.
2. **What the file system must provide.** Creating a directory and renaming a
   file are atomic and seen by every node, a synced file survives a crash, and
   a file closed on one node is read whole on another. NFS 4.1 or later
   mounted `hard` does. A file system without atomic renames, such as an
   object store mounted as a directory, is not supported: copy finished sets
   to it instead, as ADR 0021 decision 3 says.
3. **Concurrent backups need no coordination, and incomplete ones are never
   offered.**
   - A backup claims its name by creating its directory, which one node can
     do. The others get 409 `backup_exists` and touch nothing. A failed backup
     removes only the directory it created.
   - A set without a manifest is not a backup. The manifest is written last,
     after every file is synced.
   - A set is listed and found only if every file its manifest names is there
     with its recorded length, so a set being copied in by hand is not offered
     early. A restore still verifies every byte first.
   - A listing that fails on the way is an error, not a shorter list.
4. **A backup is listed once.** `GET /v1/backups?scope=cluster` lists the same
   set found on several nodes as one entry. `node` names one of them, the
   answering node when it has the set, and the new field `nodes` names all.
   Two sets are the same when their manifests have the same SHA-256 digest;
   sets that share a name but not a manifest stay separate entries.
5. **Without a shared directory, restoring elsewhere is an operator step.**
   The guide describes it: copy the set to the target node under a temporary
   name, rename it to its identifier, then send the restore or the replace.
   Nodes do not send each other backup files.
6. **A failure of the backup directory stays with backups.**
   - One file operation is waited for at most
     `KNOTREL_BACKUP_STALL_TIMEOUT_MS` (new, default 30000). Then the backup,
     restore, replace or listing answers 503, and lets go of its graph. It is
     not a limit on the whole operation, which may take as long as the storage
     keeps answering.
   - An operation that hangs keeps one thread of its own, never one that graph
     work uses. After eight, new requests are refused at once until the
     storage answers. At most 16 copies and 16 reads run at a time.
   - The backup directory is never used under a graph's exclusive lock. A
     replace that has to stage the backup again, because writes landed
     meanwhile, does it from a copy on the node's own disk.
   - A cluster node starts, and serves its graphs, when the directory cannot
     be reached. A single node still refuses to start, as before.
   - No restart is needed when the storage is back.
7. **Trust.** Sharing the directory widens the trust between nodes. A node, or
   anyone else, that can write the share can read, change or delete every
   backup in it, of every tenant and node; tenant checks are made by the
   server, not by the storage. The digests in a manifest detect damage, not a
   deliberate change: whoever can write a set can write a matching manifest.
   Backups are not encrypted by Knotrel. Retention, encryption, access to the
   share and its network stay with the operator, as in ADR 0021. The threat
   model has the entry (T8.24).
8. **Sharing is not availability.** One shared directory is one copy of each
   backup, and it is as available and as durable as the storage behind it.
   While it is away no node can take or restore a backup. Knotrel does not
   replicate it. The guide says so, and says to keep copies elsewhere.

## Alternatives considered

- **Fetch the backup from the node that holds it,** over the internal
  listener. It needs no shared storage, but any node could then read any
  tenant's backup files from every other node, with no recorded move to bind
  the request to, as a transfer has. It also does not help when the holder is
  lost, which is when a backup matters most. It can be added later, with its
  own ADR, if shared storage or a copy proves too inconvenient.
- **Write to object storage directly.** Deferred by ADR 0021, and it stays
  deferred. The next section says what it would take.
- **Send a graph's backups along when it moves.** A move would grow with the
  number of backups kept, and delay or fail for data that is not the graph.
- **Rely on `soft` mounts** to end operations on a hung server. They return
  errors for writes that may still happen, and the server would depend on a
  mount option it cannot check.
- **A lock file or a leader for backups.** Creating the directory already
  gives a name one owner, and a lock on shared storage fails with it.

## Could object storage be added later?

Yes, without a significant architectural change. Nothing is implemented now.

The server reaches backups only through one type,
`knotrel_storage::backup::BackupStorage`: list, find, take, materialize and
copy, by backup ID and never by path. That is where another kind of storage
would go. The routes, roles, tenant checks, cluster listing (by digest),
time limits and thread isolation above it would not change. Nor would the
format: a set is a few files, each written once from start to end and read the
same way, which is how objects are uploaded and downloaded, and its integrity
comes from its manifest.

What would change, inside or beside that type:

- **Claiming and publishing.** Today these are an exclusive directory creation
  and a rename, which object stores lack. An upload that succeeds only if the
  object does not exist does both jobs: one for the claim, one for the
  manifest. This is the main piece of work. Today's internal interface is that
  of a file system, so it needs one of a higher level (claim a set, write a
  file, publish, list, open, remove) with two implementations.
- **Cleaning up.** Uploads that a failed backup leaves behind.
- **A client.** `knotrel-storage` has no dependencies, and should keep none:
  the client would be a separate crate.
- **Configuration and credentials.** `KNOTREL_BACKUP_DIR` is a path. A location
  and credentials need settings of their own, and an entry in the threat model.

It needs its own ADR.

## Validation

- `backup::storage` (in `knotrel-storage`): a storage that hangs at every
  single file operation of a backup in turn; the graph's log is released each
  time, and no partial set is ever listed, then or after the late operation
  completes. Two writers with the same names against a reader.
- `backup::outage_tests` (in `knotrel-server`): hundreds of hanging requests,
  a backup and a replace, while graphs are read, written, created, moved and
  deleted.
- `backup::cluster_restore_tests` and `backup::discovery::tests`: restore and
  replace after a move from the previous owner's backup, shared and copied
  sets, and a node of an earlier release in the listing.
- `scripts/nfs-backup-check.sh`, run by the `backup-nfs` workflow: the same on
  a Linux NFS 4.2 server mounted twice with separate caches, one mount per
  node, with the server cut off during backups, restores and a replace.

On 2026-12-29 the NFS check passed on a GitHub Linux runner: with the server
cut off and 102 requests waiting for it, 40 writes to the two graphs being
backed up and replaced took 15 ms, and every request had ended after 4 s with
a stall limit of 2 s.

The NFS check runs both nodes and the server on one machine. It does not cover
a real network's delays, or other servers and file systems: a deployment
should run a backup, a move and a restore on its own storage first.

## Consequences

- #418 and #411 are met by either way of decision 1 or 5.
- The shared storage is a dependency of backups, never of serving graphs.
- If the directory is not mounted, a node may write to the empty mount point
  instead, so the guide says to make the mount point unwritable.
- A slow storage makes a backup hold its graph's log segments for longer, as a
  slow disk does. The stall limit bounds a storage that stops, not a slow one.
- A replace needs room on the node's disk for a second copy of the backup if
  the graph is written while it runs.
- A backup that ended with 503 because the storage stopped may still have been
  published by its last operation. It is then complete and valid.
