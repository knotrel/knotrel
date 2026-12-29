# ADR 0054: one backup directory shared by the nodes of a cluster

Status: Proposed on 2026-12-29 for
[#411](https://github.com/knotrel/knotrel/issues/411) and
[#418](https://github.com/knotrel/knotrel/issues/418), milestone 1.9.0.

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
and a restore verifies every file before it writes anything. A test with two
nodes sharing a directory passes without any change to the server: after a
move, the new owner lists, restores and replaces from the backup the old
owner took.

## Decision

1. **The nodes of a cluster may share one backup directory.** The operator
   mounts the same directory on every node and names it in each node's
   `KNOTREL_BACKUP_DIR`. There is no new setting and no new layout. Every node
   then lists, restores and replaces from every backup, under the same roles
   and tenant checks as today. Separate directories stay supported.
2. **What the file system must provide.** Creating a directory and renaming a
   file are atomic and seen by every node, a synced file survives a crash, and
   a file closed on one node is read whole on another. A file system without
   atomic renames, such as an object store mounted as a directory, is not
   supported: copy finished sets to it instead, as ADR 0021 decision 3 says.
3. **A backup is listed once.** `GET /v1/backups?scope=cluster` lists the same
   set found on several nodes as one entry. `node` names one of them, the
   answering node when it has the set, and the new field `nodes` names all.
   Two sets are the same when their manifests have the same SHA-256 digest;
   sets that share a name but not a manifest stay separate entries.
4. **Without a shared directory, restoring elsewhere is an operator step.**
   The guide describes it: copy the set, under a temporary name outside the
   backup directory's sets, to the target node, rename it to its identifier,
   then send the restore or the replace. Nodes do not send each other backup
   files.
5. **Retention, encryption and access stay with the operator,** as in ADR 0021.
   A node that can write the shared directory can read, change or delete every
   backup in it, those of other nodes included. The threat model says so, and
   recommends copies outside the cluster's reach.

## Alternatives considered

- **Fetch the backup from the node that holds it,** over the internal
  listener. It needs no shared storage, but any node could then read any
  tenant's backup files from every other node, with no recorded move to bind
  the request to, as a transfer has. It also does not help when the holder is
  lost, which is when a backup matters most. It can be added later, with its
  own ADR, if shared storage or a copy proves too inconvenient.
- **Write to object storage directly.** It needs credentials, a client library
  and another publication protocol. ADR 0021 deferred it; it stays deferred.
- **Send a graph's backups along when it moves.** A move would grow with the
  number of backups kept, and delay or fail for data that is not the graph.

## Consequences

- #418 and #411 need little code: the merge of decision 3, tests and guides.
- The shared storage becomes a dependency of backups, never of serving graphs.
  If it is not mounted, a node may write to the empty mount point instead, so
  the guide says to make the mount point unwritable.
- Tests: list, restore and replace after a move from the previous owner's
  backup, a name used twice from two nodes, the merged listing with shared and
  copied sets, and a node of an earlier release in the listing.
