# ADR 0053: rebuilding the catalog on a new etcd, and releasing quarantined copies

Status: Accepted on 2026-12-29 for
[#343](https://github.com/knotrel/knotrel/issues/343) and
[#344](https://github.com/knotrel/knotrel/issues/344), for 1.9.0. The
maintainer accepted the three points under
[For the maintainer](#for-the-maintainer) as proposed. Part A (#343) and part B
(#344) are implemented.

Note of 2026-12-29 on decision 9: memory for the second copy is reserved
before anything is read. Free disk space is not measured, which would need a
new dependency of the server: the copy is written before anything is
published, and a disk that fills up removes it and answers that nothing was
created. The answer also reports `truncated_bytes`, the invalid bytes left out
at the end of the copy's log.

It amends:
- [ADR 0025](0025-etcd-control-plane.md): a data directory may move to another
  etcd cluster, by the procedure below only;
- [ADR 0026](0026-ownership-epochs-and-fencing.md) decision 5: a quarantined
  copy may return to service in two ways, both started by the operator;
- [ADR 0031](0031-owner-loss-and-catalog-cleanup.md): adds the release of a
  quarantined copy as a new graph.

Related: [ADR 0021](0021-backup-restore-and-format-upgrade.md) (restore),
[ADR 0037](0037-per-node-write-isolation.md) (control-plane layout 2),
[ADR 0045](0045-signed-handover-receipts.md) (who readers believe),
[ADR 0047](0047-operator-records-by-epoch.md) (operator records).

## Context

**A node is tied to one etcd cluster.** It records etcd's cluster ID at its
first join and never joins another. That protects data from a wrong endpoint
and from a wiped etcd. It also means that a cluster whose etcd is lost has one
way back: new data directories and backups. Every write after the last backup
is gone, although the nodes still hold it.

**A quarantined copy has no way back.** A node quarantines its copy of a graph
when the catalog has no entry for it, names another owner, or records an epoch
the copy does not know. The operator can list and delete such copies, nothing
else.

**The two problems meet.** After etcd is lost, or restored from an old
snapshot, the nodes' own copies are the only record of what the cluster held.
A rule that lets each node put its own graphs back, one at a time, is not safe,
because more than one node can hold a copy of the same graph:

1. n1 owns g at epoch 3 and is lost.
2. The operator starts n2 on a copy of n1's data directory, and n2 adopts g at
   epoch 4 and acknowledges writes.
3. n1 returns while etcd is down. Its directory still says that it owns g at
   epoch 3.
4. etcd is replaced by an empty cluster. If n1 joins first and puts g back,
   the cluster serves g without the writes n2 acknowledged, under the same
   `GraphId`.

ADR 0031 refuses exactly this outcome. No single node can detect it: the
decision needs every node's copies at once.

**When none of this is needed.** Replacing etcd's machines one member at a time
keeps etcd's cluster ID and its data. That stays the recommended way to move a
healthy etcd, and needs nothing from Knotrel.

## Decision

### Part A: rebuilding the catalog (#343)

1. **The catalog is rebuilt once, offline, from every node's inventory.** No
   node puts a graph back by itself. The procedure, with every node stopped:
   1. On each node, `knotrel-server cluster inventory --out <file>` writes what
      its data directory holds.
   2. The operator sets up the new etcd with the existing `init` and
      `provision`.
   3. `knotrel-server cluster rebuild-catalog --inventory <file>...` decides
      each graph's owner and writes the catalog.
   4. On each node, `knotrel-server cluster repin <etcd-cluster-id> --yes`
      ties the data directory to the new etcd.
   5. The nodes start and claim their graphs as after any restart.

   The new cluster uses control-plane layout 2. The nodes may come from either
   layout, since the inventory reads only their data directories.

2. **The inventory.**
   - It takes the data directory's lock, so it refuses while the server runs.
   - It changes no graph. It leaves a marker in the directory with which the
     server refuses to start until `repin`, or until `inventory --cancel`
     removes it. Otherwise a node restarted on the old etcd could acknowledge
     writes the rebuild does not know.
   - It records the node, the recorded etcd cluster ID and, for each copy:
     - the graph's identifier, tenant, kind and descriptive record;
     - its state: active, quarantined, deleting, or an unfinished move's copy;
     - the node and epoch of its newest recorded claim;
     - its last position, read by verifying the log or snapshot. A copy that
       does not verify is listed as unusable.
   - The file is readable by its owner only, and ends with its SHA-256.

3. **Which copy wins.** For each graph, `rebuild-catalog` chooses a copy by
   itself only when one copy meets all three conditions:
   - it is active, and its own node recorded its newest claim;
   - it is the only one at the highest recorded epoch;
   - no other copy of the graph has a higher position.

   Every other case is refused until the operator decides:

   | Case | What the operator does |
   | --- | --- |
   | Two copies at the highest epoch, or an older epoch with a higher position | Picks one with `--choose <graph>=<node>` |
   | The best copy is quarantined, has no recorded claim, or was recorded by another node | The same. With etcd rolled back, or a move cut short, it can be the newest copy, but its state may also mean that a newer one existed |
   | Only an unfinished move's copy is left | The same |
   | The best copy is being deleted | Leaves the graph out with `--leave-out <graph>`, or picks another copy |
   | The best copy does not verify | The same |

   A dry run lists all these graphs with their copies, and the choices can be
   given in a file. An older copy that is being deleted decides nothing: a node
   also deletes a copy after it hands the graph over.

   **Why both epoch and position.** A node records an epoch before it claims,
   so a failed claim leaves a copy with the highest epoch and older content.
   The position alone would be enough as long as every earlier owner had really
   stopped before a takeover, which Knotrel cannot check on another host. When
   the two disagree, the operator looks.

   **Evidence.** A random model of one graph on four nodes (writes, crashes,
   returns, moves, adoptions, failed claims, interrupted deletions) ran one
   million histories. The rule chose a copy by itself in 66 % of them, and never
   one without an acknowledged write. Choosing by epoch alone lost acknowledged
   writes in 9,274 of them. It is a check of the design, not of the
   implementation: [model](../design/adr-0053-rebuild/README.md).

4. **Every node must be accounted for.** The command takes the full list of
   nodes and one inventory from each.
   - A node that cannot give one is named with `--without <node>`. That needs
     `--accept-data-loss`, because the missing node may have held the newest
     copy of any graph, and no other inventory can show it.
   - The operator confirms that such a node is stopped for good. If it returns,
     it is still tied to the old etcd and cannot join.
   - A node whose data directory was lost and replaced counts as missing for
     what the old directory held. Its inventory cannot show that, so the
     operator must say so: the command asks for it, and the guide explains why.
   - Inventories that name different etcd cluster IDs are refused.

5. **What is written.** The tool refuses unless the new prefix holds only what
   `init` and `provision` wrote, or an unfinished rebuild of the same plan. It
   first writes `/knotrel/admin/rebuild`, marked unfinished: the plan's digest,
   the old etcd cluster ID, and each node's inventory digest. Nodes refuse to
   start on an unfinished rebuild. For each graph it then writes, in the owner's
   namespace, exactly what the layout upgrade writes for a graph: a creation
   mark and a record received at epoch 0, at the highest epoch in any
   inventory. The reader rule of ADR 0045 decision 2 is unchanged, and every
   later claim takes a higher epoch than any node recorded.
   - Tenant counts are computed from the graphs written.
   - It then reads the catalog back and compares its digest with the plan's,
     as the upgrade does.
   - Last, it marks the rebuild finished. After an interruption, running the
     same command again completes it.
   - `--dry-run` prints the full plan and writes nothing.

6. **Re-pinning is explicit and checked.** `repin` names the new etcd cluster
   ID, and refuses unless all of these hold:
   - the endpoints reach that cluster;
   - its rebuild is finished, and names the etcd cluster ID recorded in this directory;
   - the record lists this node, with the digest of the inventory the
     directory gives now.

   One publication of the local catalog then records the new ID, sets the
   winning copies active at the catalog's epoch, and quarantines the others.
   A crash leaves the directory either before or after the change. Nothing is
   deleted. There is no setting to leave behind, and a wrong endpoint, an empty
   etcd or another cluster's etcd is refused as today.

7. **What a rebuild cannot recover.** The guide states it:
   - a graph deleted while the node holding its copy was away comes back,
     because the deletion was recorded only in the old etcd. The plan lists
     every graph, and `--leave-out <graph>` excludes one;
   - graphs with no files (`standalone`, and `source_managed` without
     persistence) are created again by their users;
   - creation idempotency keys are lost: a creation retried across the rebuild
     can create a second graph;
   - moves in progress end, and the operator starts them again.

8. **A restored etcd snapshot is treated as a lost etcd.** It rolls ownership
   back, whether or not its cluster ID changed. The guide says to rebuild on a
   new etcd instead of starting nodes on the restored one.

### Part B: releasing a quarantined copy (#344)

9. **A quarantined copy is released as a new graph.**
   `POST /v1/cluster/copies/{graph_id}/release`, sent to the node that keeps
   the copy, creates a graph with a new `GraphId` from its content, as a
   restore from a backup does (ADR 0021 decision 5). It needs the
   `cluster-admin` role, like the other routes on copies.
   - The new graph has the copy's tenant and descriptive record, counts
     against the tenant's quota, and is owned by this node.
   - The whole copy is verified before anything is written. A copy that does
     not verify is refused.
   - The copy stays quarantined and unchanged. The operator deletes it
     afterwards with the existing route. The release therefore needs disk and
     memory for a second copy, checked first.
   - The answer gives the new identifier, and the copy's position, node and
     epoch, so that the operator can tell what content came back.
   - A `source_managed` graph is not ready until its feeder's next barrier.
   - It takes an idempotency key, like a creation, and writes an audit event.

10. **A release never keeps the old identifier.** Only the rebuild of part A
    returns a graph under its own `GraphId`, because only the rebuild compares
    every copy. In a cluster whose catalog is intact, a missing entry means
    that the graph was deleted, and any other quarantine means that a newer
    owner exists. In both cases the old identifier must not come back with old
    content.

## Alternatives considered

- **Each node reconciles itself against the new catalog** (the first sketch in
  #343). With an empty etcd every graph would be quarantined, and releasing
  them one by one leads to the lost writes shown in the context. Rejected.
- **Release under the same identifier when the catalog has no entry** (the
  first sketch in #344). The missing entry may be a deletion, and an older copy
  may be released before a newer one is found. On layout 2 the deletion mark
  also forbids reusing the identifier. Rejected.
- **A startup setting for the re-pin.** It would stay in the configuration and
  apply again to a later mistake. Rejected in favour of a command.
- **Rebuild online, with nodes proposing their graphs.** It needs a rule for
  how long to wait for a node that has not come back. With etcd lost, created
  graphs are not served anyway, so being offline costs little. Rejected.
- **Turn the copy into the new graph in place, without a second copy.** It
  saves disk space but destroys the only evidence if the operator chose the
  wrong copy. It can be added later. Rejected for now.

## Consequences

- Losing etcd no longer means losing the writes made since the last backup, as
  long as the nodes' disks survive. Backups remain necessary for lost disks.
- The rebuild takes an outage of created graphs for as long as it takes to
  verify every node's data, which grows with the size of the data.
- A compromised node can lie in its inventory and claim any graph. The operator
  must leave such a node out. This is a new residual for the threat model
  (T8.11), like the trust the layout upgrade places in the operator.
- Three new operator commands and one new route, all Experimental. No change
  to the storage format or to the reader rules.

**Verification required before release:**
- the choice of copy, on a model: random histories of moves, adoptions, failed
  claims, partitions and restarts, ending with etcd lost, now against the
  implemented rule. With every node's inventory, no graph chosen automatically
  may lack an acknowledged write;
- the scenario of the context, as a permanent regression test;
- a crash at each step of `inventory`, `rebuild-catalog` and `repin`, followed
  by the same command again;
- on a real etcd: rebuild from an empty cluster and from a rolled-back
  snapshot, and refusal of a wrong cluster ID, a changed directory and a
  missing node;
- release of a durable and of a `source_managed` copy, with a corrupt copy, a
  full disk, a full tenant quota and a retried request.

## For the maintainer

1. **Rebuild with all nodes stopped, from all inventories** (decisions 1 to 4),
   instead of a re-pin of each node on its own.
2. **A release always gives a new identifier** (decisions 9 and 10). This is
   stricter than the sketch in #344.
3. **A node that cannot give an inventory** may be left out only with the
   explicit consent to lose data (decision 4).
