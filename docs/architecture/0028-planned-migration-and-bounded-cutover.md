# ADR 0028: planned migration with a bounded write cutover

Status: Accepted on 2026-12-05 (knotrel/knotrel#292). The maintainer
approved, on 2026-12-05, a default cutover bound of 5 s, configurable (Q7).
The same decision defines when the bound starts, what clients observe, and
that the expiry alone never assigns the graph to another node. Issue:
[#161](https://github.com/knotrel/knotrel/issues/161). Amended on 2026-12-08
(decision 6): after a commit the source deletes its copy instead of keeping
it for the operator. Amended again on 2026-12-08 (decision 6): the source
deletes its copy only once the destination claimed the graph, and a
destination that cannot hold the graph refuses the move before the
cutover. The maintainer approved decision 6 as amended on 2026-12-09:
the source deletes its copy only after it has verified that the new owner
claimed the graph for that migration, and keeps the copy quarantined
whenever that outcome is uncertain.

Related: [ADR 0024](0024-whole-graph-distribution.md) (movable graphs),
[ADR 0026](0026-ownership-epochs-and-fencing.md) (fencing),
[ADR 0027](0027-owner-routing-and-no-effect-answers.md) (answers),
[ADR 0029](0029-migration-transport-trust-boundary.md) (transport),
[ADR 0016](0016-authority-snapshots-and-restore.md),
[ADR 0019](0019-durable-writes.md),
[ADR 0021](0021-backup-restore-and-format-upgrade.md).

## Context

An operator moves a movable graph
([ADR 0024](0024-whole-graph-distribution.md) decision 4) from its owner,
the source, to another node, the destination. The move must keep the
graph's identity and cursors. It must transfer every confirmed commit, and
it may suspend writes only briefly. A crash of either node, or a lost
control plane, must never leave two owners or lose a confirmed write.

## Decision

1. **The destination coordinates the move.** The migration record lives in
   the control plane: graph, source, destination, epoch e, state, and once
   known the final commit position P. Every change of the record is a
   transaction on its revision. Any node can resolve a stale record after a
   crash.
2. **Copy while the source serves.** For a durable graph, the destination
   copies the newest published checkpoint, then streams the later log
   records. The copy is marked as a migration copy until the destination
   claims it, and a migration copy is never adopted
   ([ADR 0031](0031-owner-loss-and-catalog-cleanup.md)). The checkpoint carries the idempotency window (ADR 0019
   decision 7), and the log carries the later keys. The source holds back
   truncation of the segments still being streamed. That hold is not
   persisted, so a source restart during the copy aborts the move, and a
   destination that finds a gap in the stream copies again from a newer
   checkpoint.
3. **Cutover.** The source:
   - stops admitting writes (503 `graph_moving`). For a `source_managed`
     graph that includes imports, events and gaps. Feeder sessions and
     heartbeats keep being served, so a feeder's lease does not expire
     during the cutover;
   - lets admitted writes finish;
   - records P in the migration record, which moves the record to
     `cutover`.

   For a durable graph, P is the final commit position. For a
   `source_managed` graph it is a snapshot taken at that point, so
   `generation`, `state_version`, `applied_source_position` and the
   delivery state carry over unchanged. A `source_managed` graph that is
   uninitialized or desynchronized has no such snapshot, and its move is
   refused. The destination reaches P, syncs and publishes its copy up to P
   with its idempotency window, then commits.
4. **Commit and abort exclude each other.** Each is one transaction on the
   migration record's revision:
   - **Commit** requires the record in `cutover` with P, and the catalog
     epoch still e. It sets the owner to the destination and the record to
     `committed`.
   - **Abort** requires the record not `committed`. It sets the record to
     `aborted`.

   Only one of them can succeed. The source keeps its claim during the
   cutover. It releases the claim only after reading `committed`, and it
   resumes writes only after reading `aborted`. Losing contact with the
   control plane is neither. The destination then claims epoch e + 1 as in
   decision 3 of [ADR 0026](0026-ownership-epochs-and-fencing.md), once the
   source's claim is gone. Until then it answers 503 `graph_moving`.
5. **The cutover bound (Q7).** It defaults to 5 s and is an Experimental
   setting. It starts when the source stops admitting writes. During the
   cutover, writes receive 503 `graph_moving` with `Retry-After`, and reads
   keep being served while the source holds its claim. Once the bound has
   passed, any node, the source included, may try to abort:
   - **The abort succeeds.** The source, which is the confirmed owner,
     resumes writes under epoch e. Clients retrying are served by it. The
     destination deletes its copy.
   - **The commit already succeeded.** The move completes.
   - **The outcome is uncertain**, for example because the control plane is
     unreachable. Writes stay suspended, and clients keep receiving 503
     `graph_moving`, until a reconciliation reads the record.

   The bound limits the planned suspension. Only an uncertain ownership
   extends it, and the expiry never assigns the graph to another node by
   itself.
6. **Crashes.** A source or destination crash before the commit leads to an
   abort, and the destination deletes its copy, or the operator does if the
   destination does not return. The source recovers from its own log, which holds everything up to
   P, and beyond it after the abort. After the commit, the destination is the owner and recovers
   from its own log. The source's copy is quarantined
   ([ADR 0026](0026-ownership-epochs-and-fencing.md) decision 5) as soon as
   it learns the commit, so it is never served again. It is deleted once
   the destination claimed the graph at e + 1, which the destination does
   only after it installed its own copy: until then the source's copy is
   the safety net, and a destination that cannot install yet keeps its own
   copy and tries again. A source that restarts while the record still
   holds the commit deletes its copy too, quarantined or not, after the
   same claim. When the record is gone, the source cannot tell a commit
   from any other change of owner, so its copy stays quarantined until the
   operator removes it; so does it when the graph is deleted before the
   claim. While the source cannot read the claim, it keeps its copy and
   reads again. A destination that cannot hold one more graph of the tenant
   refuses the move before it starts, so the source never stops its writes
   for a move that cannot complete. Otherwise it reserves the graph's place
   before the move starts and keeps it until the graph is installed or the
   move ends without a commit, so no other graph of the tenant takes it
   meanwhile.
7. **What changes for a feeder.** Its next request to the old owner gets
   421. On the new owner it gets 409 `stale_instance_id`, because instance
   IDs belong to processes. It opens a session, resumes after
   `applied_source_position` and sends a barrier, as after a 1.4 restart.
   Until that barrier, the graph's sync status on the new owner is not
   `ready`, as for a restored snapshot.

## Alternatives considered

- **Move by backup and restore.** A restore takes a new identity by default
  (ADR 0021), and its write stop lasts for the whole backup. Rejected.
- **Guard the commit on the epoch only.** An abort does not change the
  epoch, so a late commit could succeed after the source resumed, and
  writes confirmed after P would be lost. Rejected in favour of decision 4.
- **Only the destination may abort.** If it crashed, the source would stay
  suspended. Rejected: any node may abort once the bound has passed.
- **Assign the graph to the destination when the bound expires.** Ownership
  could then change while the source may still commit. Rejected.

## Consequences

- Migration overhead, the length of the cutover and the maximum number of
  safely resident graphs per node are cells of the v1.5.0 qualification
  [#189](https://github.com/knotrel/knotrel/issues/189). Their criteria are
  declared before collection.
- Log retention gains a hold for segments that are being streamed
  ([#297](https://github.com/knotrel/knotrel/issues/297)).
- The fault-injection tests cover a crash at every step, an abort that races
  a commit, a bound that expires while the control plane is unreachable,
  and a lease lost before and after P (test plan on #161).
