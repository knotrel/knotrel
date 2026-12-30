# ADR 0056: replicated commits under the writer's turn

Status: Accepted on 2026-12-29 for
[#162](https://github.com/knotrel/knotrel/issues/162), milestone 1.9.0
([#508](https://github.com/knotrel/knotrel/pull/508)). The maintainer approved
it with option (a) for Q1 and Q2. Implemented for 1.9.0, in the steps below.

It amends four accepted decisions on replication, none of them implemented at
the time:

- [ADR 0038](0038-per-graph-replication-protocol.md) decisions 3, 5 and 6, and
  INV-1 and INV-5;
- [ADR 0039](0039-replication-acknowledgement-levels.md) decisions 2 and 4;
- [ADR 0041](0041-replica-lifecycle-and-placement.md) decisions 3, 4 and 7;
- [ADR 0042](0042-promotion-and-fencing.md) decisions 1 and 3.

Everything else in them stands: the protocol, the two levels, `min_in_sync`,
the limits, promotion and fencing.

## Context

The replication ADRs were accepted on 2026-12-17, when a durable commit held
the graph's write lock from the first change to the end of the sync. ADR 0039
keeps that lock until the replicas confirm, and ADR 0038 uses it to add a
replica safely.

[ADR 0049](0049-reads-during-a-durable-commit.md) has since changed the commit.
One writer at a time has the graph's *turn*. It plans a group of batches,
appends and syncs their records with no lock held, and only then changes the
graph. Queries run meanwhile. ADR 0049 left the consequences for replication
to a separate ADR, which is this one.

Going through the accepted text for the implementation also showed two gaps,
which decisions 4 and 5 close:

- **A member that lost its disk.** It is still listed in `in_sync` while it
  copies the graph again. If the leader fails then, the promotion rule accepts
  it with an incomplete copy, and acknowledged writes are lost.
- **What a new leader may show.** Its log can end with records that it does not
  know to be committed. ADR 0042 says when they become visible, but not what
  reads answer until then.

## Decision

1. **A replicated group changes the graph only after its commit.** The writer
   with the turn:
   1. plans the group under the shared lock, after checking the ownership fence
      and, at level `leader`, the lag limits;
   2. appends the records and syncs its own log, with no lock held;
   3. waits, with no lock held, until the graph's level commits them (INV-1).
      At level `leader` that is at once;
   4. confirms that its lease is still valid, takes the exclusive lock and
      applies the group;
   5. delivers the answers.

   Queries read the last committed state during steps 2 and 3, so they wait
   neither for a disk nor for the network. ADR 0039 decision 2 stands (commit,
   then visible, then answered) without holding the write lock.

2. **While a commit is blocked, reads continue.** This replaces the first two
   points of ADR 0039 decision 4 for a planned group. The graph holds no
   uncommitted change, so:
   - reads answer from the last committed state;
   - new writes, and queued writes not planned yet, get 503
     `replication_unavailable`. They changed nothing;
   - the writes of the waiting group get 503 `commit_unconfirmed` at their
     deadline. Their outcome is unknown until the commit completes or another
     leader decides.

   The wait ends with the commit, the loss of the claim, or a shutdown.

3. **Batches that cannot be planned keep the rule of ADR 0039.** These are
   batches with a lifecycle command, or with both a mutation and a query
   (ADR 0049 decision 4). They change the graph before their record is
   written, so they hold the exclusive lock until the commit, and queries wait
   for the replicas during that time. If such a commit is blocked, reads get
   503 `replication_unavailable` too. (Q1)

4. **Changes of the in-sync set are ordered with commits, not with the turn.**
   This replaces the use of the write lock in ADR 0038 decision 6 and INV-5.
   A leader keeps, per graph, the confirmed set, the nodes it also waits for,
   and each node's reported position, under one short lock of its own.
   - **Commit:** in one step under that lock, check that every node waited for
     has reported the position, and that the confirmed set has `min_in_sync`
     members.
   - **Adding a member:** in one step under the same lock, check that its
     reported position is at or beyond the commit position, and start waiting
     for it. Then send the transaction. The leader keeps waiting for the node
     until it knows the outcome.
   - **Removing a member:** the leader stops waiting for it only once the
     removal is confirmed, as today.

   No commit has to stop while etcd answers. A blocked commit, whose writer
   has the turn, can also be completed by adding a member back.

   **A node without a complete copy is never a member.** The leader gives a
   new copy (`snapshot_needed` and the checkpoint) only to a node that is not
   in `in_sync`. If the node is a member, the leader removes it first and waits
   for the confirmation. The node is added back like any other, once it has
   caught up. A node added to `replicas` always starts from a new copy, never
   from files left by an earlier membership.

5. **A new leader serves only what it knows to be committed.** This applies to
   a promoted replica, and to an owner that claims its graph again after a
   restart or a lost lease.
   - A replica applies records only up to the commit position it has learned,
     also when it restarts and recovers from disk.
   - If the new leader's log ends exactly at the commit position it had
     learned, nothing is in doubt: it serves reads at once.
   - Otherwise it serves neither reads nor writes, with 503
     `replication_unavailable`, until its whole log is committed again in the
     new epoch: at level `in_sync` with `min_in_sync` members, at level
     `leader` at once.

   Neither shortcut is safe. Answering at the position it knows can hide a
   write that the old leader acknowledged; answering from its whole log can
   show a write that a later leader does not have.

   To keep the doubt short, a leader answers a waiting fetch also when only the
   commit position has moved. After a quiet moment, every replica knows it.

   **The cost, with two copies.** When the leader of a busy graph is lost, the
   promoted replica may have to wait for a new replica to copy the graph before
   it serves reads. With three copies the other replica is enough. An operator
   who prefers to serve from the only copy left disables replication on the
   graph, an explicit and audited choice (ADR 0039 decision 6).

6. **The log knows the epoch where it starts.** ADR 0038 decision 3 puts the
   epoch in each record. A log that starts at a checkpoint has no record at its
   first position, so a replica that has just copied the checkpoint could not
   answer `from_epoch`. In the new segment format, the header therefore also
   holds the epoch of the record at the segment's base.
   - Records written before replication was enabled count as epoch 0.
   - A log that has started to carry epochs goes on carrying them after
     replication is disabled.

7. **Whole-graph replacements need replication off.** A bulk import (ADR 0048)
   and a replace from a backup (ADR 0021) publish a checkpoint, with no log
   records to send. On a graph with `replicas` above 0 they are refused with
   409, and nothing changes. The operator loads the graph first and enables
   replication afterwards; the replicas then copy the checkpoint. (Q2)

8. **Replication needs control-plane layout 2.** Layout 2 shipped in 1.8.0, so
   ADR 0038 decision 9 leaves only that case. On layout 1, enabling
   replication is refused with 409. `/knotrel/replicas/<graph>` is never
   written.

9. **Rebuilding a catalog (ADR 0053) keeps replicas out of the choice.**
   - The inventory reports a replica copy as such. It never wins by itself,
     but the operator can choose it, for example when the leader's disk is
     lost.
   - Its position still counts: a replica ahead of the chosen copy sends the
     graph to the operator.
   - A rebuilt graph has no replicas until replication is enabled again.

## Evidence

An exhaustive [model](../design/adr-0056-replicated-commit/README.md) of
decisions 1, 4 and 5 visits every state of three nodes within its bounds: up to
three records, four epochs and two lost disks. It includes lost leaders,
restarts, etcd transactions with an unknown outcome, returning leaders and new
copies. With the rules above, no history loses or replaces something that a
client was shown. Without any one of five rules, it finds a history that does.
One of them is the lost disk described in Context.

It is a check of the design, not of the code, and it does not cover clocks,
level `leader` or a compromised node. The checker of ADR 0038 remains a
condition for release.

## Consequences

- **Reads of a replicated graph no longer pay for replication,** except behind
  the batches of decision 3.
- **Writes pay as in ADR 0039:** one network round trip and one remote sync
  per group.
- **A blocked commit keeps threads.** Each waiting write holds its worker
  thread until its deadline, and the writer with the turn until the wait ends.
  The existing limits on pending jobs bound them; the implementation tests it.
- **A difference between plan and apply** fails the graph on the leader, and
  each replica meets the same record. This is the risk accepted with ADR 0049,
  on more nodes.
- **API.** `replication_unavailable` covers one more case, a new leader that
  does not serve yet. The refusals of decisions 7 and 8 have their own codes.

## Implementation order

Each step is one pull request with its tests. Replication cannot be enabled
until step 5, so the earlier ones change nothing for users.

1. Storage: the segment format with epochs, truncation of a replica's log and
   the quarantine file.
2. The commit rule and the replica's rules as code without network or disk,
   with the deterministic simulation and the history checker of ADR 0038.
3. Control plane: the replica-set field, the capability gate and the promotion
   transaction.
4. The fetch route, the copy of a new replica, and the replicated commit.
5. The `replication` setting, placement, budgets, retention, lag limits,
   metrics and audit events.
6. Manual promotion, the return of an old leader, planned switchover and
   drains.
7. The tests with real processes and faults, the guides, and the plan of the
   measurements in knotrel-benchmarks.

## Notes from the implementation

Added on 2026-12-30 with step 2. The decisions stand; these points make
decision 4 and INV-5 of ADR 0038 precise. They come from a simulation of the
code (`replication/simulation.rs` in `knotrel-server`), which runs seeded
histories with lost, late and repeated messages, late etcd transactions,
crashes and lost disks. Without the first point, a replica was asked to give up
committed records; without the second, an acknowledged write was lost; without
the third, a copy never caught up.

- **When the outcome of a change is known.** INV-5 lets the leader stop waiting
  for a joining node once it has read the record again. That is not enough: a
  transaction without an answer can still apply after the read. The leader
  goes on waiting until it reads the record at a newer revision than the one
  the transaction compares, because only then can it no longer apply. Until
  then it sends the same transaction again.
- **Which copy a confirmation is about.** A node that loses its disk may have
  sent confirmations that arrive afterwards. Each copy therefore has a random
  identifier, stored with it and sent with every fetch. Once a leader has
  allowed a new copy, only that copy's confirmations count.
- **A copy the leader does not know.** Its fetches are answered with
  `snapshot_needed`, and the node starts a new copy.
- **The epochs in a fetch.** A fetch carries the epoch history of the replica's
  log instead of the last epoch alone, so the leader finds the exact point
  where two logs part in one answer.

Added on 2026-12-30 with step 3, the control plane:

- **Claims and the in-sync set.** An owner that claims its graph again keeps
  the set: each member still has every committed record. A node that adopts the
  graph (ADR 0042 decision 9) starts as the only member, like a promoted one,
  and the lost owner is not listed as a replica.
- **What the operator's record allows.** The promotion's record states whether
  data loss is accepted, and the candidate's transaction checks it. A promotion
  record does not allow an adoption, which may ignore an open cutover because
  its record proves the exclusion of the old owner (ADR 0051); nor the reverse.
- **Moves.** A replicated graph refuses an ordinary move, and replication
  cannot start during one. The switchover of ADR 0042 decision 4 comes with
  step 6.
- **Back to layout 1.** The rollback of the layout upgrade refuses while a graph
  is replicated. It now checks this, and the other operations in flight, before
  it takes the nodes' write roles away, so the nodes can start again and finish
  them.
- **Capability gate.** The check is in place, but no node states a protocol
  version until step 4 serves the fetch route.

Added on 2026-12-30 with the first half of step 4, the replicated commit:

- **The lease at the commit.** A commit may outlive the lease under which its
  group was planned. Before the group is applied, the leader checks its claim
  again: the same epoch with a renewed deadline is enough, because no other
  node can have led in between. If the deadline has passed and the epoch is the
  same, it waits for the renewal.
- **A wait that ends without a commit fails the graph on this node.** Its log
  holds records whose outcome only a later leader decides, so nothing is served
  until the graph is recovered.
- **Reads behind a blocked commit of decision 3** are refused when they arrive.
  Those that already wait for the lock wait until the commit or their own
  deadline.
- **Epochs after replication ends.** New records go on carrying the newest
  epoch in the log.

Added on 2026-12-30 with the copy of a replica, the second part of step 4:

- **The mark of a replica copy is a file, not a catalog field.** ADR 0041
  decision 3 marks the copy in the local catalog, with a new catalog format
  version. Instead, the copy has a directory of its own with a `REPLICA` mark,
  as a migration copy has. The local catalog does not list it, so no release
  can load it as a graph, and no format upgrade is needed. The mark holds the
  graph and the copy's identifier. The epoch and the leader are read from the
  cluster catalog, because a stored value could be out of date.
- **The leader sends the epoch at the checkpoint with it.** The new copy's log
  is empty, and without that epoch it would have nothing in common with the
  leader's log.
- **A replica takes its own checkpoints,** at the position it has applied. They
  hold committed records only, so they are also what a restarted replica knows
  to be committed.

Added on 2026-12-30 with the network between the copies, the third part of
step 4:

- **What a fetch is checked against.** ADR 0038 decision 8 checks every fetch.
  A fetch also confirms a commit, so its checks read no etcd: the leader knows
  the replicas, which it alone writes, and its own claim and lease. The
  registrations that the certificate is checked against are at most one second
  old. A node removed from `replicas` is refused at once; a node whose
  registration ended is refused within a second.
- **A member that lost its copy.** Its request for a new one is refused while
  it is in the in-sync set. What the lost copy had confirmed no longer counts
  from then on, or the node could be added again without its records. The
  leader commits nothing more until it has removed the node.
- **What the log keeps.** The leader's log keeps the records after each
  replica's last confirmed position. The limit of step 5 bounds it.
- **Copies of a graph that the catalog does not have.** A node deletes its copy
  when it sees that it is no longer a replica, or that the graph is deleted. If
  a graph is not in the catalog when the node starts, it keeps the copy and
  logs a warning: after a lost catalog it may be the last one.

Added on 2026-12-30 with the changes of the in-sync set, the last part of
step 4:

- **When a member lags.** A member has caught up when a fetch confirms
  everything the leader had synced at that fetch or at the one before. Under
  constant writes it never has the newest record when it asks. A member that
  has not caught up for 5 s is removed. Time in which the leader had no valid
  lease does not count, because it refused the fetches itself.
- **When a replica joins.** It must have caught up within the same 5 s, not
  only have confirmed the commit position. Otherwise a node that is down would
  be added again whenever the log does not grow. At level `leader` having caught
  up is enough (corrected on 2026-12-31): everything the leader syncs is
  committed at once, so under constant writes a replica never has confirmed the
  commit position when the leader looks, and it joined only by chance. No commit
  counts on a member at that level, and a promotion asks for consent to lose
  writes in any case.
- **From the claim to the first answer.** A graph with replicas is withheld
  before its owner claims it, and answers 503 `replication_unavailable` until
  its commits go through the replicas and its whole log is committed. After a
  restart the leader knows only that its newest checkpoint is committed. After
  a lost and renewed lease it still knows its commit position.
- **The answer at the deadline.** A waiting write is answered
  `commit_unconfirmed` at nine tenths of the request timeout, because the
  timeout itself cannot say why. Feeder batches still get the general answer of
  the timeout, and their feeder reads the stored position in both cases.
- **A shutdown** ends the wait of a commit only when the in-sync set has been
  too small for 5 s. Until then a replica may still confirm it.
- **Capability gate.** Nodes now state version 1 of the protocol.

Added on 2026-12-30 with step 6, the manual promotion:

- **Who receives the request.** ADR 0042 decision 2 lets any node receive it.
  Under layout 2 the request is the operator's record, which no node can write.
  So the operator tool writes the record (`cluster assign-promotion`), and the
  request goes to the candidate itself, as an adoption does. Another node
  refuses it and names the candidate.
- **The copy is opened before the claim.** The candidate makes a graph from
  links to the copy's files, and only then claims. A copy that cannot be opened
  leaves the graph to another candidate.
- **The recorded epoch.** The local catalog does not list a replica copy, so the
  next epoch is recorded in a file next to it. A node that crashes after the
  claim finds that file, and finishes the promotion when it starts.
- **An old leader that returns** links the graph's files into a replica copy. The
  graph stays in the local catalog, quarantined, until the new leader answers
  that the logs agree or where they part. If the old leader's checkpoint is
  after that point, the quarantined graph stays and the replica takes a new
  copy.
- **A replica ahead of the new leader** (ADR 0038 decision 7) stops at level
  `in_sync`, as decided. At level `leader`, where a promotion may lose writes, it
  keeps its files in a directory of their own and takes a new copy. After a
  promotion that accepted data loss at `in_sync`, the catalog does not say so,
  and such a replica stops too.
- **Set-aside records** move out of the replica copy, which a new copy may
  replace, and `GET /v1/cluster/copies` lists them. It also lists the replicas
  that were kept whole, and those of graphs that the catalog did not have when
  the node started. The operator deletes them.
- **A graph that a commit failed** (step 4) is read again from its files when the
  node has the claim back, as after a restart. If the log itself failed, only a
  restart recovers it (ADR 0019 decision 5).
- **A leader lost during a switchover's cutover** blocks a promotion, as ADR 0042
  decision 1 says. The graph waits for that node, or for an adoption of its disk
  after its exclusion (ADR 0051).
- **A planned switchover** (ADR 0042 decision 4) is a move whose destination is
  a member of the in-sync set. The destination opens the graph from its replica
  before the commit, not after it: whatever can fail does so while the leader
  can still resume. The write stop therefore includes reading the graph, which
  the cutover bound limits, and a large graph needs a higher bound. Taking over
  the state that the replica has in memory would avoid that.
- **After a switchover** the new leader is alone in the in-sync set, as after a
  promotion, and the others join again. The set of replicas cannot change during
  one.
- **Replicas on a drained node** (ADR 0041 decision 9). The replica set names
  the nodes that leave, and each is written together with its replacement. They
  do not count as replicas of the graph, so any later leader knows how many the
  operator asked for. They are removed once every other replica is in sync.
- **A move to a node without a replica** is refused. ADR 0041 adds the replica
  first; this is not implemented.

## Alternatives considered

- **Keep the write lock until the replicas confirm,** as accepted. Every query
  of the graph would wait for the network, and a blocked commit would block
  reads. Rejected: it gives up what ADR 0049 gained.
- **Hold the turn while a member is added.** It is safe, but commits stop
  during an etcd transaction, and a blocked commit already has the turn.
  Rejected.
- **Apply first and withhold the answers.** The graph would hold changes that
  may never commit, and engines have no undo. Rejected, as in ADR 0049.
- **Send a replaced graph to the replicas as a new checkpoint** (decision 7).
  The replicas would have to change copy together with the leader, a second
  commit protocol. It can come later if it is needed.

## Decided questions

Decided by the maintainer on 2026-12-29, both option (a).

- **Q1. Batches that cannot be planned, on a replicated graph.**
  - (a) Accept them and hold the lock until the commit (decision 3).
    *Chosen:* every write keeps working, and only these batches slow down
    reads.
  - (b) Refuse them. One commit path to test, but graphs with lifecycle could
    not be replicated in practice.
  - (c) Extend the planner to them first. The best result for reads, and more
    work before replication starts. It can follow (a) without changing the
    contract.
- **Q2. Bulk import and replace on a replicated graph.**
  - (a) Refuse them while replication is on (decision 7). *Chosen.*
  - (b) Disable and enable replication automatically around them. More
    convenient, but the graph silently has one copy meanwhile.
