# ADR 0042: promotion of a replica and fencing of the old leader

Status: Accepted on 2026-12-17 (knotrel/knotrel#415). The maintainer
chose option A for Q1 to Q6, and asked for three things:
- an explanation of how automatic failover is authorized under #409, as
  opposed to a manual promotion (decision 6);
- explicit consent, and an audit event, for every promotion that may lose
  data (decision 8);
- option B of Q7 (a leader-written liveness key on which fencing depends)
  to be designed with #409 and #412. That design is a separate decision,
  [ADR 0043](0043-leader-liveness-key-for-fencing.md). It is approved as a
  design to evaluate in the #409 model, not for implementation. Until that
  evaluation ends, option A of Q7 (decision 7) is the state.

On 2026-12-18 the maintainer approved
[ADR 0045](0045-signed-handover-receipts.md), which replaces ADR 0037
decision 4. Decision 6 follows it: readers justify a manually promoted
record by the operator record alone, and the justification of automatic
failover under #409 is open, to be decided before #412 ([#428](https://github.com/knotrel/knotrel/issues/428)).
On the same day the maintainer approved
[ADR 0047](0047-operator-records-by-epoch.md) ([#435](https://github.com/knotrel/knotrel/pull/435)), which
keys operator records by graph and epoch. Decision 6 writes the manual
promotion's record under it.

Issue:
[#403](https://github.com/knotrel/knotrel/issues/403), design for
[#162](https://github.com/knotrel/knotrel/issues/162) (manual promotion,
1.9.0) and [#412](https://github.com/knotrel/knotrel/issues/412) (automatic
failover, 1.10.0). Manual promotion is implemented for 1.9.0, as amended by
ADR 0056. Automatic failover is not implemented.

Amended on 2026-12-29 by
[ADR 0056](0056-replicated-commits-and-the-turn.md): what a new leader may serve before its log is committed again
(decisions 1 and 3).

Note of 2026-12-31: a node whose internal listener is not open refuses a
promotion before it changes anything, because no replica could follow the graph
there (approved by the maintainer; #162).

Related: [ADR 0038](0038-per-graph-replication-protocol.md) (protocol),
[ADR 0039](0039-replication-acknowledgement-levels.md) (RPO and RTO),
[ADR 0040](0040-read-consistency-from-replicas.md) (reads),
[ADR 0041](0041-replica-lifecycle-and-placement.md) (lifecycle),
[ADR 0026](0026-ownership-epochs-and-fencing.md) (handover invariant,
claims, deadlines), [ADR 0027](0027-owner-routing-and-no-effect-answers.md)
(answers), [ADR 0028](0028-planned-migration-and-bounded-cutover.md)
(migration), [ADR 0031](0031-owner-loss-and-catalog-cleanup.md) (owner
loss, adoption), and ADRs 0033 to 0037, merged in
[#414](https://github.com/knotrel/knotrel/pull/414).

## Context

The handover invariant of ADR 0026 decision 1 must hold across a change of
leader. A node accepts writes under a new epoch only when no earlier claim
can still produce a valid commit, and when its state contains every commit
confirmed under earlier epochs.

Today only two things change an owner: a migration, where the old owner
cooperates, and an adoption, where the operator vouches for the data.
Replication adds a third: a replica takes over without the old leader's
cooperation. #403 requires that old leaders are fenced, and that commit
safety is never inferred from a timeout alone. The maintainer's plan makes
promotion manual in 1.9.0 and automatic in 1.10.0.

## Decision

1. **A promotion is a claim at epoch e + 1 by a replica.** It is one etcd
   transaction, which generalizes ADR 0026 decision 3.
   - **What it requires:**
     - the catalog epoch to be e;
     - **no claim to remain for the graph**: the old leader released it, or
       its node lease expired by etcd's clock. Under the #409 layout this
       means no claim of the current record's node at the catalog epoch
       (ADR 0045 decision 2);
     - the candidate to be in `in_sync` in the replica-set record at
       epoch e, whose revision the transaction compares. A promotion that
       accepts data loss skips this requirement (decision 2);
     - no migration of the graph to be in cutover;
     - for a manual promotion, the operator's request to match
       (decision 2).
   - **What it sets:**
     - the owner to the candidate, at epoch e + 1. Under the #409 layout
       the candidate's record is received at e + 1, and the epoch it
       serves and fences at is above every stored record of the graph,
       which may be higher than e + 1 (decision 6);
     - `in_sync` to the candidate alone;
     - `replicas` to the old set without the candidate, plus the old leader,
       outside `in_sync`.

     Before the transaction, the candidate records epoch e + 1 in its data
     directory, as ADR 0026 decision 3 requires. Then it claims under its
     node lease.
2. **Manual promotion (1.9.0).** `POST /v1/cluster/graphs/{graph_id}/promote`,
   with the `cluster-admin` role like the other routes under
   `/v1/cluster/`. The body is `{"node": X, "expected_epoch": e}`.
   - **When it is refused.** The request answers 409 `promotion_refused`,
     changing nothing, while:
     - the old claim still exists. The answer says that the owner is still
       alive or its lease has not expired; the operator waits, or switches
       over (decision 4);
     - the epoch is not e;
     - X is not a live replica;
     - X is not in `in_sync`, unless the body has `"accept_data_loss": true`
       (decision 8).
   - **With `accept_data_loss`.** The node may be any replica with applied
     state. The answer reports its synced position, and the audit log
     records the request. At level `leader` every promotion is of this kind,
     because the in-sync set does not gate acknowledgements there.
   - **Who performs it.** The receiving node writes the request. The
     candidate performs the transaction of decision 1.
   - **Audit.** The receiving node emits an audit event for the request,
     and the candidate one for the outcome, with `accept_data_loss`, the
     candidate's synced position and the epochs
     ([ADR 0038](0038-per-graph-replication-protocol.md) decision 11).
     Automatic promotions and switchovers, commits and aborts included,
     emit the same events.
   - **Under #409.** The request is an operator record (decision 6).
3. **Before the new leader serves.**
   - **Its starting state.** The new leader's log is the base of epoch
     e + 1, including records beyond the old commit position that it
     holds. Those were never acknowledged, so clients saw an unknown
     outcome or none. They are applied, and they become visible only once
     committed again at the graph's level in epoch e + 1
     (ADR 0039 decision 2).
   - **At `in_sync`.** The new leader accepts writes when `min_in_sync`
     members are back in `in_sync`. The other replicas truncate any
     divergent suffix (ADR 0038 decision 7), catch up, and are added back
     (ADR 0041 decision 4).
   - **Feeder sessions.** Durable graphs have none. If replication is later
     extended to `source_managed` graphs, their feeders follow ADR 0028
     decision 7: a 421 from the old leader, then 409 `stale_instance_id` on
     the new one, a new session and a barrier.
4. **Planned switchover.** It moves the leader to an in-sync replica, and it
   is how drains, graceful shutdowns (Q3) and operator moves of a replicated
   graph work. It is ADR 0028's protocol with the copy already done:
   1. **The leader stops admitting writes.** Writes get 503 `graph_moving`,
      within the cutover bound of ADR 0028 decision 5.
   2. **It finishes the admitted writes.** Their final position is P.
   3. **The target reaches P.** The leader waits until the target has
      synced P.
   4. **The leader records P.** It writes P in a migration record whose
      destination is the target. Commit and abort exclude each other, as in
      ADR 0028 decision 4.
   5. **The target claims e + 1** once the old claim is released. Under
      the #409 layout, a switchover is a handover: the leader signs a
      receipt at commit, and the target's record carries it
      ([ADR 0045](0045-signed-handover-receipts.md) decisions 1 and 5).

   On abort, the leader resumes under epoch e. No data moves at cutover,
   so the write stop is usually one replication round plus two etcd
   transactions. Graphs without replication keep ADR 0028 unchanged.
5. **Automatic failover (1.10.0).** Under the #409 layout, how readers
   justify the new leader's record is open, and needs its own decision
   before #412 (decision 6). The trigger and the rules below stand.
   - **The trigger.** Each member of `in_sync` watches the graph's claim.
     When the claim disappears without a switchover record, it tries the
     transaction of decision 1. A claim disappears when the leader's node
     lease expires, by etcd's clock.
     - **Stagger.** Each member first waits a stagger: its rank in
       `in_sync` times 200 ms.
     - **One winner.** etcd lets only one transaction succeed. The others
       see the new epoch and fetch from the winner.
   - **Which graphs.** Graphs at level `in_sync` fail over automatically,
     and only to a member of the in-sync set, which loses nothing. A graph
     at level `leader` fails over automatically only with the per-graph
     consent of decision 8.
   - **What never triggers a promotion:**
     - a candidate past its own lease deadline, or one that cannot reach
       etcd;
     - a graph that has a migration record in `cutover`;
     - a graceful release that is part of a switchover;
     - a graph whose deletion is marked in the catalog.
   - **Failure detection is the lease, nothing else.** The lease
     decides only that the old leader can no longer produce a valid commit.
     Commit safety comes from the in-sync membership recorded in etcd before
     every acknowledgement (ADR 0038 decision 6). No timeout alone ever
     decides it.
   - **A kept-alive lease blocks failover, but not safety.** etcd does not
     authorize lease keep-alives: they succeed with any token, an expired
     one, or none (checked on etcd 3.5.21 and 3.6.5, evidence on #414).
     Any holder of an accepted client certificate, such as a compromised
     node, can therefore keep a failed leader's lease alive. Its claim
     then never disappears, and automatic promotion never starts. Safety
     holds: the old leader's local deadline depends only on its own
     renewals (ADR 0026 decision 4), so it stops serving anyway. The
     result is a denial of failover. Only a root `etcdctl lease revoke`
     ends it, and the runbook written for the production gate
     ([#413](https://github.com/knotrel/knotrel/issues/413)) must say so.
     [ADR 0043](0043-leader-liveness-key-for-fencing.md) proposes a design
     that removes this dependency. It is to be evaluated with #409 and
     #412 before any approval of its implementation.
6. **Under the #409 layout (ADR 0037, with [ADR 0045](0045-signed-handover-receipts.md) and [ADR 0047](0047-operator-records-by-epoch.md)).** ADR 0045
   decision 2 says which record readers believe. A node's record counts
   when its creation, a receipt signed by the previous holder, or an
   operator record justifies it, and the justified record with the highest
   received epoch is current. A promotion is a change of owner that the
   old owner does not sign, so it needs a justification of its own.
   - **Manual promotion (1.9.0).** The promotion transaction (decision 1)
     still requires:
     - the previous owner's record at epoch e lists X in `in_sync` (or in
       `replicas`, for a promotion that accepts data loss);
     - the previous owner holds no claim.

     Readers, however, justify X's record received at epoch e + 1 by the
     operator record `/knotrel/admin/operator/<graph>/<e>` alone, of kind
     `promotion`, which names X and e (ADR 0047 decision 1). The previous
     owner's record is not part of the lasting justification: its writer
     can change it later. A compromised old leader that rewrote it after
     the promotion would otherwise take the graph back, which is the flaw
     ADR 0045 corrects.
     - **One record per graph and epoch.** Each promotion has its own key,
       so a later promotion or adoption never touches the record that
       justifies an earlier owner. The epoch of the current record never
       falls (ADR 0047 decision 3).
     - **Replaced only when the candidate did not complete.** The operator
       tool writes the record only when no justified record of the graph
       was received after e + 1, and none received at e + 1 belongs to a
       node other than X (ADR 0047 decision 2). If X crashed, was
       partitioned or lost its lease before its transaction, the operator
       may name another candidate at the same epoch. Once X's record is
       received at e + 1, the record is never replaced. Naming X again is
       idempotent.
     - **Which epoch.** The operator record uses e = the catalog epoch,
       and X's record is received at e + 1. The epoch X records, serves
       and fences at is above e and above the epoch of every stored record
       of the graph, justified or not, as for a take-over (ADR 0047
       decision 2). It is e + 1 unless a stored record shows a higher
       epoch, such as a holder whose justification was lost: no new owner
       reuses an epoch a node served at.
     - **The candidate's transaction** (decision 1) also compares the
       operator record (graph, e) and every record of the graph it
       read. If the operator replaced it meanwhile,
       the transaction fails; a record that landed anyway is not
       justified, because the operator record no longer names X.
     - **One rule for adoptions, promotions and anchors.** The three kinds
       share the key, the write condition and the reader rule (ADR 0047
       decision 4). A promotion and an adoption at the same epoch exclude
       each other, and so do a promotion and an anchor.
     - **Revocation of a signing key** does not affect a promoted record,
       since its justification is an operator record, not a receipt. For a
       record justified by a receipt under the key, the operator tool acts
       before the key is revoked (ADR 0047 decision 6):
       - if the key's owner confirms the receipt from its signed log, or
         the operator confirms the holder, the tool writes an anchor and
         the holder keeps the graph;
       - otherwise the tool stops the holder (its lease and write role
         revoked) and waits past its deadline. Readers then show an
         earlier record, at a lower epoch, while no node serves the graph,
         until the operator reassigns it by an explicit adoption at an
         epoch above every epoch served before (ADR 0047 decision 3).

       Nothing is anchored silently.
   - **Automatic failover (1.10.0, #412): open.** Its justification was
     "the previous owner's record at e lists X in `in_sync`". It has the
     same flaw: a compromised old leader rewrites its record after the
     failover, X loses its justification, and the old leader's record is
     current again.
     - **A leader-signed in-sync set does not close it.** A holder that
       keeps an older signed set listing it looks the same as a replica
       that an honest leader removed from `in_sync`, and keeps the older
       set listing it (ADR 0045 review note, section 7).
     - **So automatic failover needs its own architectural decision
       before #412,** tracked in [#428](https://github.com/knotrel/knotrel/issues/428). Candidate directions:
       - an attestation by an in-sync quorum;
       - the second path of [ADR 0043](0043-leader-liveness-key-for-fencing.md)
         with a durable promotion witness;
       - operator-only promotion until then.
     - Until that decision, every promotion under the #409 layout is
       manual. It does not block 1.8.0: replication writes no control-plane
       key in 1.8.0 ([ADR 0038](0038-per-graph-replication-protocol.md)
       decision 9).

   **How the two are authorized:**

   | | Automatic failover (1.10.0) | Manual promotion (1.9.0) |
   | --- | --- | --- |
   | Who decides that X may take over | open: the decision tracked in [#428](https://github.com/knotrel/knotrel/issues/428) | the operator, at the time: the record `/knotrel/admin/operator/<graph>/<e>`, written with operator etcd credentials |
   | What justifies X's record for readers | open | the operator record (graph, e) alone (ADR 0047 decision 1) |
   | The epoch X serves at | open | above every stored record of the graph: e + 1 unless a stored record shows a higher epoch (ADR 0047 decision 2) |
   | What an incomplete attempt leaves | open | an operator record that justifies nothing, replaceable by another candidate at the same epoch; the earlier owner stays justified (ADR 0047 decision 2) |
   | What shows the old owner can no longer commit | its claim is gone: released, or expired by etcd's clock | the same |
   | Candidates outside the in-sync set | only with the graph's automatic-loss consent (decision 8); where that consent is recorded is part of the open decision | only if the operator record carries `accept_data_loss` |
   | Who writes the new owner's record | X, under its own name | X, under its own name |
   | What a compromised node can do | with the previous owner's record as justification, take the graph back after the failover: why this row is open | nothing without the operator's credentials |

   Nothing X writes about itself makes it the owner.
7. **Fencing the old leader, and the three outcomes of a revocation.**
   The maintainer required revoking ownership, stopping service and full
   exclusion to be kept apart, without time guarantees that tests have not
   shown. ADR 0033 decision 6 defines the three operator procedures. For a
   leader:
   - **Stop service** (a root lease revoke only). Its claims end with the
     lease, and it stops at its local deadline, which depends only on its
     own renewals (ADR 0026 decision 4). The outcome is temporary: while its
     etcd user can still write, it can register again and claim its graphs
     again at a new epoch, because the catalog still names it.
   - **Revoke ownership** (removing its `knotrel-write` role, then a lease
     revoke). It can no longer claim, so its claims are gone for good. On
     the 1.8.0 roles it keeps `knotrel-node-<id>` and can still register.
     Under #409, removing its `n/<id>/` role also stops its registration
     (ADR 0033 decision 6).
   - **Full exclusion** is revoke ownership plus ADR 0033's remaining steps
     (user deleted, etcd members restarted to cut its open watches,
     certificates and network removed), and its removal from every replica
     set ([ADR 0038](0038-per-graph-replication-protocol.md) decision 8).

   **A promotion after a revocation requires "revoke ownership", not only
   "stop service".** After stop service alone, the old leader may claim
   again first. The promotion is then refused for a live claim, or it
   races the old leader's re-claim; the transaction stays safe, but the
   operator's intent fails. The promotion runbook therefore revokes
   ownership first, then promotes. An operator who does not intend to
   revoke the node waits instead for the lease to end, as decision 1
   requires. Expiry alone is not guaranteed under attack, because
   keep-alives are not authorized (decision 5).

   The fencing rules:
   - **It stops serving before anyone else can claim.** It stops at its
     local lease deadline (ADR 0026 decision 4), which ends before etcd
     expires its lease by the drift margin. A promotion needs that lease
     expired, so the two never serve at the same time.
   - **Replicas refuse it.** A replica that has seen epoch e + 1 refuses
     every record and fetch answer of epoch e. The new leader refuses
     fetches that name epoch e.
   - **It cannot commit.** At `in_sync`, an old leader past its deadline
     cannot commit even if a replica still answered it: it no longer
     admits or acknowledges anything.
   - **When it returns,** it rejoins as a replica (ADR 0041 decision 7). It
     never resumes as a leader, because the catalog names another owner at
     a higher epoch (ADR 0026 decision 5).
8. **Consent for every promotion that may lose data.** A promotion may lose
   acknowledged writes when the candidate is outside the in-sync set, or
   when the graph's level is `leader`. Such a promotion always has
   explicit consent, given either way:
   - **beforehand:** a per-graph opt-in for automatic failover with
     possible loss (`replication.failover: "automatic_lossy"`). It is set
     only by a record update that names it, and it is never a default;
   - **at the time:** `"accept_data_loss": true` in a manual promotion
     request, and under #409 in the operator record.

   **Audit.** Every such promotion emits a `promote` event with
   `accept_data_loss: true` and `mode` (`manual` or `automatic`). It
   records:
   - the candidate's synced position;
   - the old leader's last known commit position, if any;
   - the epochs;
   - the bound of ADR 0039 decision 6.

   Without consent, no node and no operator request can perform it.
9. **Owner loss and adoption.**
   - **ADR 0031 still applies** to graphs without replication, and to a
     replicated graph when no replica can be promoted.
   - **Adopting a replicated graph.** The operator may adopt the lost
     leader's disk only while no promotion has happened. ADR 0031's epoch
     check already refuses adoption after a promotion, because the catalog
     epoch moved. Under the #409 layout the adoption's operator record is
     the record (graph, e) of kind `adoption` (ADR 0047 decision 1), so it
     cannot coexist with a promotion's record at the same epoch.
   - **Deleting a graph** whose leader is lost deletes it on its replicas
     too.

## Interactions

- **Migration (ADR 0028).** Decision 4 replaces a migration for replicated
  graphs. A migration in cutover blocks promotion (decision 1), and a
  switchover abort resumes the old leader, as in ADR 0028.
- **Owner loss (ADR 0031).** Decision 8.
- **Backups (ADR 0021).** Positions continue across epochs, so backups
  taken before a promotion stay valid, and the "last backup" exposure keeps
  its meaning. Backup directories are per node. After a promotion, new
  backups are on the new leader's node until #406 and #411 make backups
  follow the graph.
- **Feeder (ADR 0012).** Decision 3.
- **Reads (ADR 0040).** Replica reads restart their staleness bound at the
  new epoch.

## Compatibility

- Without replication, ownership changes exactly as in 1.8.
- `POST /v1/cluster/graphs/{graph_id}/promote`, `promotion_refused`, the
  automatic failover setting and the promotion metrics are Experimental.
- An upgrade to 1.10.0 enables automatic failover only for graphs at level
  `in_sync`, and only once every node runs 1.10.0, through the capability
  gate of ADR 0038. Graphs replicated under 1.9.0 keep manual promotion
  until then.

## Verification

With the checker of [ADR 0038](0038-per-graph-replication-protocol.md):

- **Two leaders.** No two leaders acknowledge in overlapping intervals:
  - with an old leader paused (`SIGSTOP`) across its deadline and resumed
    after a promotion;
  - with an old leader partitioned from etcd but not from its replicas;
  - with clock rates at the edge of the margin.
- **No lost writes.** No acknowledged write is lost at a promotion at
  `in_sync`. That includes promotions racing a lag-timeout removal, and two
  candidates racing.
- **Minority writes.** A leader with one replica, cut off from etcd and the
  other replica, never commits after its deadline. Its divergent suffix is
  truncated when it rejoins.
- **Crashes.** A leader that crashes before and after acknowledgement, then
  a promotion, then the old leader's stale rejoin.
- **Switchover.** A crash at every step of a switchover, and an abort
  racing the commit.
- **Promotions that accept data loss.** The loss the checker measures
  equals the reported gap.
- **Automatic failover.** Repeated runs of each scenario, over seeds in the
  simulation and over a fixed number of repetitions in the real-process
  suite, are a gate of #412 and of the production gate #413. Passing them
  promotes nothing by itself: cluster mode and replication become Stable
  only once #413 has actually been passed and the maintainer has decided
  so explicitly.

## Qualification (#190 cells)

- **Failover time.** The time from a leader's `kill -9` to the first
  acknowledged write on the new leader, with automatic failover (#412),
  median and p99 over repeated runs.
- **Manual promotion.** The latency from the request to the first
  acknowledged write, once the lease has expired.
- **Switchover.** The write stop of a switchover, median and p99. To be
  compared with the cutover of an unreplicated move.
- **Data loss per level** at failover (shared with ADR 0039): 0 at
  `in_sync`, reported at `leader`.

## Alternatives considered

- **Promote on a missed heartbeat or a health check.** That would infer
  safety from a timeout and add a second failure detector beside the lease.
  Rejected (Q5).
- **Let the old leader vote or acknowledge the promotion.** It is the node
  that is lost. Rejected.
- **Choose the most advanced replica by comparing positions.** All in-sync
  members have every committed record, so it buys nothing at `in_sync`. At
  `leader` the positions are not in etcd and would need a custom election.
  Rejected. The operator chooses with the positions shown (ADR 0039
  decision 6).
- **Keep every replica in `in_sync` after a promotion.** It would need
  proof that each one matches the new leader's log. A fetch gives that
  proof within one round. Rejected (Q4).

## Consequences

- 1.9.0: a lost leader's replicated graph is back after lease expiry plus
  the operator's promotion. 1.10.0: back after the end of the old lease
  plus the promotion, with the time measured in #190 and not promised.
- Rolling restarts of nodes that lead replicated graphs become switchovers,
  so those graphs see a short write stop instead of an outage.
- The threat model gains promotion as a route to ownership (T8.4 extended).
  With #409 it is limited by decision 6. It also gains a denial of failover
  through lease keep-alives by any holder of an accepted client
  certificate (decision 5).

## Dependencies

- [ADR 0045](0045-signed-handover-receipts.md), which replaces ADR 0037 decision 4: its rule on which records
  readers believe (decision 6). [ADR 0047](0047-operator-records-by-epoch.md) (#435): the operator
  records keyed by graph and epoch that justify a manual promotion or an
  adoption, the rule for replacing them, and revocation anchoring
  (decisions 6 and 9). ADR 0037 (#414): the layout.
- ADR 0033 (#414): the identity of the candidate and of the old leader on
  fetches.
- #409 for the layout in which decision 6 applies.

## Decided and moved questions

Decided by the maintainer on 2026-12-17. The alternatives and their
consequences are in the history of
[#415](https://github.com/knotrel/knotrel/pull/415).

- **Q1. Manual promotion with data loss: (a).** Allowed with
  `accept_data_loss` and an audit event (decision 8).
- **Q2. Automatic failover at level `leader`: (a).** Only with a
  per-graph opt-in (decision 8).
- **Q3. Graceful shutdown: (a).** Switch over first.
- **Q4. The in-sync set after a promotion: (a).** The new leader alone.
- **Q5. Failure detection: (a).** The node lease only. ADR 0043 proposes a
  liveness key that would change what the lease decides.
- **Q6. Manual promotion under #409: (a).** An operator record, as #414
  Q11 decided. Under ADR 0045 it is also the record's lasting
  justification, keyed by graph and epoch under ADR 0047 (decision 6).
- **Q7. Lease keep-alives: moved.** The maintainer prefers to design
  option B with #409 and #412. It is
  [ADR 0043](0043-leader-liveness-key-for-fencing.md), approved as a design
  to evaluate in the #409 model, not for implementation.
