# ADR 0042: promotion of a replica and fencing of the old leader

Status: **Proposed** on 2026-12-17, awaiting the maintainer's approval.
Issue: [#403](https://github.com/knotrel/knotrel/issues/403), design for
[#162](https://github.com/knotrel/knotrel/issues/162) (manual promotion,
1.9.0) and [#412](https://github.com/knotrel/knotrel/issues/412) (automatic
failover, 1.10.0). Nothing in this ADR is implemented. Open questions at
the end, Q1 to Q7.

Related: [ADR 0038](0038-per-graph-replication-protocol.md) (protocol),
[ADR 0039](0039-replication-acknowledgement-levels.md) (RPO and RTO),
[ADR 0040](0040-read-consistency-from-replicas.md) (reads),
[ADR 0041](0041-replica-lifecycle-and-placement.md) (lifecycle),
[ADR 0026](0026-ownership-epochs-and-fencing.md) (handover invariant,
claims, deadlines), [ADR 0027](0027-owner-routing-and-no-effect-answers.md)
(answers), [ADR 0028](0028-planned-migration-and-bounded-cutover.md)
(migration), [ADR 0031](0031-owner-loss-and-catalog-cleanup.md) (owner
loss, adoption), and ADRs 0033 to 0037, proposed in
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
       its node lease expired by etcd's clock;
     - the candidate to be in `in_sync` in the replica-set record at
       epoch e, whose revision the transaction compares. A promotion that
       accepts data loss skips this requirement (decision 2);
     - no migration of the graph to be in cutover;
     - for a manual promotion, the operator's request to match
       (decision 2).
   - **What it sets:**
     - the owner to the candidate, at epoch e + 1;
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
       (Q1).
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
   5. **The target claims e + 1** once the old claim is released.

   On abort, the leader resumes under epoch e. No data moves at cutover,
   so the write stop is usually one replication round plus two etcd
   transactions. Graphs without replication keep ADR 0028 unchanged.
5. **Automatic failover (1.10.0).**
   - **The trigger.** Each member of `in_sync` watches the graph's claim.
     When the claim disappears without a switchover record, it tries the
     transaction of decision 1. A claim disappears when the leader's node
     lease expires, by etcd's clock.
     - **Stagger.** Each member first waits a stagger: its rank in
       `in_sync` times 200 ms.
     - **One winner.** etcd lets only one transaction succeed. The others
       see the new epoch and fetch from the winner.
   - **Which graphs.** Only graphs at level `in_sync` fail over
     automatically. Level `leader` needs a per-graph opt-in that accepts
     data loss (Q2).
   - **What never triggers a promotion:**
     - a candidate past its own lease deadline, or one that cannot reach
       etcd;
     - a graph that has a migration record in `cutover`;
     - a graceful release that is part of a switchover;
     - a graph whose deletion is marked in the catalog.
   - **Failure detection is the lease, nothing else** (Q5). The lease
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
     ends it, and the runbook for #413 must say so. The 1.10.0 design of
     #412 revisits this (Q7).
6. **Under the #409 layout (depends on ADR 0037).** In ADR 0037's
   sketch, a node's record for a graph at epoch k counts only when the
   previous owner's record hands the graph to it, or when it is the creation
   record. A promotion is a handover that the old owner does not write. One
   more justification is needed: node X's record at epoch e + 1 counts when
   all of these hold:
   - the previous owner's record at epoch e lists X in `in_sync` (or in
     `replicas`, for a promotion that accepts data loss);
   - the previous owner holds no claim;
   - for a manual promotion, an operator record
     `/knotrel/admin/promotions/<graph>` names X and e.

   Automatic promotion needs no operator record: the in-sync listing,
   written by the old leader while it was the owner, plus the expired
   claim, authorize it. A compromised node can still list an accomplice
   in `in_sync` for a graph it owns, which it can disrupt anyway. It
   cannot take a graph it never owned and was never listed for.
7. **Fencing the old leader, and the three outcomes of a revocation.**
   The maintainer required revoking ownership, stopping service and full
   exclusion to be kept apart, without time guarantees that tests have not
   shown. For a leader:
   - **Stopping service** is the old leader's own act: it stops at its
     local deadline, which depends only on its own successful renewals
     (ADR 0026 decision 4). Revoking its etcd user ends its renewals, so it
     stops serving even if someone else keeps its lease alive.
   - **Revoking ownership** is the end of its claim: release, expiry of its
     lease, or a root `etcdctl lease revoke`. Only then can a replica be
     promoted. Because keep-alives are not authorized (decision 5), expiry
     alone is not guaranteed under attack, and the runbook uses the root
     revoke.
   - **Full exclusion** adds the node revocation of ADR 0033 decision 6, and
     its removal from every replica set by the new leaders
     ([ADR 0038](0038-per-graph-replication-protocol.md) decision 8).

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
8. **Owner loss and adoption.**
   - **ADR 0031 still applies** to graphs without replication, and to a
     replicated graph when no replica can be promoted.
   - **Adopting a replicated graph.** The operator may adopt the lost
     leader's disk only while no promotion has happened. ADR 0031's epoch
     check already refuses adoption after a promotion, because the catalog
     epoch moved.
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
  suite, are a gate of #412 and #413.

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

- ADR 0037 (#414): its rule on whose records count, extended by
  decision 6, and its operator records under `/knotrel/admin/` (as for
  adoption).
- ADR 0033 (#414): the identity of the candidate and of the old leader on
  fetches.
- #409 for the layout in which decision 6 applies.

## Open questions for the maintainer

Each question gives its alternatives, the recommendation with its reasons, and the consequences of each alternative for performance, consistency, availability and data-loss risk.

- **Q1. Manual promotion with data loss.**
  - **Alternatives:**
    - (a) allowed with an explicit `accept_data_loss`, an audit event and the gap reported;
    - (b) never: only in-sync replicas.
  - **Recommendation:** (a). Level `leader` graphs, and graphs whose in-sync set shrank, can be recovered without an adoption.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | no effect | the promoted state may lack acknowledged writes, explicitly and reported | recovery without the lost node's disk | the reported gap, accepted by the operator |
    | (b) | no effect | only states with every acknowledged write | such graphs need an adoption or a restore | adoption loses nothing if the disk survives; a restore loses what came after the backup |

- **Q2. Automatic failover at level `leader`.**
  - **Alternatives:**
    - (a) only with a per-graph opt-in;
    - (b) never;
    - (c) by default.
  - **Recommendation:** (a). Choosing availability over loss must be explicit.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | no effect | lost writes and their idempotency keys disappear, by choice | automatic where chosen | the lag at failover, accepted |
    | (b) | no effect | nothing lost silently | asynchronous graphs always need an operator | none until the operator decides |
    | (c) | no effect | silent loss | automatic everywhere | silent loss up to the lag bound |

- **Q3. Graceful shutdown of a node that leads replicated graphs.**
  - **Alternatives:**
    - (a) switch each graph over to an in-sync replica first, within `KNOTREL_SHUTDOWN_TIMEOUT_MS`;
    - (b) release the claims and let the replicas be promoted;
    - (c) release and wait for the node to return, as in 1.8.
  - **Recommendation:** (a). Rolling restarts happen without an outage.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | a longer shutdown; one switchover write stop per graph | safe | a short write stop | 0 |
    | (b) | no switchover cost | safe | a brief outage and a promotion on every restart | 0 at `in_sync`; the lag at `leader` |
    | (c) | none | safe | an outage for every restart | 0 |

- **Q4. The in-sync set right after a promotion.**
  - **Alternatives:**
    - (a) the new leader alone; others rejoin after one matching fetch;
    - (b) keep every in-sync member.
  - **Recommendation:** (a). A member with a divergent suffix must never count towards a commit.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | with `min_in_sync` = 2, writes resume after one replication round | commits count only members proven to match | a short write pause after promotion | none |
    | (b) | writes resume at once | a member with a divergent suffix could be counted | no pause | acknowledged writes could be lost at a later promotion |

- **Q5. Failure detection.**
  - **Alternatives:**
    - (a) the node lease only;
    - (b) a shorter per-graph lease;
    - (c) a separate health probe.
  - **Recommendation:** (a). No second failure detector: the lease already fences the old leader.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | no extra etcd traffic | promotion only after the old lease ended | RTO of about one lease time-to-live, to be measured | none at `in_sync` |
    | (b) | etcd traffic per graph (rejected in ADR 0026) | same fencing | a shorter RTO per graph | none at `in_sync` |
    | (c) | probe traffic | a probe can fire while the old leader is alive, so fencing still decides | faster, with false positives | a false promotion at `leader` loses writes |

- **Q6. Who authorizes a manual promotion under #409.**
  - **Alternatives:**
    - (a) an operator record under `/knotrel/admin/`, as ADR 0037 requires for adoption (the maintainer chose A for Q11 of #414, which covers adoption and manual promotion);
    - (b) the node acts on the HTTP request alone.
  - **Recommendation:** (a). It follows the maintainer's decision on #414 Q11. It is kept here only for confirmation.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | no effect | no effect | manual promotion needs the operator's etcd credentials, or a tool that holds them | a compromised node cannot promote itself |
    | (b) | no effect | no effect | easier operation | a compromised replica could promote itself with `accept_data_loss` |

- **Q7. Lease keep-alives that block automatic failover.**
  - **Alternatives:**
    - (a) accept the risk in 1.10.0: document it, alert when a leader serves no fetch while its lease stays alive, and publish a runbook with a root `etcdctl lease revoke`;
    - (b) under #409, also require a liveness key that only the leader writes, and base the leader's local deadline on its last successful write of that key;
    - (c) a per-graph lease.
  - **Recommendation:** (a). (b) changes the fencing rule of ADR 0026 decision 4, which needs its own proof, so it should be designed with #412 and #409. (c) has the same weakness.
  - **Consequences:**

    | | Performance | Consistency | Availability | Data-loss risk |
    | --- | --- | --- | --- | --- |
    | (a) | no effect | no effect: safety holds | a compromised node or a stolen certificate can hold a graph unavailable until a root lease revoke | none |
    | (b) | one etcd write per node per renewal | a changed fencing rule to prove | failover no longer depends on keep-alives | none, if proven |
    | (c) | more etcd traffic | no effect | the same weakness | none |
