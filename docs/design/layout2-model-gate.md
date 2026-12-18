# Layout-2 model gate (#409, W1)

Status: evidence for the W1 gate of
[#409](https://github.com/knotrel/knotrel/issues/409), 2026-12-18; updated
the same day with the revocation-without-log verification (section 9.6),
the lease-revoke window (section 9.1), and the fix of ADR 0047 decision 6
that the maintainer approved after that verification. W2 to W4
(the etcd implementation) wait for the maintainer's decision on this gate.
Nothing here changes the production layout path: everything runs in the
deterministic in-memory control plane, behind
`KNOTREL_TEST_CONTROL_PLANE_LAYOUT=2` and in `#[cfg(test)]` code.

It checks the per-node write isolation of
[ADR 0037](../architecture/0037-per-node-write-isolation.md) with the
reader rule of [ADR 0045](../architecture/0045-signed-handover-receipts.md),
as amended by [ADR 0047](../architecture/0047-operator-records-by-epoch.md)
(proposed), and the liveness promotion of ADR 0043 (proposed in
[#415](https://github.com/knotrel/knotrel/pull/415)).

## 1. Gate criteria

These are the criteria set for W1. None was relaxed.

- **P1. One owner.** At any time, at most one node serves a graph. It is
  the current holder, with its claim at the catalog epoch E.
- **P2. Epochs only grow.** E never falls, while honest nodes hold the
  graph.
- **P3. No acknowledged durable write is lost** (honest owners). Every
  write a node acknowledged is in the durable state of the current holder.
- **P4. A compromised node cannot change another graph's owner, epoch,
  entries or moves**, beyond the residuals of section 8.
- **P5. Operations complete when faults stop.** Once the attacker stops and
  every node is back, each graph reaches a stable owner, and handovers,
  moves and deletions finish, within a bounded number of steps.

## 2. The model

- **Code.** `crates/knotrel-cluster/src/memory/layout2/`:
  - `kv.rs`: an etcd-like store with revisions, compares, per-prefix
    roles, leases and `max-txn-ops`;
  - `values.rs`: keys and values;
  - `reader.rs`: the reader rule;
  - `ops.rs`: how the shared rules (`rules.rs`) become per-node
    transactions, and the operator writes;
  - `sim.rs`: the simulation and the gate.
- **Actors.** Three honest nodes, an operator, and one attacker `n`. The
  attacker:
  - keeps any lease alive;
  - writes anything under its own name, at any time;
  - replays and alters any record it has seen, including receipts
    re-addressed to itself.
- **Faults.** Each request may be unavailable, lose its answer, be delayed,
  be interleaved with attacker steps, or cross a lease expiry. Each node
  may crash, be partitioned, pause, or drift (clock rate within 1 ± ρ). A
  request of several transactions may be interrupted after the first.
- **A run.** One run has 120 faulty steps, then a healing phase of up to
  400 steps (P5). Every run is reproducible from its seed. P1 to P4 are
  checked after every event; P5 at the end.

**Classes.**

| Class | What it exercises |
| --- | --- |
| Handovers | Handovers among honest nodes and the attacker, with request faults and interleaving |
| AttackerHistory | The attacker created the graph, or held it mid-history, then handed it away (the ADR 0037 counterexamples) |
| NodeFaults | Crashes, partitions, pauses, lease expiry, clock drift |
| Adoption | Lost owners adopted through operator records, including interrupted adoptions and candidate crashes |
| Lifecycle | Creation, deletion and move requests |
| KeyLifecycle | Key rotation and revocation with anchors, during handovers |
| LivenessPromotion | ADR 0043 liveness writes and promotion, including over an untaken handover |
| KeyCompromise | A leaked signing key, under three revocation responses; the residual of section 8 |

## 3. Reproducing

From the repository root, with the measured sources (section 11):

```bash
CARGO_BUILD_JOBS=3 cargo test -p knotrel-cluster --lib memory::layout2
```

The class sweeps are `#[ignore]`d; one batch of 2,000 seeds:

```bash
KNOTREL_GATE_CLASS=Adoption KNOTREL_GATE_SEED_START=0 KNOTREL_GATE_SEEDS=2000 KNOTREL_GATE_REPORT=gate.tsv cargo test -p knotrel-cluster --lib memory::layout2::sim::tests::sweep_class -- --ignored --exact --test-threads=1
```

- `KNOTREL_GATE_INTERLEAVE=1` holds claims, take-overs and adoptions for
  eight steps (forced interleaving).
- `KNOTREL_GATE_LEAK` picks the KeyCompromise response: `none`, `all`
  (ADR 0045), `confirmed` (ADR 0047, the default), `lost` (the key's
  owner cannot confirm: nothing is anchored) or `partial` (about half of
  the signed log is lost).
- With `lost` or `partial`, `KNOTREL_GATE_RESOLVE=0` revokes without
  confirming or stopping first (part 1 of ADR 0047 decision 6 off), and
  `KNOTREL_GATE_OLD_EPOCH=1` gives operator assignments the catalog epoch
  plus one (part 2 off). Both are for the report-only rows of section 4.
- `debug_seed` replays one seed with a trace, from `KNOTREL_GATE_CLASS` and
  `KNOTREL_GATE_SEED_START`.

## 4. Results

Every class ran 10,000 seeds in batches of 2,000; the interleaved runs
2,000 seeds each. Each seed is one run of section 2. Every row of this table,
the ADR 0043 counters and the rows of the leaked-key table marked "final"
ran on the final sources of section 11. The rows of this table and the
counters were also measured on the first sources, with the same counts,
except LivenessPromotion: the fix of ADR 0047 decision 6 changes the epoch
a promoted node serves at, and its transaction count went from 771,869 to
771,863 with every counter unchanged.

| Class | Seeds | Transactions | Violations |
| --- | ---: | ---: | ---: |
| Handovers | 10,000 | 648,652 | 0 |
| AttackerHistory | 10,000 | 570,629 | 0 |
| NodeFaults | 10,000 | 545,683 | 0 |
| Adoption | 10,000 | 549,022 | 0 |
| Lifecycle | 10,000 | 623,016 | 0 |
| KeyLifecycle | 10,000 | 611,557 | 0 |
| LivenessPromotion | 10,000 | 771,863 | 0 |
| KeyCompromise (ADR 0047 revocation) | 10,000 | 794,079 | 0 |
| Handovers interleaved | 2,000 | 116,847 | 0 |
| AttackerHistory interleaved | 2,000 | 101,995 | 0 |
| NodeFaults interleaved | 2,000 | 99,895 | 0 |
| Adoption interleaved | 2,000 | 99,663 | 0 |
| LivenessPromotion interleaved | 2,000 | 146,315 | 0 |

**ADR 0043 counters** (LivenessPromotion, 10,000 seeds):

| Counter | Value |
| --- | ---: |
| Promotions applied / attempted | 6,997 / 20,610 |
| Refused because a lost liveness answer was applied (PO2) | 6,478 |
| Promotions while the leader's liveness writes succeeded within T_live | 0 |
| Promotions after a write-role revocation | 280 |
| Promotions of a leader whose lease was once revoked | 230 |
| Checks with the claim gap after an operator lease revoke (section 9.1) | 571 |
| Claim-gap windows (section 9.1; final sources only) | 93 |

**Leaked key** (KeyCompromise; a run counts as a theft if the leaked key
took or contested a graph before revocation):

| Revocation response | Seeds | Transactions | Runs with a theft | Violations |
| --- | ---: | ---: | ---: | ---: |
| ADR 0047, signed log available (final) | 10,000 | 794,079 | 1,112 | 0 |
| ADR 0047, log lost (final) | 10,000 | 794,054 | 1,112 | 0 |
| ADR 0047, half of the log lost (final) | 10,000 | 794,225 | 1,112 | 0 |
| ADR 0045: every current receipt anchored (report only) | 2,000 | — | 234 | 80: the theft survived the revocation |
| No revocation (report only) | 2,000 | — | 588 | 0: the theft is the residual |
| Log lost, part 2 only: no confirm or stop (report only, final) | 10,000 | 786,823 | 1,192 | 157 |
| Half lost, part 2 only (report only, final) | 10,000 | 790,925 | 1,150 | 70 |
| Log lost, part 1 only: catalog epoch + 1 (report only, final) | 10,000 | 791,660 | 1,112 | 70 |
| Half lost, part 1 only (report only, final) | 10,000 | 793,095 | 1,112 | 36 |

**The operator's choices** in the three ADR 0047 rows (section 9.6), over
10,000 seeds each:

| Signed log | Holders confirmed and anchored | Holders stopped | Unheld graphs adopted |
| --- | ---: | ---: | ---: |
| Available | 0 | 0 | 0 |
| Lost | 87 | 70 | 70 |
| Half lost | 34 | 36 | 36 |

The report-only "part" rows are the counterexample of section 9.6 with
one half of the fix. The rows without part 1 give the same violation counts
as the first text of decision 6 did before the fix (157 and 70). Without
part 1, the first violation of every batch is the same
transition: at the revocation, a graph goes back from the honest
destination to the source's handing record, at a lower received epoch (P4,
then P2). First seeds: 253 (log lost) and 296 (half lost). Without part 2,
every violation is an adoption of a stopped holder's graph at or below the
epoch that holder served at (P1/P2); first seed 296 in both.

**Coverage matrix.** Attempts / applied transactions, per transition and
fault, over every run above. Partition and Unavailable are never
delivered, and an Interrupted request never applies whole, by
construction. A fault column counts a request it touched, with other
faults possibly present.

| Transition | None | Unavailable | LostAnswer | Delayed | AttackerInterleaved | LeaseExpiry | Partition | Crash | Pause | Drift | Interrupted |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Register | 1157874 / 1157351 | 155896 / 0 | 105786 / 94752 | 452894 / 105097 | 382660 / 58078 | 424362 / 84721 | 5208 / 0 | 5817 / 534 | 2390 / 244 | 549062 / 406139 | 24898 / 0 |
| KeepAlive | 1076866 / 1076866 | 41518 / 0 | 27597 / 16681 | 237718 / 70783 | 199259 / 40848 | 217346 / 50968 | 4958 / 0 | 3204 / 271 | 1300 / 139 | 390388 / 336504 | 6214 / 3342 |
| Create | 154335 / 154335 | 1220 / 0 | 772 / 421 | 11360 / 3063 | 9511 / 1589 | 9581 / 1666 | — | 126 / 9 | — | 47998 / 47998 | 125 / 0 |
| Activate | 156120 / 156120 | 457 / 0 | 273 / 144 | 5051 / 1523 | 4224 / 857 | 4799 / 1293 | — | 52 / 4 | — | 47998 / 47998 | 62 / 0 |
| Claim | 581676 / 581676 | 15196 / 0 | 10227 / 5970 | 159251 / 48187 | 135936 / 28891 | 149499 / 39263 | 2603 / 0 | 2081 / 169 | 873 / 98 | 198018 / 164477 | 2203 / 0 |
| Release | 104107 / 104107 | 3529 / 0 | 2448 / 1583 | 32899 / 12203 | 26593 / 6813 | 26541 / 6496 | 589 / 0 | 478 / 48 | 185 / 24 | 30685 / 24434 | 494 / 0 |
| Begin | 98853 / 98853 | 3531 / 0 | 2387 / 1490 | 32138 / 11587 | 25990 / 6497 | 26143 / 6203 | 661 / 0 | 509 / 57 | 169 / 31 | 29209 / 23056 | 465 / 0 |
| Cutover | 18695 / 18695 | 662 / 0 | 395 / 239 | 5483 / 1775 | 4494 / 982 | 4746 / 1094 | 113 / 0 | 82 / 7 | 33 / 7 | 5891 / 4701 | 84 / 0 |
| Commit | 14505 / 14505 | 410 / 0 | 232 / 197 | 3344 / 2287 | 2754 / 1714 | 3094 / 2054 | 60 / 0 | 50 / 27 | 10 / 6 | 4343 / 3954 | 58 / 0 |
| TakeOver | 21289 / 21289 | 159 / 0 | 107 / 78 | 1074 / 293 | 915 / 172 | 1029 / 253 | 13 / 0 | 17 / 0 | 5 / 0 | 1528 / 1281 | 19 / 0 |
| Abort | 82583 / 82583 | 1857 / 0 | 1268 / 1089 | 15405 / 10661 | 12438 / 7821 | 14107 / 9456 | 317 / 0 | 200 / 103 | 72 / 45 | 18963 / 17329 | 239 / 0 |
| Clear | 53531 / 53531 | 1086 / 0 | 716 / 646 | 8413 / 5814 | 6845 / 4323 | 7833 / 5288 | 148 / 0 | 113 / 52 | 42 / 22 | 10998 / 10068 | 114 / 0 |
| RequestMove | 49354 / 49353 | 1724 / 0 | 1171 / 750 | 13875 / 4735 | 11102 / 2462 | 10279 / 1568 | 292 / 0 | 226 / 23 | 87 / 13 | 12461 / 9689 | 212 / 0 |
| FailMove | 20744 / 20744 | 766 / 0 | 554 / 450 | 5193 / 2850 | 4327 / 2062 | 4667 / 2401 | 142 / 0 | 98 / 50 | 28 / 14 | 4628 / 3841 | 99 / 0 |
| RemoveMove | 44798 / 44797 | 1296 / 0 | 864 / 707 | 8999 / 4879 | 7470 / 3498 | 8243 / 4223 | 198 / 0 | 132 / 54 | 62 / 22 | 9749 / 8399 | 143 / 0 |
| Adopt | 8689 / 8689 | — | — | — | — | — | — | 541 / 0 | — | — | 1116 / 0 |
| MarkDeleting | 6633 / 6633 | 274 / 0 | 182 / 148 | 2992 / 2099 | 2380 / 1510 | 2378 / 1540 | — | — | — | — | 91 / 0 |
| Remove | 7663 / 7662 | 251 / 0 | 156 / 103 | 2673 / 1071 | 2131 / 617 | 2429 / 863 | — | — | — | — | 74 / 0 |
| Resign | 712 / 712 | 18 / 0 | 9 / 9 | 125 / 116 | 95 / 87 | 116 / 107 | — | 4 / 4 | — | — | — |
| Rotate | 21101 / 21101 | — | — | — | — | — | — | — | — | — | — |
| Revoke | 60237 / 60237 | — | — | — | — | — | — | — | — | — | — |
| Alive | 5 / 5 | 4708 / 0 | 3194 / 2426 | 46985 / 37828 | 40653 / 32518 | 44160 / 35160 | 2556 / 0 | — | 937 / 730 | 271706 / 246051 | 1568 / 0 |
| Promote | 24029 / 8357 | — | — | — | — | — | — | — | — | — | — |


**Coverage gaps.**
- **Operator writes are never faulted.** Adopt, Rotate, Revoke and Promote
  run as the operator's direct transactions. Only the candidate's side of
  an adoption is faulted (Crash, Interrupted). The lost-answer and
  concurrent-operator cases of the ADR 0047 review note are argued, not
  swept. W2 should fault the operator tool.
- **Creation and activation** never ran under Partition or Pause.
- **Deletion** (MarkDeleting, Remove) never ran under Partition, Crash,
  Pause or Drift.
- **Re-signing** never ran under Partition, Pause, Drift or Interrupted.
- **A take-over** under Crash, Pause or Partition was attempted 35 times
  and never applied.
- **A liveness write without any fault tag** ran only 5 times, because
  drift touches almost every one. Liveness writes under each other fault
  ran thousands of times.

## 5. Defects and mutations the gate must catch

Each is a deliberate error in the protocol or its environment.
`every_defect_is_caught` requires at least one violation for each, in 40
seeds of its class. The counts below are from 1,000 seeds, on the sources
before the harness fix of section 11; they show the strength of each catch.

| Defect | Class | Violations in 1,000 seeds |
| --- | --- | ---: |
| `AcceptAnyReceipt`: the destination accepts an unverified receipt | AttackerHistory | 15 |
| `HighestEpochWins`: readers believe the highest epoch, justified or not (ADR 0037 decision 4) | AttackerHistory | 60 |
| `RevokeWithoutAnchors`: revocation without anchors | KeyLifecycle | 8 |
| `RetireInFlight`: ADR 0045 rotation, retire while a handover is untaken | KeyLifecycle | 14 (P5) |
| `DriftPastRho`: clocks slower than 1 − 3ρ | LivenessPromotion | 150 |
| `OperatorRecordsPerGraph`: ADR 0045 decision 2.3 | LivenessPromotion | 148 |
| `OperatorRecordsPerGraph` | Adoption | 5 |
| `AliveResumeWithoutRead`: ADR 0043 PO1 as written (section 7) | LivenessPromotion | 3 |

**Mutations 3 and 4** (a transaction that compares nothing; a destination's
claim that compares only its own keys) did not cause a violation in random
sweeps, with or without forced interleaving. The compares matter only when
an operator assignment lands between a node's read and its transaction,
which random schedules almost never produce. The scripted test
`operator_record_overwrite::mutation_4_scripted_interleaving_is_caught`
builds that schedule. Under the rule, the destination's transaction is
refused. Under either mutation it lands, and the graph becomes contested
while the promoted node serves. The gate catches both mutations through
this test; the sweeps only report them.

**Regression tests for ADR 0047**, each failing on the ADR 0045 rule:
- `operator_record_overwrite::the_adr_0045_rule_lets_an_incomplete_adoption_revive_an_earlier_holder`
  and `the_adr_0047_rule_keeps_the_holder_justified`;
- `operator_record_overwrite::the_operator_never_replaces_a_completed_assignment`;
- `a_leaked_key_theft_survives_adr_0045_revocation_but_not_adr_0047`;
- `every_defect_is_caught` for `OperatorRecordsPerGraph` and
  `RetireInFlight`.

## 6. Proof sketches

Honest nodes follow the protocol. The attacker is any one node. The
operator is honest. etcd is linearizable and enforces roles. Clocks run
within 1 ± ρ of real time (ADR 0026, ADR 0043 PO9).

- **P1.** A node serves only while:
  - its own read shows it as the current holder;
  - its claim is at E, under its live lease;
  - its local time is before its deadline (ADR 0026).

  The current record is unique: a tie at the highest justified received
  epoch is contested and names no holder (ADR 0045 decision 2). A new
  holder's claim compares the old holder's records and claim. The old
  holder's deadline ends before its lease can expire in real time. So the
  old holder has stopped serving before the new claim is possible.
  ADR 0043 promotion keeps this through PO1, as amended in section 7.
  - **One exception, counted not hidden:** an operator lease revoke deletes
    the claim while the holder serves until its deadline (section 9.1).
  - **One counterexample to ADR 0047 as written:** a revocation that
    anchors nothing leaves the destination serving with no justified
    record, and a later adoption can reuse its epoch (section 9.6).
- **P2.** By lemmas 1 and 2 of the
  [ADR 0047 review note](adr-0047-operator-records/README.md#2-epoch-monotonicity-including-consecutive-interrupted-adoptions):
  a justified record stays justified until its node rewrites it, and honest
  nodes never lower their own received epoch. It holds only while honest
  nodes hold the graph: a compromised holder can rewrite its own record at
  a lower epoch. That is inside P4's residuals, never another graph.
- **P3.** Only the serving node acknowledges, so only the current holder.
  A take-over loads the copy up to the confirmed position in the receipt
  (ADR 0028). An adoption recovers the lost owner's durable data (ADR 0031).
  A promotion takes an in-sync replica, or the frozen source over an
  untaken handover. An incomplete assignment supersedes nothing
  (ADR 0047).
- **P4.**
  - The attacker can write only under `n/<n>/` (etcd roles).
  - A reader believes its records for g only if justified:
    - by creation, which needs a reservation in its own namespace;
    - by a receipt signed by the previous holder's key, naming n;
    - by an operator record naming n.

    It cannot forge a receipt without a key, nor write an operator record.
  - What it can do with its own records stays within the residuals of
    section 8.
- **P5.**
  - Once faults stop, leases are renewed and every request is answered.
  - Each step of a handover, move or deletion is retried by its owner, and
    each retry is idempotent.
  - A node stuck behind a stale migration aborts it.
  - An untaken handover is taken by its destination, or the source
    re-signs under its active key (ADR 0047 decision 8).

  The healing phase checks completion in 400 steps.

## 7. ADR 0043 proof obligations (not blocking)

| Obligation | Result |
| --- | --- |
| PO1. No two leaders | **Gap found, fix modelled.** A liveness write whose answer arrives after D_alive lapsed may have been applied after the promotion T_p. Serving again on that answer breaks P1 (defect `AliveResumeWithoutRead`). Fix: after a lapse, the leader serves again only after a read shows it still the holder, with its claim at E. With the fix: 0 violations (section 4). To be reported on #415. |
| PO2. Unconfirmed writes only delay | Holds. A lost liveness answer that etcd applied fails T_p (counter `refused_by_lost_alive`). |
| PO3. Void claims are void everywhere | Holds: the reader counts a claim only for the current holder at E. |
| PO4. Liveness: no false failover | Holds in the model: no promotion while the leader's liveness writes kept succeeding within T_live (counter `while_alive`, section 4). |
| PO5. Interplay with handover | Partly. Promotion over an untaken handover takes the frozen source's data and passes. Switchover records (ADR 0042) are not modelled. |
| PO6. Invariants of ADR 0038 | Not evaluated: the model has no replica-set records. |
| PO7. Revocation outcomes | Holds. Promotions follow a write-role revocation (counter `after-role-revoke`). After a lease revoke alone, the leader's liveness writes continue, and no promotion happened while they did (`while-alive` is 0). The promotions of a leader whose lease was once revoked (`after-lease-revoke-only`) all followed a liveness lapse from another fault; the counter does not isolate the cause. The claim gap a lease revoke opens is section 9.1. |

PO8 to PO11 (clock assumptions) are not separately evaluated. The model's
drift stays within 1 ± ρ, and `DriftPastRho` shows a violation past it. The
model uses ρ = 1 %; the argument is the same for any ρ.

## 8. Trust assumptions and residuals

- **Assumptions.**
  - At most one compromised node at a time.
  - The operator and its tool are honest.
  - etcd enforces roles and is linearizable.
  - Signing keys stay private to their node, unless section 8's leak
    applies.
- **P2 holds only while honest nodes hold the graph.**
- **Residuals** (P4 allows these):
  - A move's destination controls its own reply, and can re-show the
    holder's request to itself.
  - A former source can re-show or alter its own tenure's move request
    (naming the current holder) and its committed migration record.
  - A leaked key lets its holder take any graph, or make it contested,
    until revocation (ADR 0047 decision 7). A receipt binds no history the
    reader can check, so the key signs for any graph at any epoch.
    Revocation must undo it (section 4, KeyCompromise).
- **Role gaps.** None found. The attacker tries writes outside its prefix
  in every class; the model's roles refuse them, and any that landed would
  fail P4.

## 9. Findings that need a decision

1. **The window between an operator lease revoke and the stop of
   service.** Revoking a node's lease ("stop service", ADR 0033) deletes
   its claims at once. The node learns nothing: it keeps serving until its
   local deadline, which its last renewal set at most one TTL ahead
   (ADR 0026). This affects every lease-based layout, not only layout 2.
   - **Measured** (LivenessPromotion, 10,000 seeds, TTL 10,000 ms; a
     window runs from the first check that sees the node serving without
     its claim to the first check that does not):

     | Measure | Value |
     | --- | ---: |
     | Windows | 93 |
     | Longest, in steps (clock advances of up to TTL/5 each) | 7 |
     | Longest, in model time | 5,982 ms |
     | Median, per batch of 2,000 seeds | 2,595 to 4,299 ms |
     | Longer than one TTL | 0 |
     | Checks inside a window | 571 |

   - **What holds during the window:** at most one node serves (the
     single-owner clause of P1): the checker found no second server in any
     window. A new claim needs the node's record to stop being current,
     and a promotion needs its liveness writes to lapse; neither happened
     while they continued (PO4, `while-alive` 0). P2, P3 and P4 held in
     every window.
   - **What does not hold:** the claim clause of P1. The node serves while
     readers show no claim for it. A reader that fences writes on the claim
     (rather than on the node's own deadline) sees a holder without a claim
     for up to one TTL.
   - **Candidate mitigations:**
     - accept and document it: the window is bounded by one TTL, and the
       single-owner clause holds;
     - make "stop service" also remove the node's write role, so its
       writes fail at once (it still serves reads until its deadline);
     - have the node stop serving on the lease-revoke notification of its
       keep-alive stream, which shortens the window to the notification
       delay but does not bound it when the node is partitioned;
     - have the operator tool wait one TTL after the revoke before it
       reports the node as stopped.

     The gate counts these checks and windows instead of failing the run.
     Every other P1 breach fails it.
2. **ADR 0043 PO1** needs the read-after-lapse rule of section 7, to be
   reported on #415.
3. **Automatic failover** is decided in
   [#428](https://github.com/knotrel/knotrel/issues/428), which blocks
   #412. The gate models only manual or liveness promotion as ADR 0043
   proposes it.
4. **Mutations 3 and 4** are caught only by a scripted schedule
   (section 5). W2 to W4 should keep that test against real etcd.
5. **The leaked-key procedure, found by the 10,000-seed sweep** (fixed in
   ADR 0047 decision 6 before this evidence was measured). With honest
   node a's key, the attacker signed a receipt from a to itself at the
   honest holder's epoch, so g1 became contested. ADR 0045's procedure
   anchors only current records, and a contested graph has none. At
   revocation, c's record lost its justification (its receipt was under
   a's key), and a's old record became current: the epoch fell from 2 to
   1 (P2). ADR 0047 now anchors the record that will be current after
   revocation, judged in a view where only confirmed receipts under the
   key count. KeyCompromise seed 7847 shows it; it passes under ADR 0047
   and fails under ADR 0045.

6. **Revocation when the key's owner cannot confirm (ADR 0047
   decision 6).** Found by the maintainer's verification question: "when
   a key is revoked and the signed log is unavailable, no previous owner
   can automatically return to service". The maintainer approved the fix
   below on 2026-12-18, and the gate now runs on it.
   - **What held already.** No earlier holder gets the graph back through
     the protocol on its own. The record that becomes current is the
     source's handing record. It serves nobody and names the destination
     as owner, and the destination's take-over needs the receipt's key to
     be `active`. An older `Holding` record (for example a node adopted
     from) stays below the handing record. Scripted tests in
     `operator_record_overwrite::revocation_without_log` cover a lost
     node, a lost log, a partly lost log, an untaken handover, and
     adoptions interleaved with the revocation.
   - **What did not hold under the first text of decision 6:**
     - the epoch readers show fell from the destination's to the handed
       epoch (P2);
     - the destination was not told: its claim and lease stayed, and it
       kept serving with no deadline while readers no longer showed it as
       holder (the claim clause of P1, unbounded, unlike finding 1);
     - the operator's explicit adoption took the catalog epoch plus one,
       so the adopter could get the epoch the destination served at. If
       the destination still served, two nodes served at one epoch (P1).
   - **The fix, as modelled** (ADR 0047 decisions 2 and 6):
     - **Part 1.** Before marking the key `revoked`, the operator finds
       each graph whose current record, in the view after revocation,
       would lose its justification because the key's owner cannot
       confirm the receipt. For each, it either confirms the holder
       outside the protocol and anchors it (the model chooses at random),
       or stops the holder: it revokes its lease and its write role, and
       revokes the key only once the holder's deadline has passed. A
       stopped holder's graph is then unheld until an explicit adoption.
     - **Part 2.** Every operator assignment, adoptions and promotions
       included, serves at an epoch above every stored record of the
       graph, justified or not, as the take-over already did (ADR 0045
       decision 5). Its received epoch is still the operator record's
       epoch plus one.
   - **What the gate checks.** While a graph is unheld, the checker
     requires that no node serves it. P2 is not checked then, because
     readers show the earlier record. Once it is adopted, the adopter's
     epoch must be above every epoch a node served the graph at. Every
     other check is unchanged. A stopped holder serves until its deadline:
     the window of finding 1, counted and bounded by one TTL.
   - **Results** (section 4): 0 violations in 10,000 seeds with the log
     available, lost and half lost; the operator confirmed 87 and 34
     holders and stopped 70 and 36. Every other class gives the same
     counts as before (LivenessPromotion: 6 fewer transactions, every
     counter unchanged).
   - **Each part alone** (report only): without part 1 the counterexample
     is unchanged (157 and 70 violations, first seeds 253 and 296).
     Without part 2 the stop holds, but each adoption of a stopped
     holder's graph reuses that holder's epoch (70 and 36 violations,
     first seed 296 in both). So both parts are needed.
   - **Regression tests.**
     `after_a_lost_log_the_adoption_takes_an_epoch_above_the_destinations`
     replaces the scripted counterexample and passes.
     `the_replaced_rule_lets_an_adoption_reuse_the_destinations_epoch`
     runs the same steps under the rule before part 2, with and without
     the stop, and shows the reuse.
     `a_holder_the_operator_confirms_is_anchored_and_keeps_serving` covers
     the confirm branch.
   - **What still does not hold:** while a graph is unheld, readers show
     the earlier record at a lower epoch than the stopped holder served
     at. No node serves meanwhile, so this is unavailability, not a second
     owner. ADR 0047 decision 3 states it as the one exception to
     non-decreasing catalog epochs.

## 10. Transaction sizes and `max-txn-ops`

etcd refuses a transaction with more than `--max-txn-ops` compares or
operations; the default is 128. Under layout 2, the transactions that read
every node's namespace grow with the node count.

Measured by `transaction_sizes_grow_with_the_node_count` (the larger of
compares and operations, with one graph handed from the first node to the
second):

| Nodes | Creation | Take-over | Operator record |
| ---: | ---: | ---: | ---: |
| 2 | 9 | 11 | 5 |
| 4 | 15 | 15 | 9 |
| 8 | 27 | 23 | 17 |
| 16 | 51 | 39 | 33 |
| 32 | 99 | 71 | 65 |
| 64 | 195 | 135 | 129 |
| 128 | 387 | 263 | 257 |

- **The fit.** The measured sizes are exactly 3n + 3 (creation), 2n + 7
  (take-over) and 2n + 1 (operator record).
- **The limits at 128.** Creation is the binding limit: at most 41 nodes.
  The take-over allows 60, the operator record 63.
- **Raising `--max-txn-ops`.** It is a cluster-wide etcd setting. Larger
  transactions hold etcd's write lock longer, and enlarge each raft entry
  and the request size (`--max-request-bytes`). Its latency and throughput
  cost is not measured here; W2 measures it against real etcd before any
  recommendation.

## 11. Measured sources and harness fixes

Final sources: the branch after merging `main` at `48ea6f4`. SHA-256 of
the sources every row of section 4 ran on, under `crates/knotrel-cluster/src/`:

| File | SHA-256 |
| --- | --- |
| `memory/layout2/kv.rs` | `ef65922572a945d779945aaaa2d48fab96d9e1b709440d1c68bf8e29028d4092` |
| `memory/layout2/mod.rs` | `77b05df4363f240f2298acb8afffb71b1e3014c4741f9fb4f2c1cd792a81b76f` |
| `memory/layout2/ops.rs` | `fa8c626d40ed2784a47225d6091e761c7555da3744b2a7331ea44932dbbd12e3` |
| `memory/layout2/ops_tests.rs` | `c1d002b2e4df3d309c37c350470de9b785dfbed5d74aa1cde9cf46cf1b7075bd` |
| `memory/layout2/reader.rs` | `0bdd0cace5cf2c8fcdb5a92a1d6be01d2ad265c77af1c21f1a673051512002c0` |
| `memory/layout2/sim.rs` | `033f92b04b88e0e7616d8df374c4d492db34060297d5025aec7aeb8b69b820ea` |
| `memory/layout2/values.rs` | `dfc63f3a168146d21550496c4e277662cac868539d3730bcdbaa460769523892` |
| `memory/mod.rs` | `1dea449d34611ad9c099099d782458adee66d6d4739d306e6af5d689c21a5387` |
| `memory/tests.rs` | `584c56d64a85f2279554d6d7ef0ffa1645aad6106613a7312146885d7487285a` |
| `rules.rs` | `643b699e8b9a7bd9daf26bf1bdadc3690c1a823304e44914b84c678104fcc7c8` |

**Changes since the first measurement** (base `543d499`, whose hashes are
in the evidence):

- the revocation procedure moved into one function that the scripted tests
  call too (`revoke_with_anchors`);
- the KeyCompromise responses `lost` and `partial`, and the claim-gap
  window measurement (both counters only);
- the scripted `revocation_without_log` tests (section 9.6);
- the fix of ADR 0047 decision 6 (section 9.6): the operator's confirm or
  stop before revocation, the unheld-graph checks, and operator
  assignments above every stored record's epoch; the only change to a
  count of section 4 is LivenessPromotion's transactions (section 4);
- unit tests of every refusal of the adapter (`ops_tests.rs`) and of the
  reader's handling of values no honest node writes;
- the adapter mirrors the creation revision of registrations, which a test
  merged from `main` (#433) reads; and two behaviour-preserving rewrites
  (an exhaustive match on the move-request state, and the tenant collection
  of `materialize`).

**Harness fixes during the sweeps.** Each was found by a sweep, fixed, and
followed by a complete new sweep; the earlier results are discarded.

1. **The destination's store after a lost take-over answer.** A node that
   took a graph over, but lost the answer and later served through a new
   claim, served without the received copy loaded. The checker had masked
   this by counting the copy and the node's data together. Now the store
   starts from the received copy before the node's first write, and P3
   reads that durable state. Found by NodeFaults seed 1608 and Adoption
   seed 7015 (P3).
2. **A contested graph under a leaked key** was not classified as the
   leak's residual: only theft was. A tie is a weaker outcome than theft,
   and revocation must undo it the same way. That led to finding 5 of
   section 9.
