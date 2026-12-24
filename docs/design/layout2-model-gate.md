# Layout-2 model gate (#409, W1)

Status: evidence for the W1 gate of
[#409](https://github.com/knotrel/knotrel/issues/409), 2026-12-18; updated
the same day with the revocation-without-log verification (section 9.6),
the lease-revoke window (section 9.1), and the fix of ADR 0047 decision 6
that the maintainer approved after that verification. Second review, the
same day, at the maintainer's request:
- the combined exclusion that closes the lease-revoke window (section 9.1);
- P1 split into P1a, P1b and P1c, each reported on its own (sections 1 and 4);
- faults on every operator write, concurrent operators, cleanup and the
  operator partitioned (section 4, coverage);
- the node limit that `max-txn-ops` sets, and its preventive check
  (section 10).

On 2026-12-19 the maintainer approved the wording of P1b's exception
proposed in section 9.7; section 1 now states it.

On 2026-12-24 the model gained the reads a source serves during a cutover,
and the rule of [ADR 0051](../architecture/0051-adoption-over-an-excluded-holders-cutover.md)
(an adoption over an excluded holder's open cutover). The gate ran again at
the bounds of section 4. Section 12 has the results; they replace those of
section 4 for the current sources.

Every count of section 4 was measured again on the final sources of
section 11. W2 to W4 (the etcd implementation) wait for the maintainer's
decision on this gate.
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

  P1 is checked and reported as three properties. This split makes P1
  precise. P1b's exception for the revocation interval is the wording the
  maintainer approved on 2026-12-19 (section 9.7).
  - **P1a. Service exclusivity.**
    - At every check, at most one honest node serves each graph.
    - No node acknowledges a write for g at epoch e after another node
      has served g at an epoch at or above e. This covers the old owner's
      writes after a new owner is active (checked at each acknowledgement).
  - **P1b. Claim validity** (approved by the maintainer on 2026-12-19).
    "The node that serves g is the current holder with its claim at E,
    except inside its revocation interval (P1c), where it is the current
    holder and its claim may be missing, for at most TTL × (1 + ρ)."
    Two cases are counted, not failed; any other breach fails the run:
    - **The revocation interval (P1c).** The node is still the current
      holder, but the operator's lease revoke has deleted its claim. This
      is the approved exception; P1c checks its bound.
    - **The leaked-key residual (section 8).** A graph that a leaked key
      took is served by its honest holder, while readers show the thief.
  - **P1c. The revocation interval.**
    - **Definition.** For a node x that the operator excludes, the interval
      starts when the first of its two revocations (write role, lease)
      applies in etcd. It ends when x stops serving.
    - **Bound.** The interval ends at most deadline + drift margin after it
      starts: TTL × (1 + ρ) = 10,100 ms in the model (TTL 10,000 ms,
      ρ = 1 %). x's last renewal set its local deadline at most one TTL of
      real time ahead (ADR 0026). The operator tool measures that wait on
      its own clock, which runs within 1 ± ρ, hence the ρ margin.
    - **Checked:**
      - x never serves after the bound;
      - x does not renew its lease or take a new one inside the interval;
      - no other node is assigned x's graphs before the interval is
        complete.
    - **What holds inside the interval:**
      - P1a;
      - P1b, except for the missing claim;
      - P2 to P4.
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
- **Operator faults.** Each operator write is faulted. It may be:
  - unavailable (6 %);
  - applied with its answer lost (6 %);
  - applied, followed by a crash of the tool (3 %).

  The operator may also be partitioned from etcd: 4 % per operator step,
  for up to two TTLs. The tool retries what it does not know applied.
  Adoptions also run:
  - against a second tool instance that prepared from the same read
    (10 %);
  - with a node step between the tool's read and its write (10 %).
- **The combined exclusion** (section 9.1).
  - The operator excludes a serving node: write role first, then lease.
    It later readmits the node.
  - Each node stops serving as soon as it sees its lease ended or its
    write role refused.
  - Operator records may be cleaned up under the condition of ADR 0047
    decision 5.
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
- `KNOTREL_GATE_DEFECT` runs a sweep with one defect of section 5, for its
  report-only row:
  - `exclusion-lease-only`, `exclusion-no-role`, `exclusion-no-detection`
    and `exclusion-no-wait`;
  - `cleanup-unconditional` and `alive-resume-without-read`;
  - the ADR 0051 mutants of section 12: `cutover-without-exclusion`,
    `adoption-without-compares`, `cutover-without-exclusion-or-compares`,
    `adoption-without-claim`, `adoption-without-claim-with-exclusion` and
    `adoption-without-claim-with-compares`.
- `debug_seed` replays one seed with a trace, from `KNOTREL_GATE_CLASS` and
  `KNOTREL_GATE_SEED_START`.

## 4. Results

Every class ran 10,000 seeds, in batches of 2,000, on the final sources of
section 11. Each interleaved run ran 2,000 seeds. Each seed is one run of
section 2. The earlier results are replaced: the operator faults and the
combined exclusion change every schedule.

**Per property** (violations; P5 is checked at the end of each run):

| Class | Seeds | Transactions | P1a | P1b | P1c | P2 | P3 | P4 | P5 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Handovers | 10,000 | 649,037 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| AttackerHistory | 10,000 | 571,292 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| NodeFaults | 10,000 | 579,549 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| Adoption | 10,000 | 572,120 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| Lifecycle | 10,000 | 563,017 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| KeyLifecycle | 10,000 | 588,067 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| LivenessPromotion | 10,000 | 780,444 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| KeyCompromise, signed log available | 10,000 | 794,891 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| KeyCompromise, log lost | 10,000 | 794,856 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| KeyCompromise, half of the log lost | 10,000 | 794,999 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| Handovers interleaved | 2,000 | 116,850 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| AttackerHistory interleaved | 2,000 | 102,142 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| NodeFaults interleaved | 2,000 | 107,256 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| Adoption interleaved | 2,000 | 106,808 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |
| LivenessPromotion interleaved | 2,000 | 147,695 | 0 | 0 | 0 | 0 | 0 | 0 | 0 |

**What each property checked.**
- **P1a.** Every check that finds an honest node serving a graph counts
  once, and so does every acknowledged write.
- **P1b.** Exceptions counted, not failed, as defined in section 1.
- **P1c.** "Intervals" counts the exclusions whose revocation applied.
  - "Detected": the node saw the revocation and stopped at once.
  - "By deadline": the node did not see it, because it was partitioned,
    paused or down, and served until its deadline.
  - "Served after": the intervals in which the node served at least once
    after the revocation. "Longest" is the latest such service after the
    revocation.

| Class | P1a checks | P1a acknowledged writes | P1b: revocation interval | P1b: leaked-key residual | P1c intervals | Detected | By deadline | Served after | Longest |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Handovers | 1,333,619 | 105,569 | 0 | 0 | 0 | — | — | — | — |
| AttackerHistory | 1,023,600 | 68,540 | 0 | 0 | 0 | — | — | — | — |
| NodeFaults | 965,701 | 85,099 | 10,426 | 0 | 9,072 | 2,420 | 997 | 1,847 | 9,610 ms |
| Adoption | 964,080 | 85,329 | 10,677 | 0 | 9,052 | 2,418 | 1,007 | 1,878 | 9,567 ms |
| Lifecycle | 947,845 | 86,809 | 0 | 0 | 0 | — | — | — | — |
| KeyLifecycle | 1,230,821 | 99,447 | 0 | 0 | 0 | — | — | — | — |
| LivenessPromotion | 579,466 | 74,239 | 317 | 0 | 1,635 | 404 | 43 | 89 | 6,824 ms |
| KeyCompromise, log available | 1,915,437 | 139,782 | 0 | 6,361 | 0 | — | — | — | — |
| KeyCompromise, log lost | 1,913,526 | 139,610 | 238 | 6,361 | 72 | 39 | 14 | 36 | 9,394 ms |
| KeyCompromise, half lost | 1,915,443 | 139,678 | 114 | 6,361 | 37 | 23 | 7 | 18 | 8,237 ms |
| Handovers interleaved | 128,905 | 15,321 | 0 | 0 | 0 | — | — | — | — |
| AttackerHistory interleaved | 100,397 | 9,126 | 0 | 0 | 0 | — | — | — | — |
| NodeFaults interleaved | 115,104 | 13,581 | 1,094 | 0 | 1,819 | 469 | 103 | 200 | 8,963 ms |
| Adoption interleaved | 115,797 | 13,685 | 1,122 | 0 | 1,838 | 486 | 99 | 203 | 8,986 ms |
| LivenessPromotion interleaved | 79,176 | 12,795 | 67 | 0 | 329 | 90 | 7 | 17 | 6,824 ms |

- **No interval reached the bound** of 10,100 ms: the longest was
  9,610 ms.
- **Every node that saw its revocation** stopped serving at that step.
- **No old owner acknowledged a write** after a new owner served (P1a).

**ADR 0043 counters** (LivenessPromotion, 10,000 seeds):

| Counter | Value |
| --- | ---: |
| Promotions applied / attempted | 4,795 / 18,567 |
| Refused because a lost liveness answer was applied (PO2) | 5,332 |
| Promotions while the leader's liveness writes succeeded within T_live | 0 |
| Promotions after a write-role revocation | 222 |
| Promotions of a leader whose lease was once revoked | 31 |
| Refused because the leader's exclusion was not complete | 76 |
| Checks with the claim gap after an operator lease revoke | 317 |
| Claim-gap windows (longest 7 steps; none longer than one TTL) | 76 |

There are fewer promotions than in the first review because operator
records now fail, and a promotion waits for the old leader's exclusion.

**Leaked key** (KeyCompromise; a run counts as a theft if the leaked key
took or contested a graph before revocation):

| Revocation response | Seeds | Transactions | Runs with a theft | Violations |
| --- | ---: | ---: | ---: | ---: |
| ADR 0047, signed log available | 10,000 | 794,891 | 1,173 | 0 |
| ADR 0047, log lost | 10,000 | 794,856 | 1,174 | 0 |
| ADR 0047, half of the log lost | 10,000 | 794,999 | 1,172 | 0 |
| Log lost, part 2 only: no confirm or stop (report only) | 10,000 | 787,880 | 1,247 | 154 |
| Half lost, part 2 only (report only) | 10,000 | 791,740 | 1,203 | 73 |
| Log lost, part 1 only: catalog epoch + 1 (report only) | 10,000 | 793,054 | 1,174 | 71 |
| Half lost, part 1 only (report only) | 10,000 | 793,873 | 1,172 | 35 |
| ADR 0045: every current receipt anchored (report only, first sources) | 2,000 | — | 234 | 80: the theft survived the revocation |
| No revocation (report only, first sources) | 2,000 | — | 588 | 0: the theft is the residual |

**The operator's choices** in the ADR 0047 rows (section 9.6), over 10,000
seeds each. "Moved on" counts the graphs that a stopped holder handed on
before its write role was revoked: the successor's record is justified by
the successor's own key, so the graph stays held.

| Signed log | Holders confirmed and anchored | Holders stopped | Unheld graphs adopted | Moved on |
| --- | ---: | ---: | ---: | ---: |
| Available | 0 | 0 | 0 | 0 |
| Lost | 82 | 72 | 71 | 1 |
| Half lost | 36 | 37 | 35 | 2 |

The report-only "part" rows are the counterexample of section 9.6 with one
half of the fix:
- **Without part 1**, every first violation is a graph going back, at the
  revocation, from the honest destination to the source's handing record
  (P4, then P2). First seed 39 in both variants.
- **Without part 2**, every violation is an adoption of a stopped holder's
  graph at or below the epoch that holder served at (P1/P2). First seed
  39 in both.

**Coverage matrix.** Attempts / applied transactions, per transition and
fault, over every run of the first table. By construction:
- a Partition or Unavailable request is never delivered;
- an Interrupted request never applies whole;
- an operator write under Crash applied before the tool crashed.

A fault column counts every request it touched; other faults may have
been present too.

The operator transitions are:
- Rotate, Revoke, OperatorRecord and Promote;
- Exclude (write role, then lease) and Readmit;
- Cleanup (the deletion of an operator record).

Adopt is the candidate's side of an adoption.

| Transition | None | Unavailable | LostAnswer | Delayed | AttackerInterleaved | LeaseExpiry | Partition | Crash | Pause | Drift | Interrupted | NodeInterleaved | ConcurrentOperator |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Register | 1161468 / 1144386 | 177369 / 0 | 120613 / 110323 | 424588 / 99061 | 357953 / 54686 | 399003 / 80903 | 7431 / 0 | 6899 / 612 | 5237 / 663 | 988338 / 725474 | 27514 / 0 | — | — |
| KeepAlive | 1188382 / 1188382 | 47434 / 0 | 31872 / 21540 | 223670 / 66513 | 187209 / 38333 | 204339 / 47797 | 7208 / 0 | 3607 / 284 | 2930 / 335 | 710804 / 617636 | 6806 / 3629 | — | — |
| Create | 129955 / 129955 | 1157 / 0 | 797 / 450 | 11039 / 3048 | 9177 / 1585 | 9197 / 1600 | 353 / 0 | 284 / 21 | 138 / 12 | 110983 / 105597 | 245 / 0 | — | — |
| Activate | 130598 / 130598 | 437 / 0 | 251 / 148 | 4624 / 1446 | 3804 / 799 | 4364 / 1219 | 134 / 0 | 89 / 9 | 65 / 8 | 107816 / 105597 | 74 / 0 | — | — |
| Claim | 609658 / 609658 | 16657 / 0 | 11318 / 7383 | 147542 / 44269 | 125698 / 26328 | 138816 / 36362 | 3876 / 0 | 2333 / 236 | 1774 / 251 | 381482 / 326801 | 2485 / 0 | — | — |
| Release | 141825 / 141825 | 4145 / 0 | 2811 / 1995 | 31070 / 11388 | 25088 / 6369 | 25082 / 6028 | 924 / 0 | 530 / 50 | 386 / 63 | 53427 / 42607 | 610 / 0 | — | — |
| Begin | 132354 / 132354 | 4089 / 0 | 2808 / 1969 | 30392 / 10996 | 24521 / 6108 | 24633 / 5841 | 872 / 0 | 544 / 62 | 409 / 64 | 51147 / 40570 | 557 / 0 | — | — |
| Cutover | 24530 / 24530 | 824 / 0 | 496 / 333 | 5178 / 1749 | 4173 / 948 | 4466 / 1092 | 144 / 0 | 104 / 7 | 56 / 6 | 9667 / 7813 | 101 / 0 | — | — |
| Commit | 18895 / 18895 | 438 / 0 | 279 / 240 | 3088 / 2028 | 2546 / 1510 | 2880 / 1841 | 88 / 0 | 54 / 24 | 39 / 21 | 7303 / 6639 | 60 / 0 | — | — |
| TakeOver | 27429 / 27429 | 244 / 0 | 129 / 104 | 967 / 243 | 850 / 152 | 936 / 217 | 16 / 0 | 15 / 2 | 11 / 1 | 2483 / 2178 | 13 / 0 | — | — |
| Abort | 111963 / 111963 | 2289 / 0 | 1511 / 1364 | 14180 / 9679 | 11507 / 7121 | 13042 / 8637 | 416 / 0 | 233 / 122 | 168 / 96 | 34980 / 32125 | 260 / 0 | — | — |
| Clear | 77315 / 77315 | 1467 / 0 | 984 / 912 | 7587 / 5158 | 6124 / 3754 | 7084 / 4697 | 259 / 0 | 124 / 60 | 81 / 30 | 19773 / 18258 | 142 / 0 | — | — |
| Resign | 531 / 531 | 26 / 0 | 13 / 13 | 99 / 96 | 81 / 78 | 88 / 85 | 2 / 0 | — | 1 / 1 | 489 / 477 | 2 / 0 | — | — |
| MarkDeleting | — | 257 / 0 | 171 / 137 | 2790 / 1951 | 2207 / 1398 | 2138 / 1355 | 133 / 0 | 81 / 47 | 49 / 30 | 9432 / 8376 | 72 / 0 | — | — |
| Remove | — | 230 / 0 | 151 / 102 | 2445 / 1001 | 1971 / 589 | 2153 / 764 | 122 / 0 | 69 / 12 | 44 / 7 | 10035 / 8376 | 78 / 0 | — | — |
| RequestMove | 72801 / 72800 | 2068 / 0 | 1368 / 984 | 13152 / 4530 | 10528 / 2390 | 9710 / 1486 | 429 / 0 | 273 / 21 | 181 / 31 | 21873 / 17131 | 259 / 0 | — | — |
| FailMove | 32406 / 32406 | 1044 / 0 | 755 / 662 | 4859 / 2688 | 4049 / 1971 | 4380 / 2269 | 182 / 0 | 83 / 30 | 54 / 27 | 7934 / 6653 | 105 / 0 | — | — |
| RemoveMove | 67067 / 67067 | 1705 / 0 | 1210 / 1053 | 8633 / 4651 | 7213 / 3380 | 7903 / 4009 | 304 / 0 | 167 / 69 | 110 / 39 | 17163 / 14869 | 173 / 0 | — | — |
| Adopt | 14754 / 11376 | — | — | — | — | — | — | 823 / 0 | — | — | 1606 / 0 | 1823 / 1249 | 501 / 172 |
| Rotate | 31462 / 31462 | 2142 / 0 | 2187 / 2187 | — | — | — | 1993 / 0 | 1130 / 1130 | — | — | — | — | — |
| Revoke | 68175 / 68175 | 4692 / 0 | 4879 / 4879 | — | — | — | 11377 / 0 | 2348 / 2348 | — | — | — | — | — |
| Alive | 39749 / 1120 | 12199 / 0 | 8312 / 2702 | 87641 / 44381 | 74815 / 38800 | 84827 / 41801 | 7221 / 0 | 1033 / 289 | 1620 / 799 | 347125 / 251666 | 4081 / 0 | — | — |
| Promote | 21530 / 5724 | — | — | — | — | — | — | — | — | — | — | — | — |
| OperatorRecord | 29937 / 24189 | 2243 / 0 | 2197 / 1776 | — | — | — | 2704 / 0 | 1129 / 900 | — | — | — | 1823 / 1567 | 501 / 206 |
| Exclude | 47708 / 47708 | 3287 / 0 | 3281 / 3281 | — | — | — | 3178 / 0 | 1679 / 1679 | — | — | — | — | — |
| Readmit | 23707 / 23707 | 753 / 0 | 738 / 738 | — | — | — | 918 / 0 | 377 / 377 | — | — | — | — | — |
| Cleanup | 32 / 32 | 2 / 0 | 5 / 5 | — | — | — | 1 / 0 | 2 / 2 | — | — | — | — | — |

**What the faults cover** (the six areas of the review):
- **Operator writes under faults.** Every operator write ran with a lost
  answer, an unavailable store, and a crash of the tool after the write
  applied, each followed by a retry. The operator was also partitioned
  from etcd: the Partition column of the operator rows.
- **A lost answer, on every transaction type** except Adopt and Promote
  (see the gaps).
- **Concurrent operations.**
  - Operator against nodes: a node step between the tool's read and its
    write (NodeInterleaved).
  - Operator against operator: a second tool instance that prepared from
    the same read (ConcurrentOperator). The check is that at most one of
    the two writes applies (P4). In the 501 adoptions with a rival, our
    operator record applied in 206 and was refused in the rest.
  - Nodes against nodes and against the attacker: the existing
    interleavings.
- **Deletions.**
  - Graph records: MarkDeleting and Remove, under every node fault.
  - Claims: Release, and the claims a lease revoke or expiry deletes.
  - Leases: Exclude, and expiry.
  - Keys: Revoke.
  - Operator records: Cleanup. 32 cleanups applied; every other attempt
    was refused by the condition of ADR 0047 decision 5, which the
    `CleanupWithoutCondition` defect shows (section 5).
- **Key rotation** with pending handovers (KeyLifecycle and KeyCompromise),
  under operator faults (the Rotate row) and node faults on the handovers.
- **Network partitions:** nodes (the Partition column) and the operator
  (the Partition column of the operator rows).

**Coverage gaps**, with their reasons:
- **The candidate's side of an adoption (Adopt) and of a promotion
  (Promote)** takes no request fault: not unavailable, not a lost answer,
  not delayed.
  - Adopt is faulted only by Crash, Interrupted, NodeInterleaved and
    ConcurrentOperator.
  - Both are claims, and they go through the same rule and adapter code as
    Claim, which ran under every request fault (the Claim row).
  - Reason: the model sends them right after the operator record, to keep
    the adoption's interleavings tractable. W2's tests against etcd should
    fault them.
- **Operator writes are never delayed, interleaved with the attacker,
  paused, or run under a drifting clock.**
  - The operator has no lease and serves nothing.
  - Its only time-dependent step is the exclusion wait. That wait adds the
    drift margin, and the model runs the operator's clock exact.
  - Reason: the bound argument of section 1 covers a drifting tool clock;
    the sweeps do not exercise one.
- **A second tool instance runs only for adoptions.**
  - Rotation, revocation and exclusion by two instances at once are not
    swept. Each of those writes is idempotent per key.
  - Reason: ADR 0047 orders operator assignments only. Running two
    instances of the other operations is an operating rule (one tool at
    a time), not a protocol property.
- **Few cleanups apply** (32): in a run, an operator record is rarely both
  superseded and no longer needed. The scripted test
  `cleanup_keeps_the_record_the_holder_depends_on` covers the refusal and
  the deletion directly.
- **Creation, activation, MarkDeleting and Remove with no fault at all**
  are rare or absent, because clock drift touches almost every request in
  the classes that create or delete. They ran thousands of times under
  each fault.

## 5. Defects and mutations the gate must catch

Each is a deliberate error in the protocol or its environment.
`every_defect_is_caught` requires at least one violation for each:
- in 400 seeds of its class;
- in 1,000 seeds for `AliveResumeWithoutRead`, which operator faults and
  exclusion waits made rarer (first caught at seed 833).

The counts below are from 1,000 seeds, on the sources before the harness
fix of section 11; they show the strength of each catch.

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

**The combined exclusion and cleanup** (section 9.1). Adoption class,
10,000 seeds, final sources, report-only sweeps (`KNOTREL_GATE_DEFECT`):

| Defect | Violations | First violation |
| --- | ---: | --- |
| `ExclusionLeaseOnly`: lease revoke only, as before (no role revoke, no detection, no wait) | 2,996 (P1a 167, P1b 127, P1c 2,702) | seed 1, P1c |
| `ExclusionWithoutWait`: reassign as soon as the revocations apply (part c off) | 191 (P1a 95, P1b 96) | seed 18, P1a: two nodes serve |
| `ExclusionWithoutRoleRevoke`: lease only, with detection and the wait (part a off) | 4,154 (P1c) | seed 0: the node took a new lease and served again |
| `ExclusionWithoutDetection`: role, lease and wait, no detection (part b off) | 0 | — |
| `CleanupWithoutCondition`: delete any operator record (ADR 0047 decision 5 off) | 1,257 (P4) | seed 0 |

- **Without detection (b)** no property fails: the wait (c) alone keeps
  P1a. The node serves until its deadline instead of stopping at its next
  step.
  - With detection, 1,007 of the 1,878 intervals in which the node served
    after the revocation ran to the deadline; without it, all 1,878 did.
    The longest was 9,567 ms with detection and 9,723 ms without.
  - Detection does not bound the interval: a partitioned node cannot see
    its revocation, so the bound still rests on the deadline and the wait.
- **The scripted tests** `exclusion::*` check each part on one schedule:
  - with the whole combination, no old owner acknowledges a write after
    the new owner serves, reachable or partitioned;
  - `ExclusionLeaseOnly` and `ExclusionWithoutWait` fail P1a;
  - `ExclusionWithoutRoleRevoke` fails P1c;
  - without detection, a reachable node serves past its revocation.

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

**The ADR 0051 mutants** are in section 12.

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
  - **The revocation interval (P1c).** The operator tool revokes the
    node's write role, then its lease. It waits until the node's last
    deadline, plus the drift margin, has passed since it knew both
    revocations applied. Only then does it count the exclusion complete,
    and only then does anyone assign the node's graphs.
    - The role revoke stops the node from taking a new lease and claiming
      again.
    - The wait outlasts every deadline the node set before the revocation.
      So the node no longer serves when another node is assigned (P1a).
    - Inside the interval the node is still the current holder, but
      without its claim: the counted exception of P1b (section 9.1).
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
   service. Closed by the combined exclusion the maintainer asked for**
   (2026-12-18).
   - **The window.** Revoking a node's lease ("stop service", ADR 0033)
     deletes its claims at once, but the node learns nothing. It keeps
     serving until its local deadline, which its last renewal set at most
     one TTL ahead (ADR 0026). This affects every lease-based layout. In
     the first review, a new owner was assigned only through other paths,
     and the gate counted the claim gap.
   - **The combined exclusion, as modelled:**
     - **(a) Role and lease.** The tool revokes the node's etcd write role
       first, and the lease only once it knows the role revoke applied.
     - **(b) Detection.** The node stops serving at its next step once it
       sees its lease ended, a failed keep-alive, or a refused write: its
       deadline is cleared and its claims are dropped.
     - **(c) The wait.** The tool counts the exclusion complete only
       TTL × (1 + ρ) after it knew both revocations applied: the node's
       last deadline plus the drift margin. Only then may an adoption, a
       promotion or a revocation that depends on it go ahead.
     - **(d) The check.** No write of the old owner is acknowledged after
       the new owner serves (P1a, checked at each acknowledgement), and
       the interval ends within its bound (P1c).

     Each step is a faulted operator write, retried until known applied.
   - **The order in (a) matters.** Found by Adoption seed 179 while the
     model was built.
     - The lease revoke applied, but the role revoke failed.
     - The node registered a new lease and claimed its graph again,
       inside its interval (P1c).
     - Revoking the role first closes this.
     - The defect `ExclusionWithoutRoleRevoke` keeps that schedule
       (section 5).
   - **Measured** (section 4).
     - Across the classes that exclude, the node detected its revocation
       in 6,349 intervals and ran to its deadline in 2,277.
     - The longest service after a revocation was 9,610 ms, under the
       bound of 10,100 ms.
     - No old owner acknowledged a write after a new owner served.
   - **Each part is needed** (section 5). Without (a) or (c), the sweeps
     and the scripted tests fail P1c or P1a. Without (b) nothing fails,
     but every interval in which the node served runs to its deadline.
   - **The claim gap inside the interval** is the approved exception of
     P1b (section 9.7). The node is the current holder and may serve until
     its deadline without its claim, for at most TTL × (1 + ρ). Detection
     shortens this only for a node that can see the revocation. The gate
     counts these checks: 10,426 in NodeFaults and 10,677 in Adoption.
   - **For W2.** The stop-service command of the operator tool does (a) and
     (c). It reports the node as stopped only after the wait. The node does
     (b) on its keep-alive stream and on a write refused for its role.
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
     other check is unchanged. A stopped holder that cannot see its
     revocation serves until its deadline: the revocation interval of
     finding 1, bounded by TTL × (1 + ρ).
   - **The stop is the combined exclusion of finding 1:** write role, then
     lease, then the wait. The tool revokes the key only once every
     stopped holder's exclusion is complete.
   - **A stopped holder may have handed a graph on** before its write role
     was revoked. The successor's record is then justified by the stopped
     holder's own key, which stays `active`, so the revocation leaves the
     graph held. The checker counts those graphs ("moved on", section 4)
     instead of marking them unheld.
   - **Results** (section 4, second review): 0 violations in 10,000 seeds
     with the log available, lost and half lost.
     - The operator confirmed 82 and 36 holders, and stopped 72 and 37.
     - 1 and 2 of the stopped holders' graphs had moved on.
   - **Each part alone** (report only): without part 1 the counterexample
     stays (154 and 73 violations). Without part 2 the stop holds, but each
     adoption of a stopped holder's graph reuses that holder's epoch (71
     and 35 violations). So both parts are needed.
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

7. **P1b's exception: approved by the maintainer on 2026-12-19.** P1 says the serving
   node holds its claim at E. Inside a revocation interval, it may not: the
   operator deleted the claim, and the node serves until its deadline.
   - **The gate's current handling.** It counts these checks and does not
     fail on them, as the first review did. It also counts, as section 8
     allows, the honest holder of a graph that a leaked key took.
   - **Approved wording.** "P1b. The node that serves g is the current
     holder with its claim at E, except inside its revocation interval
     (P1c), where it is the current holder and its claim may be missing,
     for at most TTL × (1 + ρ)."
   - **What changed.** The bounded claim gap is now part of the guarantee:
     inside the revocation interval, P1b holds in its approved wording.
     No code and no count changed. The rest of P1 to P5 is unchanged, and
     any other change to it still needs the maintainer's approval.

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
- **Every transaction of the scenario was measured.** The test also tracks
  every other transaction it submits, registrations included. None is
  larger than the largest of the three kinds above.
- **The limit as a function.** `ops::max_nodes_for(max_txn_ops)` is the
  smallest of ⌊(L − 3) / 3⌋, ⌊(L − 7) / 2⌋ and ⌊(L − 1) / 2⌋. Creation
  binds from L = 15 up. The test `the_node_limit_matches_the_largest_transaction`
  checks it for L of 64, 128, 200 and 512:
  - at `max_nodes_for(L)` nodes, the creation transaction fits;
  - at one node more, the store refuses it.
- **Raising `--max-txn-ops`.** It is a cluster-wide etcd setting. Larger
  transactions hold etcd's write lock longer, and enlarge each raft entry
  and the request size (`--max-request-bytes`). Its latency and throughput
  cost is not measured here; W2 measures it against real etcd before any
  recommendation.
- **The preventive check** (specified here, planned for W2). The failure to
  prevent: a cluster grows past the limit and graph creation fails, while
  everything else still works.
  - **Where the limit comes from.** As far as we know, etcd does not
    report `--max-txn-ops` through its API: neither the maintenance status
    nor the cluster calls return it. W2 must verify this against etcd 3.5
    and 3.6. Two ways to learn it:
    - a Knotrel setting, planned as `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS`
      with default 128, which the operator sets to match etcd;
    - a probe: a read-only transaction with L compares on a key that does
      not exist, and no operations. etcd refuses it as too large exactly
      when L exceeds its limit ("too many operations in txn request"). The
      probe writes nothing. Each etcd member checks requests against its
      own flag, so the probe runs against every endpoint.
  - **The check, with both:**
    - At startup, the node probes the configured value on every endpoint.
      It refuses to start if a member's limit is lower than the setting.
    - At registration, the node computes `max_nodes_for(setting)`. It
      refuses to register when the registered node count, itself included,
      would exceed it. The refusal names both numbers and the etcd flag
      to raise. The registration transaction compares the node count it
      read, so two nodes registering at once cannot both pass.
    - From 80 % of the limit, every node logs a warning and exports the
      margin as a metric.
  - **Raising the limit.** Raise `--max-txn-ops` on every etcd member,
    then the Knotrel setting; the startup probe catches the reverse order.
  - **Not modelled:** the in-memory store has one limit, so the per-member
    probe and the warning are specified only. The registration refusal is
    modelled by `max_nodes_for` and its test.

## 11. Measured sources and harness fixes

Final sources: the branch after merging `main` at `c0ddab7`, with the
second review's changes. SHA-256 of the sources every row of section 4 ran
on, under `crates/knotrel-cluster/src/`:

| File | SHA-256 |
| --- | --- |
| `memory/layout2/kv.rs` | `ef65922572a945d779945aaaa2d48fab96d9e1b709440d1c68bf8e29028d4092` |
| `memory/layout2/mod.rs` | `77b05df4363f240f2298acb8afffb71b1e3014c4741f9fb4f2c1cd792a81b76f` |
| `memory/layout2/ops.rs` | `3ab3b88cc0b07f7890854d146c4f83853a4de83938a5e5c496f8a2cbf21b1833` |
| `memory/layout2/ops_tests.rs` | `c1d002b2e4df3d309c37c350470de9b785dfbed5d74aa1cde9cf46cf1b7075bd` |
| `memory/layout2/reader.rs` | `0bdd0cace5cf2c8fcdb5a92a1d6be01d2ad265c77af1c21f1a673051512002c0` |
| `memory/layout2/sim.rs` | `d5dc8a50f8d157248f8a2992ca6c91250c5359e82a988378aed4f80d2d0525e2` |
| `memory/layout2/values.rs` | `dfc63f3a168146d21550496c4e277662cac868539d3730bcdbaa460769523892` |
| `memory/mod.rs` | `1dea449d34611ad9c099099d782458adee66d6d4739d306e6af5d689c21a5387` |
| `memory/tests.rs` | `584c56d64a85f2279554d6d7ef0ffa1645aad6106613a7312146885d7487285a` |
| `rules.rs` | `643b699e8b9a7bd9daf26bf1bdadc3690c1a823304e44914b84c678104fcc7c8` |

**Raw evidence of the second review:**
- the logs and coverage cells of every run of section 4 and of the
  report-only rows of section 5;
- the sweep script and the aggregation scripts.

It comes with a `SHA256SUMS` file (56 files) whose SHA-256 is
`3c49c9ce03fedba5c17eeec9dc27719abd7f9a7d9715fe5d699dba29ad72e155`.

**Changes in the second review**, in `sim.rs` unless noted:
- the combined exclusion (section 9.1), readmission, and the operator
  cleanup (`ops::operator_cleanup`, in `ops.rs`, for tests only);
- the P1a, P1b and P1c checks and counters, and a summary per property in
  each report line;
- faults on every operator write, the operator partition, the second tool
  instance and the node step inside an adoption;
- the stop of ADR 0047 decision 6 now runs through the combined exclusion,
  and the revocation waits for it (the earlier code asked the checker
  whether the holder still served);
- the defects of section 5 for the exclusion and the cleanup, the
  `exclusion::*` scripted tests, and `KNOTREL_GATE_DEFECT`;
- `ops::max_nodes_for` and its test, and the size test now tracks every
  transaction (section 10);
- the faults that the first review's coverage gaps listed: partitions and
  pauses during creation, deletion and key changes; crashes during
  creation and deletion; interrupted key changes.

**Changes in the first review** (base `543d499`, whose hashes are in the
evidence of that review):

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

**Harness fixes in the second review.** Each was found by a sweep and
fixed. A complete new sweep followed on the final sources; the earlier
results are discarded.

3. **An adoption believed under a stale lease.** Found by NodeFaults seed
   454 (P1b).
   - A candidate whose node took a new lease between the tool's read and
     its write still recorded the adoption as its own.
   - A real node serves a claim only under its current lease, and now the
     model does too.
4. **Readmission during healing before the interval ended.** Found by
   Adoption seed 55 (P1b). The healing phase readmitted an excluded node
   while it could still serve on its old deadline. Healing now readmits
   only completed exclusions.
5. **Readmission of a stopped holder before its graph was adopted.** Found
   by KeyCompromise log-lost seed 617 (P5). The node returned to service
   and blocked the adoption of its unheld graph. It now stays excluded
   until that adoption.
6. **A copy taken from the source's memory instead of its durable state.**
   Found by KeyCompromise log-lost seed 2200 (P3).
   - Copy and cutover read the source's in-memory writes.
   - A source that had never loaded its own received copy then sent less
     than it had acknowledged.
   - This gap existed before; the new schedules reached it. Copy and
     cutover now read the source's durable state, as P3 does.
7. **A graph marked unheld after it had moved on.** Found by KeyCompromise
   half-lost seed 7943 (P1/P2).
   - The graph's stopped holder had committed a handover before its role
     revoke applied, and the destination took the graph over.
   - The checker had decided to mark the graph unheld when it stopped the
     holder, and still did so at the revocation, although the graph was
     held. It then read the destination's claim as an adoption at the old
     epoch.
   - At the revocation, the checker now marks a graph unheld only if the
     revocation changes its current record or its holder is stopped.

## 12. ADR 0051: adoption over an excluded holder's cutover (2026-12-24)

[ADR 0051](../architecture/0051-adoption-over-an-excluded-holders-cutover.md)
lets an adoption on layout 2 go ahead over the previous holder's own open
cutover once that holder's exclusion is complete. Without it, a source
lost for good during a cutover blocks its graph for ever: only the source
may end its migration record (ADR 0037 decision 3).

### 12.1 What changed in the model

- **The rule** (`rules::claim`, shared with the etcd backend): the cutover
  refusal is skipped when the view says the operator record proves the
  previous holder's exclusion (`View::holder_excluded`). Only a layout-2
  adoption says so: `Adoption::CandidateOnly` on etcd, whose record the
  operator tool writes only after the exclusion (`cli.rs`,
  `assign_adoption` after `excluded`, which waits
  `tokio::time::sleep(EXCLUSION_WAIT)`), and the model's
  `Adoption::CombinedAfterExclusion` when the exclusion is complete. Every
  other view, layout 1 included, keeps the refusal.
- **Counters:** refused adoptions, those refused in a cutover, and
  adoptions applied over a cutover.
- **Reads during a cutover.** The server keeps serving reads during a
  cutover: it gates writes only (`migration/source.rs`, the gate's
  `Closed` states; `SourceStatus::Uncertain` keeps writes closed and reads
  open, line 191 on `main`). A node serves a graph only while it holds the
  claim and its local lease deadline has not passed (`ClusterNode::serves`,
  `cluster.rs` line 1134 on `main`). Before this change the model counted a
  frozen source as not serving at all. Now `World::serving_reads` counts it
  until its local deadline, and P1 checks it:
  - two nodes serving, reads included, fail P1a;
  - a frozen source serving reads of an epoch below one another node
    served fails P1a;
  - a frozen source that still holds its claim is exempt from P1b's
    current-holder clause: it may have committed without learning it (its
    record is then handed), and the destination cannot claim before the
    source's claim is gone.

### 12.2 Two violations without a mutant, and why they were the model's

With reads modelled, two runs failed P1b before any mutant:
- the scripted `exclusion::a_commit_before_the_exclusion_keeps_the_destination_s_take_over`:
  "a serves g1 at 1 but is not the current holder with the claim";
- interleaved NodeFaults seed 102, step 15: "b serves g2 at 1 but is not
  the current holder with the claim".

In both, a source had committed **and received the answer**, but the model
gave the commit no effect on the source (`Effect::None`): the source kept
believing it held the graph until its next read, and now counted as
serving reads. The server does not do that. On learning the commit it stops
serving the graph, reads included, before it releases the claim
(`migration/source.rs` line 557 on `main`: "Stop serving the graph, reads
included, before the claim goes."). The model's commit now carries the
effect of a release (`Effect::Released`), applied only when the answer
arrives. Both failures went away.

The change does not hide the case where the answer is lost:
`exclusion::a_source_that_lost_its_commit_answer_serves_reads_until_it_learns_it`
forces a lost answer and checks that the source still serves reads after
its commit. It also checks that the destination takes over only after the
source's claim is gone, and that no property fails.

### 12.3 The scripted scenario

`exclusion::after_cutover`: a serves g1 and moves it to b until the
cutover; then the case below, with every honest node stepping and the
adoption tried at every step for three TTLs.

| Case | Test | Result |
| --- | --- | --- |
| a excluded, reachable or partitioned | `a_holder_excluded_during_its_cutover_is_adopted_after_the_exclusion_only` | adopted over the cutover, never before the exclusion is complete; a's late commit does not apply; no violation |
| a commits, then is excluded | `a_commit_before_the_exclusion_keeps_the_destination_s_take_over` | b takes the graph over; no adoption |
| a's commit answer is lost | `a_source_that_lost_its_commit_answer_serves_reads_until_it_learns_it` | a serves reads until it learns the outcome; b takes over after a's claim is gone; no violation |
| a partitioned, not excluded | `a_holder_merely_partitioned_or_down_still_blocks_the_adoption` | no adoption |
| a down, not excluded | same | refused in the cutover, counted; no adoption |

**A record that outlives the exclusion.**
`exclusion::an_adoption_record_that_outlives_the_exclusion_stays_safe`
(seeds 0 to 19 per order). a is excluded in its cutover with a commit held
since the cutover. The operator's record names c, c does not adopt, and the
operator readmits a. Then each order below. a's held commit, delivered
last, never applies in any order: it fails its compares, because it read
a's claim, which the lease revoke deleted. No property fails.

| Order | Result |
| --- | --- |
| c adopts, then a rejoins | c holds g1 |
| a rejoins, then c adopts | c holds g1 |
| a rejoins and aborts, then c adopts | c holds g1 (nobody held it) |
| a rejoins and commits, then c tries | refused, `NotOwner`; b takes over |
| a rejoins and tries to claim, then c adopts | a's claim refused, `MigrationInCutover`; c holds g1 |
| a rejoins, aborts and claims, then c tries | refused, `EpochMismatch`: a's claim moved the epoch past the record's, which can never be used again; a holds g1 |
| c adopts, then a rejoins and commits, aborts or claims | a sees no open move (readers show c's records) and sends no commit or abort; its claim is refused, `NotOwner`; c holds g1 |

`etcd::layout2::tests::an_adoption_record_that_outlives_the_exclusion_stays_safe`
runs the first, fourth and sixth orders on a real etcd (3.5.21 and 3.6.5),
with a restarted on a new client after its readmission.

The same runs, recorded, replay identically on a real three-member etcd
(`etcd::layout2::tests::cutover_adoption_traces_replay_identically`, seeds
0 to 2, etcd 3.6.5). On etcd, a commit built before the exclusion and
delivered after it is refused for lack of permission, and the graph is
then adopted over the cutover
(`etcd::layout2::tests::a_holder_excluded_in_its_cutover_cannot_commit_and_is_adopted`).

### 12.4 The mutants

The scripted test `exclusion::the_adr_0051_mutants` runs each mutant in
every case of 12.3 for seeds 0 to 39, and asserts the cases where a
violation appears. The random sweeps report them (Adoption class, 1,000
seeds each). There, an adoption over a cutover happens only 6 to 12 times,
and no mutant caused a violation. As for mutations 3 and 4, the gate
catches these mutants through the scripted test.

| Mutant | Scripted (seeds 0 to 39) | Sweep, 1,000 seeds | Why |
| --- | --- | ---: | --- |
| `CutoverWithoutExclusion`: an adoption as soon as the holder is unreachable | **caught**, P1a, "excluded while partitioned" | 0 | The lease revoke removes the claim at once; the partitioned source still serves reads until its local deadline; adopting before the exclusion's wait makes two nodes serve. |
| `AdoptionWithoutCompares`: the adopter's transaction compares only its own keys | **not caught** | 0 | The excluded holder has no write role, so nothing it sends applies. The compares are redundant given the exclusion and the claim and lease rule. |
| `CutoverWithoutExclusionOrCompares` | **caught**, P1a, as without the exclusion | 0 | As without the exclusion. |
| `AdoptionWithoutClaim`: the claim condition, the exclusion and the compares all off | **caught**, P1a, "excluded while partitioned" and "partitioned" | 0 | The adopter serves while the holder still serves. |
| `AdoptionWithoutClaimWithExclusion`: the exclusion put back | **not caught** | 0 | The exclusion alone prevents it: its wait outlasts the holder's local deadline. |
| `AdoptionWithoutClaimWithCompares`: the compares put back | **caught**, P1a, as `AdoptionWithoutClaim` | 0 | The compares alone do not prevent it. |

A first version of the compare mutants also removed the compares of the
operator's own record transaction (ADR 0047 decision 2). Its sweeps failed
P4 ("two operator tool instances both wrote an operator record ... from one
read"), a different guard; the mutants now leave that transaction alone.

**What gives safety, then.** The claim and lease rule, with the exclusion's
wait: an adoption needs the previous holder's claim gone, a node serves
only before its local deadline, and the wait outlasts that deadline. The
exclusion's lease revoke removes the claim before that deadline, so the
wait is what makes the adoption safe.
- **Nothing in the protocol protects against a skipped or shortened
  exclusion.** `CutoverWithoutExclusion` keeps the compares and is caught:
  two nodes serve. Only the operator tool protects against it, by writing
  the adoption record only after the wait.
- **The compares** only keep the old holder's commit and the adoption from
  both applying. That matters only if the old holder could still write
  after its exclusion, for example a role revoke that did not apply; the
  model does not represent that, and it remains untested here. The
  real-etcd test of 12.3 shows the revoke taking effect.

A clock three times slower than ρ allows (the model sets it per node,
`exclusion::explore_a_slow_clock`, ignored) produced no violation in 80
runs, with or without the compares.

### 12.5 Results at the bounds of section 4

Every class ran 10,000 seeds, in batches of 2,000; each interleaved run
2,000 seeds. Run from 2026-12-24T17:12:29Z to 17:31:34Z.

| Class | Seeds | Transactions | Violations | P1a checks | P1a acknowledged writes | P1a frozen reads | P1b: revocation interval | P1b: leaked-key residual | P1c intervals | Detected | By deadline | Served after | Longest | Refused adoptions (in cutover) | Adoptions over a cutover |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Handovers | 10,000 | 649,037 | 0 | 1,362,060 | 105,569 | 28,441 | 0 | 0 | 0 | — | — | — | — | 0 (0) | 0 |
| AttackerHistory | 10,000 | 571,292 | 0 | 1,060,895 | 68,540 | 37,295 | 0 | 0 | 0 | — | — | — | — | 0 (0) | 0 |
| NodeFaults | 10,000 | 579,602 | 0 | 993,760 | 85,159 | 26,267 | 10,782 | 0 | 9,074 | 2,420 | 1,035 | 1,915 | 9,610 ms | 11,253 (234) | 80 |
| Adoption | 10,000 | 572,052 | 0 | 992,139 | 85,363 | 26,788 | 10,970 | 0 | 9,057 | 2,417 | 1,039 | 1,931 | 9,567 ms | 11,697 (304) | 82 |
| Lifecycle | 10,000 | 563,017 | 0 | 963,866 | 86,809 | 16,021 | 0 | 0 | 0 | — | — | — | — | 0 (0) | 0 |
| KeyLifecycle | 10,000 | 588,067 | 0 | 1,257,597 | 99,447 | 26,776 | 0 | 0 | 0 | — | — | — | — | 0 (0) | 0 |
| LivenessPromotion | 10,000 | 780,444 | 0 | 591,353 | 74,239 | 11,887 | 317 | 0 | 1,635 | 404 | 43 | 89 | 5,422 ms | 0 (0) | 0 |
| KeyCompromise, log available | 10,000 | 794,891 | 0 | 1,967,065 | 139,782 | 51,628 | 0 | 6,517 | 0 | — | — | — | — | 0 (0) | 0 |
| KeyCompromise, log lost | 10,000 | 794,856 | 0 | 1,965,145 | 139,610 | 51,619 | 247 | 6,517 | 72 | 39 | 14 | 36 | 9,394 ms | 80 (0) | 0 |
| KeyCompromise, half lost | 10,000 | 794,999 | 0 | 1,967,109 | 139,678 | 51,666 | 114 | 6,517 | 37 | 23 | 7 | 18 | 8,237 ms | 14 (0) | 0 |
| Handovers interleaved | 2,000 | 116,850 | 0 | 131,847 | 15,321 | 2,942 | 0 | 0 | 0 | — | — | — | — | 0 (0) | 0 |
| AttackerHistory interleaved | 2,000 | 102,142 | 0 | 104,799 | 9,126 | 4,402 | 0 | 0 | 0 | — | — | — | — | 0 (0) | 0 |
| NodeFaults interleaved | 2,000 | 107,303 | 0 | 118,738 | 13,588 | 3,418 | 1,138 | 0 | 1,818 | 470 | 105 | 210 | 8,963 ms | 2,501 (49) | 19 |
| Adoption interleaved | 2,000 | 106,778 | 0 | 119,123 | 13,688 | 3,258 | 1,170 | 0 | 1,837 | 486 | 103 | 210 | 8,986 ms | 2,693 (32) | 6 |
| LivenessPromotion interleaved | 2,000 | 147,695 | 0 | 80,738 | 12,795 | 1,562 | 67 | 0 | 329 | 90 | 7 | 17 | 5,422 ms | 0 (0) | 0 |

- **No violation** of any property in any class.
- **No interval reached the bound** of 10,100 ms: the longest was
  9,610 ms.
- "P1a frozen reads" counts the checks that found a source serving reads
  only, frozen in a cutover.

**Sources** (`crates/knotrel-cluster/src/` at commit `c4ab07c`):

| File | SHA-256 |
| --- | --- |
| `memory/layout2/kv.rs` | `87f9e3703fe69a85bce190e4818cfc37bdb4cc6845b6c88994b0331df023a145` |
| `memory/layout2/mod.rs` | `e4f68e14cb5e3505f751b5c8d9267467c52f0f7b760250f0d752e39c1f1da1a7` |
| `memory/layout2/ops.rs` | `4cc90fd3a4cbe43033c047f53ff0d824818c1ca5c0e4890c8be20cf793217472` |
| `memory/layout2/ops_tests.rs` | `b1bd41b7fdcabd922383851df57ed0f940524e9be87d5d46c80de15b4813af5e` |
| `memory/layout2/reader.rs` | `f66697ff87593c4e7d24f888855584c4c37ba1fab1c4082fed6f577457d55449` |
| `memory/layout2/sim.rs` | `2d1be1e900856cce82ce449cea144966b7e3a83c0716c5a3ba43de8df6e0203b` |
| `memory/layout2/values.rs` | `408eeb80307b67277f1718314beea60d5ed512e18dae7e46842c152afcefbcda` |
| `memory/mod.rs` | `b8465f5698b64f16cf6dd5a11b20a4edeef4185a858faad3bbf06803b0faff53` |
| `memory/tests.rs` | `584c56d64a85f2279554d6d7ef0ffa1645aad6106613a7312146885d7487285a` |
| `rules.rs` | `003b2ead8e84c3a994f3cc1e284afd34033234272970433d403c5c7725ed009b` |

After the run, only test code changed: the compare mutants (`ops.rs`, under
`#[cfg(test)]`), the lost-answer case, the record that outlives the
exclusion and their tests (`sim.rs`, the `exclusion` test module), and the
real-etcd tests. No path the sweeps run
without a mutant changed.

**Raw evidence:** the reports and logs of every run above and of the
mutant sweeps, the sweep script and the aggregation, with a `SHA256SUMS`
file (138 files) whose SHA-256 is
`2f6078a29ca6f92166ad340c7f65acc2fa875047279f13cb3795a427bada370d`. They
are kept on the maintainer's development host, in
`evidence/409-adr-0051-gate-2026-12-24/` in the directory that holds the
knotrel checkout, alongside the other #409 development evidence. They are
not published: this is a development check, not qualification evidence.
