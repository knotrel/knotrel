# Review note for ADR 0045: the flaw in ADR 0037 and the receipt model

Companion to [ADR 0045](../../architecture/0045-signed-handover-receipts.md),
for [#409](https://github.com/knotrel/knotrel/issues/409). It holds:
- the evidence: the counterexample and the model check;
- the reasoning behind the decisions;
- the impact on the replication ADRs in
  [#415](https://github.com/knotrel/knotrel/pull/415) and on the #409 gate.

Both programs are self-contained Rust test files with no dependencies,
outside the Cargo workspace:

```bash
rustc --edition 2024 --test -O adr0037_counterexample.rs -o counterexample && ./counterexample
```

```bash
rustc --edition 2024 --test -O adr0045_model.rs -o model && ADR0045_SEEDS=10000 ./model --nocapture
```

## 1. The flaw in ADR 0037 decision 4

**The model.** [`adr0037_counterexample.rs`](adr0037_counterexample.rs)
uses the smallest faithful model:
- an etcd-like store: one global revision, create and modification
  revisions per key, leases, and atomic transactions with compares on any
  key;
- the RBAC of ADR 0037 decision 1: node x writes only `n/x/`, and everyone
  reads everything;
- keep-alives that need no authorization;
- the honest transitions of ADR 0037 decision 3, each one guarded
  transaction by one node;
- the reader of decision 4.

**Variant 1: the creator takes the graph back.**
1. n creates g: `n/n/created/g` and `n/n/graphs/g` = owned, epoch 0.
2. n claims epoch 1.
3. n hands g to y: `n/n/graphs/g` = handed to y at 1, and n releases its
   claim.
4. y claims epoch 2: it writes `n/y/graphs/g` = owned, epoch 2, received 2,
   and `n/y/claims/g`. Readers name y.
5. n is compromised. It writes two keys under its own prefix:
   - `n/n/graphs/g` = owned, epoch 100, received 0;
   - `n/n/claims/g` = 100, bound to its lease.

**The result.** n's record is justified by its creation mark, the oldest
one. y's record no longer is, because n's handing record is gone. Readers
name **n at epoch 100**. Two claims are live, n at 100 and y at 2:
- **P1:** two owners serve. y still serves on its own deadline.
- **P4:** n changed the owner and epoch of a graph it does not own.
- **P3:** y's acknowledged writes since step 4 are not in n's copy.
- y cannot even claim again after a restart: its record is unjustified.

**Variant 2: a former holder takes the graph back.**
1. w creates g, then hands it to n.
2. n hands g to y.
3. n rewrites its record to owned, at the epoch at which it received the
   graph.

w's handing record still names n, as decision 4 says it stays "until that
node owns the graph again", so n is justified again. The effects are the
same.

ADR 0037 decision 6 expected this rewrite to cause only unavailability.
That holds only if n's rewritten record had no justification, and it has
one.

**Why a reader rule over the same keys cannot fix it.**
- **The forgery state.** Take the state after variant 2. Now let n be
  honest, holding g since it received it, and let y be the attacker: y
  wrote its own record "received from n". Every key has the same value in
  both states.
- **Revisions do not tell them apart.** In the attack, n's last write
  follows y's. In the forgery, y forges, then n claims again or updates its
  record. Either way n's last write follows y's.
- **So a reader must choose one of three:**
  - believe n: the flaw;
  - believe y: any node steals any graph with a forged receipt;
  - believe neither: any node makes any graph unavailable, which goes
    beyond ADR 0037's residuals.

The way out is evidence that the receiver keeps but cannot forge: the
source's signature. That is ADR 0045.

## 2. How signed receipts close it

The reader rule is ADR 0045 decision 2: among justified records, the one
with the highest received epoch is the owner. A receipt justifies only the
destination it names, inside that destination's own record, at received
epoch = handed epoch + 1.

| Attacker | What it tries | Why it fails |
| --- | --- | --- |
| Former holder N (variant 1 or 2) | Rewrite its handing record into an owning one | Its justification still exists, at its old received epoch r. But it signed a receipt at e ≥ r, and the next holder keeps it in its own record at e + 1 > r. Received epochs only grow along the history, so the current holder's is the highest. N cannot erase the receipt, which is under another node's prefix |
| Forger F, never or no longer a holder | Claim "X handed it to me" | It needs X's signature over a payload naming F, this graph, tenant and cluster. It can sign only with its own key, and a receipt it signs names itself as source |
| Replay of a receipt for another graph, tenant, cluster or destination | Copy a genuine receipt into its own record | The payload names the graph, tenant, layout identifier and destination; the reader checks each against the record and its namespace |
| Replay of its own older receipt | It once received g at e₁, and the graph moved on | Its received epoch e₁ + 1 is below the later holders' |
| Forged handing record by a non-holder, to make an honest destination claim | Write "handed to y at 1000" under its own prefix | The destination claims only when the reader's current record is that handing record (ADR 0045 decision 5) |
| Revoked or rotated key | Old receipts after a rotation or revocation | Rotation: `retired` keys still verify. Revocation: an operator anchor replaces the justification first (decision 3) |

## 3. Keys, 4. payload, 5. costs, 6. alternatives

These are in ADR 0045:
- 3, keys: decision 3;
- 4, the signed payload: decision 4;
- 5, costs: Consequences;
- 6, alternatives: Alternatives considered.

The figures in the cost table come from a one-off run of `ring` 0.17.14 on
a development Mac (Apple M3, 8 cores, 16 GB) shared with other
workloads, over a 320-byte message:

| Round | Sign per op | Verify per op |
| --- | --- | --- |
| 1 | 11.1 µs | 29.9 µs |
| 2 | 10.3 µs | 41.2 µs |
| 3 | 14.4 µs | 51.4 µs |

The machine was shared, so this is no benchmark. W2 measures again on the
qualification setup.

## 7. Impact

### On ADRs 0038 to 0044 (#415)

- **ADR 0042 decision 6, manual promotion.** Today a promoted record counts
  when three things hold:
  - the previous owner's record lists the candidate;
  - the old claim is gone;
  - an operator record exists.

  The first condition depends on a record its writer can change later.
  - **Change.** It stays a precondition of the promotion transaction, but
    readers justify the promoted record by the operator record alone
    (ADR 0045 decision 2, case 3).
  - **Why.** Otherwise a compromised old leader takes the graph back by
    rewriting its record after the promotion: the same flaw.
- **ADR 0042 decision 6, automatic failover (1.10.0, #412).** Its
  justification is "the previous owner's record at e lists X in
  `in_sync`".
  - **The same flaw.** A compromised old leader ℓ rewrites its record after
  the failover. X loses its justification, and ℓ's own record is current
  again.
  - **A leader-signed in-sync set alone does not close it.** Compare two
    states:
    - **ℓ revokes.** ℓ signed a newer set without X after X's promotion,
      while X keeps the older signed set listing X.
    - **Z replays.** A replica Z was removed from `in_sync` by an honest ℓ.
      Z keeps the older signed set listing Z, and ℓ's current set excludes
      Z.

    In both, the holder keeps an older signed set and ℓ's current one is
    newer and excludes it. The revisions can be ordered the same way.
  - **Recommendation.** Mark the automatic row of decision 6 open, and
    decide it before #412. Candidate directions:
    - an attestation by an in-sync quorum;
    - the second path of ADR 0043 with a durable promotion witness;
    - operator-only promotion until then.

    Not a 1.8.0 blocker: replication writes no control-plane key in
    1.8.0 (ADR 0038 decision 9).
- **ADR 0042 decision 1.** "No claim to remain for the graph" reads as no
  claim of the current record's node at E (ADR 0045 decision 2).
- **ADR 0043.**
  - Its decision 4, a claim counts only at E, is part of ADR 0045
    decision 2, so its amendment of ADR 0037 decision 5 applies unchanged.
  - Its PO3 and PO6 read "catalog epoch" as the epoch of the current record
    under ADR 0045.
  - Its promotion transaction T_p still needs a lasting justification:
    the operator record for manual promotion; for automatic failover it is
    open, as above.
  - The liveness key `n/<id>/alive` is unaffected.
- **ADR 0038 decision 9 (etcd keys).** The replica set stays a field of the
  owner's record. The key list adds:
  - the receipt field of `n/<id>/graphs/<g>`;
  - `/knotrel/admin/keys/<node>/<kid>`;
  - `/knotrel/admin/anchors/<g>`;
  - the layout identifier in `/knotrel/admin/layout`.
- **ADR 0038, checker.** The checker's table reads E from "the owner's
  record". It becomes "the current record under ADR 0045 decision 2".
- **ADRs 0039, 0040, 0041 and 0044.** No change.

### On the #409 gate (P1 to P5)

- **P1.** Holds with the claim rule of decision 2 and the claim of
  decision 5. Model: no violation.
- **P2.** Holds while honest nodes hold the graph. A compromised owner can
  show a lower epoch, never below its received epoch, for its own graph
  only. The next honest holder starts above every epoch it observed. ADR
  0037 decision 6 said "N cannot lower its epoch", which was never true for
  N's own graphs; ADR 0045 decision 8 states it.
- **P3.** Unchanged. P is in the signed receipt and verified before the
  claim. It holds for honest owners only (ADR 0037 decision 6).
- **P4.** Holds, apart from the residuals of ADR 0037 decision 6 as
  amended by ADR 0045 decision 8. "Contested" is reachable only for the
  attacker's own graph.
- **P5.** Honest operations complete. In the model, honest claims,
  handovers, take-overs, adoptions and deletions never fail.
- **The gate criteria do not change.** The W1 model adds:
  - receipts and keys;
  - the replay cases;
  - rotation and revocation with anchors.

### The three smaller findings

1. **The claim is bound to the handing record readers accept.** The model
   shows the risk: the variant `mut4` of the model check lets the
   destination check only the source's record, as ADR 0037 decision 3
   wrote it. A non-holder's forged handing record then makes an honest
   destination a second owner. ADR 0045 decision 5 fixes it.
2. **Tenant-counter inflation.** A node could inflate its counter for any
   tenant and block creations there. ADR 0045 decision 7 caps each
   counter by the node's current records in the tenant.
3. **A stale creation mark after a deletion.** After a deletion, a mark
   another node wrote earlier became the oldest. Now a tombstone keeps the
   deleted graph's justification, a creation needs no record, mark or
   tombstone in any namespace, and only the operator removes tombstones
   (ADR 0045 decision 6).

## The model check of ADR 0045

[`adr0045_model.rs`](adr0045_model.rs) uses the same store, RBAC and
transactions as the counterexample. On top of them:

- **Signatures** are symbolic (Dolev-Yao): a keyed digest of the canonical
  payload under the signer's secret. The attacker signs only with its own
  key, and can copy any signed value it reads.
- **The reader** is ADR 0045 decision 2. The honest transitions are:
  - creation;
  - claim;
  - signed handover and take-over (decision 5);
  - deletion with a tombstone;
  - adoption by operator record after a lease expiry.
- **The attacker** is node `n`. At random steps, under its own prefix, it
  writes:
  - records of any state, epoch and received epoch;
  - receipts it signs itself, for any destination, graph or cluster;
  - replays of every receipt it can read;
  - creation marks;
  - claims under its lease;
  - deletions of its own keys.

  It also tries writes into other prefixes, which RBAC refuses. An "eager
  destination" step makes every honest node act on any handing record that
  names it.
- **Ghost custody** tracks who legitimately holds the graph. While custody
  is honest, the checks are:
  - readers name exactly the custodian, at its epoch;
  - the epoch never decreases;
  - no other honest node holds a claim;
  - a handover in flight shows as the source's handing record;
  - a deleted graph stays deleted;
  - every honest operation succeeds.

**Results**, with `ADR0045_SEEDS=10000`, 60 steps per run, 4 nodes and one
graph:

| Class | Seeds | Steps | Violations |
| --- | --- | --- | --- |
| Handovers among honest nodes and the attacker | 10,000 | 600,000 | 0 |
| Attacker is the creator (variant 1) | 10,000 | 600,000 | 0 |
| Attacker is a middle holder (variant 2) | 10,000 | 600,000 | 0 |
| Adoption by operator record | 10,000 | 600,000 | 0 |
| Deletion, then resurrection attempts | 10,000 | 600,000 | 0 |

The two ADR 0037 counterexamples, a forger and a replayed receipt are also
fixed tests, and they pass.

**The checks find real faults.** Each variant below is a one-line edit
of `adr0045_model.rs` that weakens one rule:

| Variant | Weakened rule | Result |
| --- | --- | --- |
| `mut1` | The highest epoch, not the highest received epoch, decides | Fails the attacker-creator and attacker-middle classes, and the variant-1, variant-2 and replay tests |
| `mut2` | A receipt need not name the holder | Fails in every class |
| `mut4` | The destination checks only the source's record, as in ADR 0037 | Fails in every class: second owner |
| `mut3` | The destination's claim compares no read set | **Not detected** |

`mut3` is not detected because the model runs each read and its
transaction atomically, so a missing compare cannot show. The W1 model must
interleave other actors between read and transaction.

**Limits:**
- one graph and four nodes;
- symbolic signatures;
- no clocks or local deadlines;
- data positions are not modelled, so P3 is argued, not checked.

This is evidence for the ADR, not the #409 gate.
