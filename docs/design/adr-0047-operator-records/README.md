# Review note for ADR 0047: operator records by graph and epoch

This note answers the six points the maintainer set for
[ADR 0047](../../architecture/0047-operator-records-by-epoch.md) before final
approval:
1. the proposal and the alternatives;
2. epoch monotonicity;
3. confirmed writes (P3);
4. failure cases;
5. one rule for all kinds;
6. etcd storage and cleanup.

It also covers the leaked-key and rotation fixes, and what the #409 model
gate checks. The gate's evidence, with seeds and counts, is in the W1 pull
request for [#409](https://github.com/knotrel/knotrel/issues/409).

Terms are those of ADR 0045 decision 2:
- a record is **justified** by creation, by a receipt, or by an operator
  record;
- the **current** record is the justified one with the highest received
  epoch, and its epoch is the catalog epoch E.

## 1. The proposal and why the alternatives were excluded

**The proposal** (ADR 0047 decisions 1 to 5):
- **One key per assignment.** One operator record per graph and epoch,
  `/knotrel/admin/operator/<g>/<e>`. It names x and justifies x's record
  received at e + 1.
- **The write condition.** The operator tool writes the record (g, e)
  naming x only in one transaction that compares every record of g it read
  and the target key. It requires that no justified record of g was received
  after e + 1, and that none received at e + 1 belongs to another node.
- **Cleanup.** A record is deleted only when the record it justifies is
  gone.

| Alternative | Why excluded |
| --- | --- |
| One key per graph, plus a tool check against overwriting a current holder's record | Safety rests on the tool, not on the reader rule: a tool bug or a manual `etcdctl put` reintroduces the flaw. Different kinds still use different keys, so an anchor can shadow an adoption at the same epoch. |
| One key per graph and node | A node adopted at two epochs needs two records. Two records at one epoch naming different nodes both justify, so the graph is contested. |
| Append-only records, never replaced | A late transaction from an abandoned candidate is still justified. It ties with the retried candidate at the same received epoch, so the graph is contested. Abandoned records are never removed. |
| One transaction for the operator's and the candidate's records | Needs operator credentials on the node (root in the data path), or the operator writing a node's prefix (breaks ADR 0037's one writer per prefix). |
| Leaked key: anchor every receipt under the key (ADR 0045) | Anchors the theft. The gate shows it (section 7). |
| Leaked key: never anchor, adopt every affected graph | Sound but costly: every honest handover under the key needs operator work. Kept as the fallback when the owner cannot confirm. |
| Rotation: the destination accepts `retired` keys | A key retired on suspicion of exposure could still start handovers. Retirement is how the operator stops a key from signing. |

## 2. Epoch monotonicity, including consecutive interrupted adoptions

Honest nodes only, as in ADR 0045 decision 8: P2 is guaranteed while honest
nodes hold the graph.

**Lemma 1: a justified record stays justified until its own node rewrites
it, or the graph is cleaned up.**

- **Creation.** Marks are removed only by the tombstone cleanup (ADR 0045
  decision 6).
- **Operator record.** Let x's record R, received at e + 1, be justified by
  the record (g, e) naming x. While R is stored at e + 1, the record (g, e)
  cannot change or go:
  - **Naming another node y** requires that no justified record received at
    e + 1 belongs to a node other than y. R is such a record. Refused.
  - **Naming x again** leaves R justified.
  - **Deleting it** requires that x's record is absent, or received at
    another epoch. Refused.

  Each condition is checked in the same transaction as the write, against
  compared keys. So the check and the write are atomic in etcd's total
  order.
- **Receipt.** A receipt verifies until its key is revoked. Before
  revocation, the tool anchors each graph's current record in the view
  after revocation, if a receipt under the key justifies it (decision 6).
  For a receipt the key's owner cannot confirm, the operator either confirms
  the holder and anchors it, or stops the holder. Only a stopped holder's
  record loses its justification: the exception of decision 3, covered in
  section 7.
  The owner confirms its own receipts, so that record is the honest
  holder's. The anchor at (g, received − 1) naming that holder satisfies
  the write condition, judged in the same view:
  - the holder is current in that view, so no record justified there has a
    higher received epoch;
  - no other record justified there has the same received epoch, or the
    view would be contested. Honest nodes never cause that
    (ADR 0045 decision 2), and forged records do not count there.

  Former holders' records under the key may lose their justification. The
  current record does not change, so E does not fall.

  Retirement does not affect verification.

**Lemma 2: an honest node rewrites its own record only at a received epoch
at least its current one.**
- A take-over raises the received epoch.
- A handover, a record change or a tombstone keeps it.

**Monotonicity.** By lemmas 1 and 2, the highest justified received epoch
never falls. The current record changes only to a record with a higher
received epoch, and its epoch is at least E + 1:
- the destination takes max(e, highest observed) + 1 (ADR 0045 decision 5);
- an operator assignment takes E + 1.

So E never falls.

**Consecutive interrupted adoptions.** Let the current holder be h, at E.
Each attempt writes an operator record at (g, E) and its candidate does not
complete:
- **Attempt 1, naming c1.** It adds a record at (g, E). No justified record
  is added, and none removed. h stays current at E.
- **Attempt 2, naming c2.** It is allowed to replace (g, E), because c1 has
  no record at E + 1. Again nothing justified changes.
- **Attempt k.** The same.

No attempt touches a record at (g, e′) with e′ < E, the earlier
assignments. That is the case ADR 0045 got wrong: it overwrote b's
justification.

When an attempt completes, its candidate's record is received at E + 1 and
becomes current. A late transaction from an earlier candidate can no longer
land. It compares the record (g, E), which now names someone else. Even
without that compare, the reader would not justify it.

**Checked by:**
- the regression test
  `operator_record_overwrite::the_adr_0047_rule_keeps_the_holder_justified`
  and its twin for the ADR 0045 rule;
- the gate's P2 check after every event, in the adoption and promotion
  classes. Those classes include interrupted adoptions and candidate crashes
  (fault `Interrupted`).

## 3. Confirmed writes (P3)

- **Who may acknowledge.** A write w is acknowledged only by the node that
  serves. That node is the current holder, with its claim at E, before its
  deadline (ADR 0026, ADR 0045 decision 2).
- **What can supersede that holder:**
  - a take-over, which loads the copy up to the source's confirmed position
    (ADR 0028);
  - an adoption, where the adopter recovers the lost owner's durable data
    (ADR 0031);
  - a manual promotion of an in-sync replica (ADR 0042, #415), or a
    lossy promotion only with `accept_data_loss`.
- **What ADR 0047 adds: an incomplete assignment supersedes nothing.** The
  holder that acknowledged w stays current until a completed assignment
  takes its data. The flaw of ADR 0045, an earlier holder current again
  without the later holder's writes, cannot happen: the later holder's
  justification is never removed (lemma 1).
- **Checked by.** The gate's P3 check compares the acknowledged writes with
  the current holder's durable state, after every event in every class.

## 4. Failure cases

| Case | What happens |
| --- | --- |
| The candidate crashes after the operator record | The operator record names a node without a record at E + 1. The holder stays current. The operator retries, with the same candidate or another. |
| The candidate's transaction is delayed past a replacement | It fails its compare on the record (g, E). If it landed anyway, the reader would not justify it. |
| The operator tool crashes before its write | Nothing changed. |
| The operator tool loses the answer to its write | It reads again. If the record names its candidate, and the candidate has no record at E + 1, writing again is idempotent. |
| Two tool instances assign the same graph | Both compare the target key and the graph's records. One transaction fails, and its instance reads again. |
| A node acts while the operator assigns | Each side compares the other's keys. Example: the lost owner returns and renews, or a destination takes over. One fails and reads again. The scripted interleaving test shows that without these compares the graph becomes contested while another node serves. |
| The candidate's answer is lost | It reads its own record and the current record, and serves only if the reader names it with its claim at E. |
| Partial recovery | The candidate restarts with its record written but no claim: it claims at E + 1. Or with neither: the operator retries. A lost owner that returns finds a higher current epoch and does not serve. |
| Revocation while the key's owner is unreachable, or its log is lost or incomplete | For each receipt the owner cannot confirm, the operator confirms the holder and anchors it, or stops it (lease and write role) and waits past its deadline. Only then is the key revoked. A stopped holder's graph has no serving holder until an explicit adoption, which serves above every stored record's epoch (decisions 2 and 6). |
| Retirement while a handover under the key is untaken | Refused until the source re-signs (decision 8). |

## 5. One rule for all three kinds

Adoptions, promotions and anchors:
- share one key per (g, e);
- share one write condition;
- share one cleanup condition;
- are read identically.

The kind stays only for audit, and so that the reader can check the
`accept_data_loss` consent of ADR 0037 decision 6 for a promotion. There is
no difference to justify. One key per (g, e) is also what makes two kinds at
one epoch exclude each other.

In the model, the same function writes all three
(`ops::operator_write`). Adoption checks the same condition inside its own
transaction (`ops::operator_assignable`).

## 6. etcd storage and safe cleanup

**Size of a record.**
- **Key:** `/knotrel/admin/operator/` plus the graph ID plus a 20-digit
  epoch. That is about 45 bytes plus the graph ID.
- **Value:** the kind, the node ID, the epoch and a flag. About 100 bytes
  with its encoding.

These are sizes of the planned encoding, not measurements. W2 measures them.

**How many live records.**
- At most one per stored node record of the graph. That is at most one per
  node that keeps a record of it, never one per historical assignment.
- A former source deletes its handing record once a later holder's record
  is visible (ADR 0045 decision 1). So a graph usually has one or two
  stored records, and at most as many operator records.
- Only graphs that were adopted, promoted or anchored have any.

**History.** Every replacement and deletion creates an etcd revision, like
any write, until compaction. Replacements happen only on retries.

**When a record can be deleted safely** (ADR 0047 decision 5). The record
(g, e) naming x may be deleted when both hold:
- x's record for g is absent, or received at an epoch other than e + 1;
- a justified record of g received after e + 1 exists, or the graph is
  tombstoned.

It is deleted in one transaction that compares x's record, the graph's
other records and the operator record. Then:
- **Nothing depends on it.** It justifies only x's record received at
  e + 1. Justifications do not chain: each record is justified by its own
  creation mark, receipt or operator record. Earlier holders are never
  consulted.
- **No candidate is in flight.** A candidate that has not written yet is
  the record's own candidate. Its record is absent, so it could still need
  the record. The second condition keeps such a record: it cannot be the
  newest assignment at or above the catalog epoch. An abandoned record at
  the current epoch stays until the next assignment replaces it, so there
  is at most one per graph.
- **The tombstone cleanup** of ADR 0045 decision 6 removes every key of a
  deleted graph, operator records included.

The gate model checks the write and reader rules. It does not model the
cleanup transaction. W2 implements and tests it against these conditions.

## 7. The leaked-key and rotation fixes

- **A leaked key** (decisions 6 and 7).
  - **What it allows.** The key signs receipts for any graph at any epoch:
    a receipt binds no history the reader can check. The forger takes a
    graph (a higher received epoch) or contests it (the same one).
  - **The procedure.** The tool anchors, per graph, the current record of
    the view after revocation, in which only receipts whose payload the
    key's owner finds in its signed log count. A forged receipt is never
    in that log.
  - **Under ADR 0045's procedure** the forged record is anchored, and the
    theft survives revocation. A contested graph has no current record, so
    nothing is anchored. If the honest holder's receipt is under the same
    key, it loses its justification, and an earlier holder becomes current
    at a lower epoch (P2). The gate found this case in its 10,000-seed
    sweep.
  - **Under ADR 0047's procedure** the forged record stops verifying at
    revocation, and the honest holder's record stays justified and current.
  - **Before revocation** the theft is a residual of the leak (decision 7).
    The gate records it, and requires that it does not survive revocation.
  - **When the key's owner cannot confirm** (its node or its signed log is
    lost, or the log is incomplete). The maintainer asked the gate to check
    that no earlier owner then returns to service on its own.
    - **That holds.** The record that becomes current is the source's
      handing record. It serves nobody. The destination cannot take the
      graph over again, because the receipt's key is `revoked`, and older
      records stay below the handing record.
    - **What the first text of decision 6 missed.** A destination whose
      receipt nobody confirmed was not told to stop. It kept serving with
      no claim and no deadline, while readers showed the handing record at
      a lower epoch. The explicit adoption took the catalog epoch, and so
      could reuse the destination's epoch: two nodes serving at one epoch
      (P1), and a falling epoch (P2).
    - **The fix** (decisions 2 and 6, approved on 2026-12-18). The operator
      confirms and anchors each such holder, or stops it and waits past its
      deadline, before revoking. Every operator assignment serves above
      every stored record's epoch. A stopped holder's graph has no serving
      holder until its adoption. Readers show a lower epoch meanwhile, the
      exception of decision 3.
    - **Each part is needed.** Without the stop, the holder still serves
      when its record loses its justification. Without the epoch rule, the
      adoption reuses the stopped holder's epoch, and a holder that was
      stopped late, or a delayed write fenced by epoch, cannot be told
      apart from the adopter. The W1 gate document (section 9.6) reports
      the sweeps of both parts together and of each part alone.
- **Rotation** (decision 8).
  - **Under ADR 0045**, a key retired while a handover it signed was
    untaken left that handover stalled for good: a P5 failure.
  - **Under ADR 0047**, retirement waits for the take-over, or the source
    re-signs under its active key.

**Regression tests** (each fails on the ADR 0045 rule and passes on this
one):

| Test | ADR 0045 rule | ADR 0047 rule |
| --- | --- | --- |
| `operator_record_overwrite::the_adr_0045_rule_lets_an_incomplete_adoption_revive_an_earlier_holder` / `the_adr_0047_rule_keeps_the_holder_justified` | Holder a at epoch 1 again, and a claims | Holder b at epoch 2 kept, and a cannot claim |
| `operator_record_overwrite::the_operator_never_replaces_a_completed_assignment` | — | Replacement refused for every kind at the same or a lower epoch; a concurrent write fails |
| `tests::every_defect_is_caught`: defect `OperatorRecordsPerGraph`, adoption and promotion classes | Caught | — (the class sweeps pass) |
| `tests::a_leaked_key_theft_survives_adr_0045_revocation_but_not_adr_0047` | Theft survives revocation | No theft survives |
| `tests::every_defect_is_caught`: defect `RetireInFlight` (retire mid-handover, never re-sign) | P5: handover never taken | — (the class sweeps pass) |
| `operator_record_overwrite::revocation_without_log::the_replaced_rule_lets_an_adoption_reuse_the_destinations_epoch` / `after_a_lost_log_the_adoption_takes_an_epoch_above_the_destinations` | The adoption serves at the epoch the destination served at (first text of decision 6) | The destination is stopped first, and the adoption serves above its epoch |
| `operator_record_overwrite::revocation_without_log::a_holder_the_operator_confirms_is_anchored_and_keeps_serving` | — | The confirmed holder keeps its claim and epoch |
