# ADR 0047: operator records by graph and epoch

Status: Proposed on 2026-12-18 for
[#409](https://github.com/knotrel/knotrel/issues/409). On 2026-12-18 the
maintainer authorized this ADR after the #409 model gate found a flaw in
ADR 0045 decision 2.3. The maintainer chose the direction: keep the
justifications of earlier assignments, distinguish operator records by graph
and epoch, and never let an incomplete operation invalidate an earlier valid
assignment. Final approval waits for the review of the points listed in the
[review note](../design/adr-0047-operator-records/README.md).

On 2026-12-18 the maintainer approved the ADR, subject to one check by the
#409 gate: after a revocation without the signed log, no earlier owner returns
to service. The check found that an adoption could reuse the epoch of a holder
that still served. On 2026-12-18 the maintainer approved the fix, now in
decisions 2 and 6: the operator confirms or stops each holder before
revoking, and every operator assignment takes an epoch above every stored
record of the graph.

Implemented for 1.8.0 with [ADR 0037](0037-per-node-write-isolation.md),
except the signed log of decision 6 and the re-signing of decision 8 (see
the note of 2026-12-25).

Note of 2026-12-25 ([#409](https://github.com/knotrel/knotrel/issues/409)):
in 1.8.0 no node keeps the signed log, and no node re-signs a handing
record. Instead:
- **Revocation** always takes decision 6's branch for receipts the key's
  owner cannot confirm: `knotrel-server cluster revoke-key` lists every
  graph a receipt under the key justifies, and refuses until the operator
  confirms each holder (an anchor keeps it) or stops it by an exclusion
  whose wait has passed (the graph then needs an adoption).
- **Retirement** (decision 8) is refused while a handover signed with the
  key is untaken, in one transaction with that check. Since nothing can
  re-sign it, the operator waits until the destination takes the graph,
  or moves the graph by an adoption if the destination is lost.

See [cluster operations](../cluster-operations.md#rotating-a-nodes-signing-key).
The decision text below is unchanged.

It supersedes:
- [ADR 0045](0045-signed-handover-receipts.md) decision 2.3 (operator
  records);
- the rotation and revocation points of ADR 0045 decision 3, and its
  statement of when revocation is needed.

The other decisions of ADR 0045 stand.

Related: [ADR 0031](0031-owner-loss-and-catalog-cleanup.md) (adoption),
[ADR 0037](0037-per-node-write-isolation.md) (layout 2; Q11, operator
records), ADR 0042 (manual promotion, proposed in
[#415](https://github.com/knotrel/knotrel/pull/415)).

## Context

ADR 0045 decision 2.3 justifies a node's record by an operator record at
`/knotrel/admin/adoptions/<g>`, `/knotrel/admin/promotions/<g>` or
`/knotrel/admin/anchors/<g>`. That is one key per graph and kind, so the next
operator record of the same kind overwrites it.

The operator's record and the candidate's record are written by different
etcd users, so they cannot share a transaction. A candidate that crashes, is
partitioned or loses its lease between the two leaves only the operator's
record. The #409 gate found what follows, with honest nodes only:

1. a creates g and holds it at epoch 1.
2. a is lost. The operator names b at epoch 1, and b's record is received at
   epoch 2.
3. b is lost. The operator names c at epoch 2, and c's transaction never
   runs.
4. The key now names c, so b's record has no justification. Readers name a,
   at epoch 1:
   - **P2:** the catalog epoch falls;
   - **P1, P3:** a restarted a claims epoch 2 again, without b's
     acknowledged writes, while a partitioned b may still serve.

The gate also found two errors in ADR 0045 decision 3:
- **A leaked key.** A compromised node that learns another node's signing
  key can sign receipts from that node to itself, for any graph and at any
  epoch. It writes them under its own prefix, with its own etcd user, and
  so takes any graph, or makes it contested by tying with its holder.
  ADR 0045's revocation procedure fails both ways:
  - it anchors the theft, because it anchors every current record whose
    receipt is under the key;
  - it anchors nothing for a contested graph, which has no current record.
    If the honest holder's receipt is under the same key, that holder
    loses its justification at revocation, and an earlier holder becomes
    current at a lower epoch.
- **Rotation.** A destination refuses a receipt whose key is not `active`.
  Retiring a key while a handover it signed is untaken blocks that
  take-over for good, since ADR 0045 never signs a receipt again.

## Decision

1. **One operator record per graph and epoch.**
   - **The key.** `/knotrel/admin/operator/<g>/<e>` names a node x and an
     epoch e, and holds:
     - the kind: `adoption`, `promotion` or `anchor`;
     - x;
     - e;
     - the consent `accept_data_loss` (ADR 0037 decision 6, unchanged).
   - **What it justifies.** It justifies x's record for g when that record
     was received at e + 1. This replaces ADR 0045 decision 2.3. The other
     two justifications (creation, receipt) are unchanged.
   - **Earlier records stay.** Each assignment has its own key, so a later
     operator record never touches an earlier one. A record stays until the
     cleanup of decision 5.
2. **An incomplete operation never invalidates a valid assignment.**
   - **The operator tool's condition.** The tool writes the record (g, e)
     naming x only in one transaction that compares:
     - every record of g it read, in every node's namespace;
     - the target key.

     It requires, from what it read, that:
     - no justified record of g was received after e + 1;
     - no justified record received at e + 1 belongs to a node other
       than x.
   - **What follows.**
     - **A record whose candidate completed is never replaced.** It now
       justifies a record received at e + 1.
     - **A record whose candidate did not complete may be replaced.** This
       is how the operator retries with another candidate.
     - **Naming the same node again is idempotent.**
     - **A concurrent write fails a compare.** Two operator writes at one
       (g, e) conflict, and so do an operator write and a record that a
       node changes meanwhile.
   - **Which epoch.**
     - Adoption and promotion use e = the catalog epoch E (for an untaken
       handover, its handed epoch).
     - An anchor uses e = the holder's received epoch − 1.
   - **The candidate.**
     - It writes its record, at received epoch e + 1, in one transaction.
       That transaction compares every record of g it read and the operator
       record (g, e).
     - Its record's epoch, the one it serves and fences at, is above e and
       above the epoch of every stored record of g, justified or not. This
       is the take-over rule of ADR 0045 decision 5, now applied to
       adoptions and promotions too. A record that lost its justification
       still shows the epoch its node served at, so no new holder reuses
       that epoch (decision 6).
     - If the operator replaced the record, the candidate's transaction
       fails. If it landed anyway, the reader would not justify it, because
       the record no longer names the candidate.
3. **Epochs only grow across operator assignments.**
   - The reader rule of ADR 0045 decision 2 is unchanged: the current
     record has the highest received epoch.
   - With decisions 1 and 2, every record that was justified stays
     justified until its own node rewrites it, or until the cleanup of
     decision 5. So the highest justified received epoch never falls.
   - An incomplete assignment adds no justified record and removes none.
   - **One exception: revocation without the signed log.** In the stop
     branch of decision 6, the holder's record loses its justification,
     and readers show a lower epoch until the adoption. No node serves g
     meanwhile, and the adoption serves above every epoch served before.
     So the epochs nodes serve at only grow.
   - The review note gives the argument and the failure cases.
4. **One rule for adoptions, promotions and anchors.**
   - The three kinds share one key per (g, e), one write condition and one
     reader rule.
   - Records of two kinds at one (g, e) therefore exclude each other: an
     anchor cannot shadow an adoption at the same epoch, or the reverse.
   - The kind is kept for audit, and for the consent check of ADR 0037
     decision 6.
5. **Cleanup.** The operator tool deletes the record (g, e) naming x only
   in one transaction that compares what it read, with both of these true:
   - x's record for g is absent, or received at an epoch other than e + 1;
   - a justified record of g received after e + 1 exists, or the graph is
     tombstoned. An abandoned record at the current epoch stays until the
     next assignment replaces it, so a candidate in flight is never cut
     off.
   - **Why that is safe.** Nothing else can depend on the record. A record
     justifies only x's record received at e + 1. Justifications do not
     chain: a receipt verifies by signature and an operator record by its
     own key.
   - **The tombstone cleanup** of ADR 0045 decision 6 still removes every
     key of a deleted graph, operator records included.
   - **Storage** is at most one record per stored node record of g, so at
     most one per node that keeps a record of g. The review note sizes it.
6. **Revocation anchors only receipts the key's owner confirms**
   (supersedes revocation step 1 of ADR 0045 decision 3).
   - **The signed log.** Each node keeps a durable, append-only local log of
     every receipt payload it signed, next to its key file. An entry is
     written before its handing record.
   - **The view after revocation.** In it, a receipt under key k of node y
     justifies its record only if y's signed log contains its payload.
     Every other justification is unchanged.
   - **Before marking k `revoked`,** the operator tool takes each graph's
     current record in that view. If a receipt under k justifies it, the
     tool writes an anchor for it (decisions 1 and 2). It judges the
     anchor's write condition in the same view, so a forged record that
     ties with or beats the honest holder does not block the anchor.
   - **A forged receipt** is never anchored, so it stops verifying at
     revocation. A graph taken or contested with a leaked key returns to
     its honest holder, which keeps its justification.
   - **When y cannot confirm a receipt** (y is lost, or its log is lost or
     incomplete), the operator tool resolves each graph whose current
     record that receipt justifies, before marking k `revoked`. It does one
     of two things:
     - **Confirm.** The operator checks the holder outside the protocol, and
       the tool writes an anchor for its record. The holder keeps the graph.
     - **Stop.** The tool revokes the holder's lease and write role, and
       waits until the holder's deadline has passed, so the holder no longer
       serves. At revocation the graph has no serving holder. Readers show
       an earlier record, at a lower epoch, until the operator reassigns
       the graph by an explicit adoption. That adoption serves at an epoch
       above every epoch of g that any node served at (decision 2).

     Without this step, a holder whose receipt nobody confirms keeps serving
     with no claim and no deadline, while readers show an earlier record.
     An adoption at the catalog epoch could then reuse that holder's epoch.
     The #409 gate found this, and its regression test covers both rules.
7. **When revocation is needed** (replaces the last point of ADR 0045
   decision 3).
   - **What a leaked key allows.** A compromised node N that learns honest
     node y's signing key can take any graph, or make it contested, until
     k is revoked. A receipt binds no history the reader can check, so
     y's key signs for any graph at any epoch. N needs only its own etcd
     user. ADR 0045 stated this as y's graphs only.
   - **Its status.** This is a residual of a key leak, added to ADR 0037
     decision 6. It is not covered by the one-attacker assumption, since
     the leak is a second fault.
   - **What revocation does.** It ends the theft or the contest, and
     decision 6 undoes it.
   - **Excluding a compromised node** still needs no revocation of its own
     key.
8. **A key is retired only when no untaken handover uses it** (supersedes
   rotation step 3 of ADR 0045 decision 3).
   - **The condition.** The operator tool marks key k `retired` only in one
     transaction that compares the records it read, with no current
     handing record carrying a receipt under k.
   - **The way out.** The source of such a handover may re-sign: it
     rewrites its handing record with a receipt under its active key. The
     payload is the same except the kid, and its signed log records the
     new receipt. Then retirement proceeds.
   - **What stays.** A `retired` key still verifies the receipts it signed.

## Alternatives considered

- **Keep one key per graph, and let the tool refuse to overwrite a record
  whose holder is current.** This is smaller, but it relies on the tool,
  not on the reader rule:
  - a tool bug, or a manual `etcdctl put`, reintroduces the flaw;
  - an anchor and an adoption still share no key, so one can shadow the
    other.

  Rejected.
- **Operator records keyed by graph and node** (`admin/operator/<g>/<x>`).
  This keeps one record per node, but:
  - a node adopted twice, at two epochs, needs both records while its
    older record is still stored;
  - two operator records at one epoch naming different nodes would both
    justify, making the graph contested.

  Rejected.
- **Append-only operator records** (never replaced, a new key per attempt).
  An abandoned candidate's record would stay forever. Worse, a late
  candidate transaction would still be justified by it, and tie with the
  retried candidate at the same received epoch, so the graph would be
  contested. Rejected in favour of replacement under decision 2.
- **Write the operator's record and the candidate's record together**
  (operator credentials on the node, or the operator writing the
  candidate's record). Either puts root in the data path or breaks the
  one-writer-per-prefix rule of ADR 0037. Rejected.
- **Leaked key: anchor every current receipt under the key** (ADR 0045 as
  written). It anchors the theft. Rejected.
- **Leaked key: never anchor; reassign every affected graph by adoption.**
  Sound only if each holder is stopped first, and each honest handover
  under the key then needs operator work. Kept only as the stop branch of
  decision 6, when the owner cannot confirm.
- **Revocation without the signed log: adopt each affected graph at the
  catalog epoch, without stopping its holder** (the first text of
  decision 6). The holder keeps serving with no claim and no deadline, and
  the adoption can reuse its epoch, so two nodes serve at one epoch.
  Rejected after the #409 gate found it.
- **Rotation: accept `retired` keys at the destination's claim.** It would
  remove the stall. But a key retired because it was suspected of exposure
  could still start new handovers, and retirement is how an operator stops
  a key from signing. Rejected.

## Consequences

- **The #409 gate** runs on these rules. The counterexample is a permanent
  regression test that fails on the ADR 0045 rule and passes on this one.
  The leaked-key and rotation classes have such tests too. The W1 pull
  request and its gate document report the evidence.
- **Readers** look up one operator key per record, `(g, received − 1)`,
  instead of three.
- **Transactions.** The operator tool's write compares one key per node,
  like the destination's claim. The node limit that etcd's `max-txn-ops`
  sets is the same as for the claim, documented with the W1 evidence.
- **Storage** grows with the number of nodes that keep a record of a graph,
  not with its history; the review note sizes it.
- **Operations.**
  - Each node keeps a signed log, which must be backed up with its key.
  - Rotation may need a re-sign before retirement.
  - Revocation needs the key's owner. For each receipt the owner cannot
    confirm, the operator must confirm the holder, or stop it and adopt
    the graph.

  `docs/cluster-deployment.md` gets the commands when this is implemented.
- **ADRs 0038 to 0044 (#415, unmerged).** Manual promotion (ADR 0042)
  writes its record under decision 1. ADR 0038 decision 9 lists
  `/knotrel/admin/operator/` instead of the three keys of ADR 0045. ADR 0043
  is affected by a separate gate finding, reported on #415.
- **ADR 0045** gets a status line pointing here. Its accepted text is not
  rewritten.
