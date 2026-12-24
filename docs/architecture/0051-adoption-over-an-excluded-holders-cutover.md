# ADR 0051: adoption over an excluded holder's cutover

Status: Accepted on 2026-12-24, for
[#409](https://github.com/knotrel/knotrel/issues/409) (1.8.0), through the
release coordinator. The coordinator described the change as: the operator
may assign the graph to another node only after **excluding the lost node
completely**; a node that is only unreachable still blocks it. The
maintainer's answer, verbatim: "Approvo, correggi la regola con la nuova
ADR" ("I approve; fix the rule with the new ADR"). The maintainer accepted
this text the same day, asked "Approvi il testo della ADR 0051, la firma del
nodo per gli spostamenti e l'aggiunta della nuova prova con le 8 finestre al
piano della 1.8.0?" ("Do you approve the text of ADR 0051, the node
signature for moves and the addition of the new test with the 8 windows to
the 1.8.0 plan?"), with the answer, verbatim: "approvo" ("I approve").

It amends, on control-plane layout 2 only:
- [ADR 0026](0026-ownership-epochs-and-fencing.md) decision 3, the claim
  condition "no migration of the graph to be in cutover", for an adoption;
- [ADR 0031](0031-owner-loss-and-catalog-cleanup.md), adoption of a lost
  owner's graph, for the same case.

The text of those ADRs is not changed; each gets a status pointer to this
one. Layout 1 is unchanged.

Related: [ADR 0028](0028-planned-migration-and-bounded-cutover.md) (the
cutover), [ADR 0037](0037-per-node-write-isolation.md) decision 3 (who
writes each transition), [ADR 0047](0047-operator-records-by-epoch.md)
decision 2 (operator records), the combined exclusion of section 9.1 of
the [gate document](../design/layout2-model-gate.md).

## Context

An adoption is a claim, and a claim requires that no migration of the
graph be in cutover (ADR 0026 decision 3). On layout 1 any node may abort a
cutover once its bound has passed (ADR 0028 decision 5), so a lost source's
cutover does not last. On layout 2 only the source writes its migration
record (ADR 0037 decision 3). A source lost for good during a cutover
therefore leaves a record that nobody can end, and its graph can never be
adopted: the operator's only way back to service is blocked.

## Decision

An adoption on layout 2 may go ahead over the open cutover of the previous
holder's own migration if all of these hold:

1. **The exclusion is complete.** The operator assigned the adoption after
   the previous holder's exclusion was complete (section 9.1: write role
   revoked, then lease revoked, then the wait). The operator tool writes an
   adoption record only after that, so the record is the proof.
2. **The adoption's transaction compares the proof.** The adopter's
   transaction compares the operator record that names it, the previous
   holder's graph record and its migration record. If any of them changed
   since the adopter read it, nothing is written.
3. **Nothing else changes.** A holder that is only unreachable, or whose
   exclusion is not complete, still blocks the adoption. Every other claim
   condition, and every claim that is not an adoption, is unchanged.

No key, value or format is added.

**What gives safety.** The claim and lease rule: an adoption, like every
claim, requires the previous holder's claim to be gone, and a node serves,
reads included, only while it holds its claim and its local lease deadline
has not passed (`ClusterNode::serves`). The exclusion's lease revoke removes
the claim at once, before that deadline; the exclusion's wait outlasts it.
So the wait is what makes the adoption safe, and nothing in the protocol
protects against a skipped or shortened exclusion: only the operator tool
does, by writing the adoption record only after the wait. The compares are a
further guard of a narrower kind: they keep the old holder's commit and the
adoption from both applying, nothing more.

**Why a commit by the old holder and the adoption can never both
succeed.**
- Once the exclusion is complete, the old holder has no write role, so etcd
  refuses any commit it sends, even one sent before the exclusion.
- If the commit applied before the adoption's transaction, that transaction
  compares the old holder's migration record and graph record. Both changed
  when the commit applied, so the adoption writes nothing. The destination
  then takes the graph over as usual.
- If the adoption applied first, the old holder can no longer write. A
  commit it built before the exclusion compares its own claim, which the
  lease revoke deleted, so it fails even if the holder's role is restored
  later. A holder that restarts no longer sees its move: readers show the
  current holder's records, and the adopter's epoch is above its own.

**What each guard is worth** (the #409 model gate, which models the reads a
source serves during a cutover; details and counts in section 12.4 of the
[gate document](../design/layout2-model-gate.md)):
- **Without the exclusion condition** (an adoption as soon as the holder is
  unreachable): caught (P1a). The operator's lease revoke removes the claim
  at once, but a partitioned source still serves reads until its local
  deadline. Adopting before the exclusion's wait makes two nodes serve.
- **Without the compares alone:** not caught. The excluded holder has no
  write role, so nothing it sends applies; given the exclusion, the compares
  are redundant. They matter only if the old holder could still write after
  the exclusion, for example a role revoke that did not apply, which the
  model does not represent: then they keep its commit and the adoption from
  both applying. They do not make a skipped exclusion safe: the mutant
  without the exclusion keeps the compares and is caught. A clock three
  times outside the bound ρ produced no violation, with or without them.
- **Without the exclusion condition and the compares:** caught (P1a), as
  without the exclusion.
- **Without the claim condition, the exclusion and the compares:** caught
  (P1a). With the exclusion put back, not caught: the exclusion alone
  prevents it. With the compares put back, caught: the compares alone do
  not.

The approved rule keeps both guards.

**A record that outlives the exclusion.** The adoption record stays until
the adopter uses it or the operator cleans it up, also if the operator
readmits the old holder first. That is safe, because the record can be used
only while the old holder holds no claim, and never once it has claimed
again:
- while its own cutover is open, the old holder cannot claim the graph
  (the cutover refusal applies to it, as it is not adopting);
- if it aborts its move and claims again, its claim moves the graph's epoch
  past the record's, so the adoption fails (`EpochMismatch`) and the record
  can never be used again;
- if it commits its move first, the graph is the destination's and the
  adoption fails (`NotOwner`); the destination takes it over as usual;
- if the adoption applies first, the restarted holder no longer sees its
  move, and a commit it built before the exclusion fails its compares
  (above);
- an adoption after the old holder rejoined or aborted, without claiming,
  is an adoption of a graph nobody holds, as before this decision.

Section 12.3 of the gate document lists the scripted cases; a real-etcd
test covers the first three orders.

**The abandoned move.** After the adoption, readers no longer show the old
holder's migration (ADR 0037: only the current holder's record, or the
committed record its receipt names). The destination drops its copy, its
token and its reserved place, as it does after any adoption.

## Alternatives considered

- **Document it as a limitation.** It leaves no way back to service for a
  graph whose source is lost during a cutover. Rejected.
- **An operator record that aborts the cutover.** It needs a new kind of
  operator record and a new transition, for the same proof. Rejected as
  larger.
- **Let any node abort after the bound, as on layout 1.** It breaks ADR 0037
  decision 3: a node would write another node's record. Rejected.

## Consequences

- Safety rests on the exclusion's wait: it must not be shortened or
  skipped, and nothing in the protocol detects that it was. The operator
  tool enforces it: `assign-adoption` excludes the
  node and waits `EXCLUSION_WAIT` (TTL × (1 + ρ) = 10,100 ms) after both
  revocations applied before it writes the adoption record
  (`knotrel-cluster`, `etcd/layout2/cli.rs`, `excluded`).
- The recovery of a graph whose owner was lost mid-move is the same as for
  any lost owner (`assign-adoption`, then the adoption route), described in
  the [deployment guide](../cluster-deployment.md#when-a-node-is-lost).
- The model gate checks the rule with a scripted scenario (the holder
  excluded during a cutover, reachable or partitioned; committing first;
  losing its commit's answer; partitioned or down without an exclusion),
  the mutants above, and a new run at its documented bounds with no
  violation (section 12 of the gate document).
- Real-etcd tests cover a holder whose commit is refused after its
  exclusion and whose graph is then adopted over the cutover, an adoption
  record that outlives the exclusion, the replay of the scripted runs, and
  a server whose source is lost during the cutover.
