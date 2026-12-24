# ADR 0051: adoption over an excluded holder's cutover

Status: Approved by the maintainer on 2026-12-24 for
[#409](https://github.com/knotrel/knotrel/issues/409) (1.8.0), through the
release coordinator. The coordinator described the change as: the operator
may assign the graph to another node only after **excluding the lost node
completely**; a node that is only unreachable still blocks it. The
maintainer's answer, verbatim: "Approvo, correggi la regola con la nuova
ADR" ("I approve; fix the rule with the new ADR"). The #409 model gate is to
be run again; its result is recorded in the
[gate document](../design/layout2-model-gate.md).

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

**Why a commit by the old holder and the adoption can never both
succeed.**
- Once the exclusion is complete, the old holder has no write role, so etcd
  refuses any commit it sends, even one sent before the exclusion.
- If the commit applied before the adoption's transaction, that transaction
  compares the old holder's migration record and graph record. Both changed
  when the commit applied, so the adoption writes nothing. The destination
  then takes the graph over as usual.
- If the adoption applied first, a commit could only apply against a record
  that is no longer current. The reader ranks records by their received
  epoch, and the adopter's record is above the old holder's. And the old
  holder cannot write anyway.

**Why the exclusion is still required, not just the compares.** During a
cutover the source keeps serving reads while it holds its claim (ADR 0028
decision 5). A source that is only unreachable may still hold its claim
and serve reads. The exclusion revokes its lease, which ends the claim, and
its wait outlasts the node's local deadline.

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

- The recovery of a graph whose owner was lost mid-move is the same as for
  any lost owner (`assign-adoption`, then the adoption route), described in
  the [deployment guide](../cluster-deployment.md#when-a-node-is-lost).
- The model gate checks the rule with a scripted scenario (holder excluded
  during a cutover, before and after its commit, partitioned, and with an
  incomplete exclusion) and counts the adoptions refused in a cutover.
- A real-etcd test covers a source lost during the cutover.
