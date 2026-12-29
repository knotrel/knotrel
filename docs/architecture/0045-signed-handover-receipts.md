# ADR 0045: signed handover receipts for per-node write isolation

Status: Proposed on 2026-12-17 for
[#409](https://github.com/knotrel/knotrel/issues/409). On 2026-12-17 the
maintainer approved the direction, signed handover receipts, after the #409
model gate found a flaw in ADR 0037 decision 4. The maintainer approved this
ADR on 2026-12-18. The #409 model gate still applies before any etcd work, and
W1 must also:
- check the missing-compare mutation in the destination's claim, with other
  actors interleaved between a read and its transaction;
- check signatures across key rotation, revocation and compromise;
- state the node limit that etcd's `max-txn-ops` sets on the destination's
  claim;
- record the P2 limitation (decision 8) and the trust assumptions;
- track the decision that automatic failover needs before #412.

Implemented for 1.8.0 with [ADR 0037](0037-per-node-write-isolation.md),
except step 2 of the rotation in decision 3 (see the note of 2026-12-25).

Note of 2026-12-25 ([#409](https://github.com/knotrel/knotrel/issues/409)):
1.8.0 does not reload the signing key file. A node reads
`KNOTREL_CLUSTER_SIGNING_KEY_FILE` only at startup, so rotation step 2 is a
restart of the node on its new key file, after the operator registered the
new key and before retiring the old one
([rotating a node's signing key](../cluster-operations.md#rotating-a-nodes-signing-key)).
Rotation step 3 and revocation follow ADR 0047. The decision text below is
unchanged.

Decision 2.3 (operator records), and the rotation and revocation points of
decision 3 with its statement of when revocation is needed, are superseded
by [ADR 0047](0047-operator-records-by-epoch.md) (operator records by graph
and epoch).

It supersedes [ADR 0037](0037-per-node-write-isolation.md) decision 4 (who
readers believe). It amends the handover, deletion and tenant-count points of
ADR 0037 decision 3, and the parts of ADR 0037 decision 6 that depend on
decision 4. The other decisions of ADR 0037 stand.

The flaw, its counterexample, the model check of this design and the impact
on ADRs 0038 to 0044 are in the
[review note](../design/adr-0045-receipt-model/README.md).

Related: [ADR 0026](0026-ownership-epochs-and-fencing.md) (the invariants
kept), [ADR 0028](0028-planned-migration-and-bounded-cutover.md) (the
handover), [ADR 0031](0031-owner-loss-and-catalog-cleanup.md) (adoption),
[ADR 0033](0033-node-identity-and-certificate-binding.md) (identity,
rotation, revocation), [ADR 0034](0034-internal-listener-mutual-tls.md)
(internal certificates), [ADR 0035](0035-per-node-etcd-authentication.md)
(per-node etcd users).

## Context

ADR 0037 gives each node write access only to `/knotrel/n/<id>/`. Its
decision 4 accepts a node's record for a graph when one of two things
justifies it:
- the previous owner's record hands the graph to the node;
- the node's own creation mark.

Both kinds of evidence outlive the node's own handover:
- the creator's mark stays for the graph's whole life;
- the previous owner's handing record stays until that node owns the graph
  again.

So a compromised former holder N can take back a graph it handed away. It
rewrites its own handing record into an owning record and writes a claim,
using only keys under its own prefix:
- N's record is still justified, by its creation mark or by its
  predecessor's stale handing record;
- the honest current owner loses its justification, because N's handing
  record is gone;
- readers name N as the owner.

The current owner still holds its claim and serves. That breaks:
- P1: two owners serve;
- P3: acknowledged writes on the honest owner are not in N's stale copy;
- P4: N changed another node's graph.

No reader rule over the same keys can fix this. Every key has exactly one
writer, so the evidence of N's handover is only in N's namespace, where N
can erase it, or in the receiver's, where a receiver could forge it. A state
after N's attack equals a state where N is honest and the receiver forged
its claim. The review note shows both the attack and this equivalence.

The evidence must be something the receiver keeps and cannot forge: a
signature by the node that handed the graph over.

## Decision

1. **The source signs a receipt for each handover.**
   - **At commit,** the source signs a receipt (decision 4). The receipt is
     part of its handing record `n/<src>/graphs/<graph>`, which holds:
     - the destination;
     - the handed epoch e;
     - the confirmed position P (ADR 0028).
   - **Before it claims,** the destination verifies the receipt.
   - **When it claims,** the destination's claim transaction writes its own
     record `n/<dst>/graphs/<graph>`, at received epoch e + 1. The record
     holds a byte-identical copy of the receipt.
   - **How long the receipt lasts.** It stays as long as that record does.
     Once a later holder's record is visible, the source may delete its
     handing record: nothing depends on it any more.

2. **Who readers believe** (replaces ADR 0037 decision 4).
   - **Justification.** A node x's record for graph g counts only when its
     epoch is at least its received epoch, and one of these justifies it:
     1. **Creation:** received epoch 0, and x's creation mark has the
        oldest creation revision among all marks for g.
     2. **Receipt:** the record holds a receipt with all of these
        properties:
        - it verifies under a registered key of its source (decision 3);
        - it names this cluster, g and the record's tenant;
        - its destination is x, and its source is another node;
        - its handed epoch e is at least the source's received epoch;
        - the record's received epoch is e + 1.
     3. **Operator record:** `/knotrel/admin/adoptions/<g>`,
        `/knotrel/admin/promotions/<g>` (ADR 0037 Q11) or
        `/knotrel/admin/anchors/<g>` (decision 3) names x and an epoch e,
        and x's record was received at e + 1.
   - **The current record.** Among the justified records of g, the current
     one has the highest received epoch. Its node is the owner, and its
     epoch is the catalog epoch E. If two justified records share the
     highest received epoch, the graph is **contested**:
     - it has no owner and is served by no one;
     - readers count it in a metric, and audit it.

     Contested is reachable only when one source signed receipts to two
     destinations at the same epoch, and both stored them. Honest
     destinations exclude each other by decision 5, so only a compromised
     holder can cause it, and only for its own graph.
   - **Claims.** A claim counts only when it is the current record's
     node's claim at E. Readers and every "no claim" condition ignore all
     other claims.
   - **Why the highest received epoch is the owner.** A holder signs at an
     epoch at least its received one. So received epochs strictly grow
     along a graph's history, and the honest current holder has the highest
     received epoch among all genuine justifications. Then:
     - **A former holder** keeps at most its old justification, at a lower
       received epoch. It cannot remove the receipt it signed, which is in
       the next holder's namespace.
     - **A forger** needs a receipt signed by another node, naming it, at a
       higher epoch, and cannot make one.
     - **A replayed receipt** fails on its graph, tenant, cluster or
       destination, or loses on its received epoch.

3. **Signing keys.**
   - **One Ed25519 signing key per node,** separate from its TLS keys.
     - **Generation.** A Knotrel command generates it on the node from the
       operating system's random source. It writes a PKCS#8 file readable
       only by the server's user, like the TLS keys of ADR 0034.
     - **Custody.** The private key never leaves the node and is never
       written to etcd.
   - **The public key is registered by the operator** at
     `/knotrel/admin/keys/<node>/<kid>`, where kid is the first 16 bytes of
     the SHA-256 of the public key. The record holds the algorithm
     (`ed25519`), the public key and a state: `active`, `retired` or
     `revoked`.
     - It is written with operator credentials, in the same provisioning
       step that creates the node's etcd user and role (ADR 0035).
     - A node cannot write it, so a node cannot register a key for another
       node, or remove a key it used.
     - A node refuses to start when its key is not registered as `active`.
   - **Who signs and who verifies.**
     - **Signs:** only the source of a handover, at commit.
     - **Verifies:** the destination before it claims; every reader that
       evaluates a justification (decision 2); the layout upgrade tool when
       it checks its manifest (ADR 0037 decision 9).
   - **Why not the internal certificate's key** (ADRs 0033 and 0034):
     - **Lifetime.** Certificates live for days (ADR 0033 decision 2). A
       receipt justifies its holder for as long as the holder keeps the
       graph, months or more.
     - **Identity.** A certificate binds a host, through a live
       registration (ADR 0033 decision 3, Q2), not the node ID. A reader
       must verify a receipt whose signer has no live registration any
       more.
     - **Independence.** ADR 0034 allows `off`. Receipts must not make
       layout 2 depend on mutual TLS.
     - **Key separation.** A TLS key signs handshakes, with an algorithm
       the operator's PKI chooses. Signing protocol statements with it is
       cross-protocol reuse. Verifiers would also need every algorithm the
       PKI might use.

     The operator registry reuses a trust root that ADR 0037 decision 6
     already trusts, the operator records, and needs no X.509 parsing.
   - **Rotation.**
     1. The operator registers a new key as `active`.
     2. The node loads its new key file within the reload interval of ADR
        0033 decision 4, and signs with it from then on.
     3. The operator marks the old key `retired`.

     A `retired` key still verifies the receipts it signed, so nothing is
     signed again. A destination refuses a new receipt signed by a key that
     is not `active`. The operator tool deletes a retired key only when no
     stored receipt names its kid.
   - **Revocation** marks a key `revoked`. Receipts it signed no longer
     verify.
     - **The risk.** Revoking alone would leave the records those receipts
       justify without justification. An earlier holder could then become
       current again.
     - **So revocation is an operator-tool procedure:**
       1. For every graph whose current record is justified by a receipt
          under that key, write `/knotrel/admin/anchors/<g>`, naming the
          holder and its received epoch.
       2. Only then mark the key `revoked`.

       The holders keep their graphs.
     - **When it is needed.** Excluding a compromised node (ADR 0033
       decision 6) needs no revocation. Its key signs only receipts that an
       honest destination stores during a handover it accepted, which is
       only for graphs the node currently owns. Revoking ownership ends
       that. Revocation is for a key exposed without the node being
       excluded. Under the one-attacker assumption of ADR 0037 decision 6,
       exploiting such a key would also need another node's etcd user, so
       revocation is defense in depth.

4. **What is signed.**
   - **The signature.** Ed25519 (RFC 8032), pure, over the exact bytes of
     a canonical encoding:
     - fields in the fixed order below, none optional;
     - integers as unsigned 64-bit big-endian;
     - text as a 32-bit big-endian length followed by its UTF-8 bytes.
   - **The fields, in order:**
     1. the domain tag `knotrel/v1/handover-receipt`. Any other statement
        Knotrel ever signs uses another tag;
     2. the cluster's layout identifier: a random identifier that the
        layout upgrade writes once into `/knotrel/admin/layout`. An etcd
        snapshot restores it, and another cluster has another one;
     3. the layout version (2);
     4. the graph ID;
     5. the tenant ID;
     6. the source node ID;
     7. the destination node ID;
     8. the handed epoch e;
     9. the source's received epoch;
     10. the move ID: the etcd create revision of the source's migration
         record, unique within the cluster;
     11. the confirmed position P;
     12. the SHA-256 of the source's record body, without the receipt: the
         binding to the handing record;
     13. the signing key's kid.
   - **What the destination checks before it claims:**
     - the payload equals the handing record and its own migration;
     - the kid is `active`;
     - the signature verifies.
   - **What each field excludes:**
     - another graph, tenant or cluster: fields 2, 4 and 5;
     - another epoch: fields 8 and 9, and decision 2;
     - another move at the same epoch: field 10;
     - another destination: field 7, plus decision 2's requirement that the
       receipt sits in the destination's own record;
     - a changed handing record: field 12;
     - a key substitution: field 13;
     - any other kind of statement: field 1;
     - a reflection, with source equal to destination: refused by
       decision 2.

5. **The destination's claim** (amends ADR 0037 decision 3, handover).
   - **What it requires.** One transaction, by the destination, that
     requires:
     - the reader's current record for the graph to be the source's
       handing record, naming the destination at e, with a valid receipt;
     - no claim of the source;
     - no claim of its own.
   - **What it compares.** The modification revision of every record of
     the graph that the reader read, in every node's namespace, and of the
     operator records for the graph.
   - **Why the reader's view is required.** "The source's record hands the
     graph to me" alone is not enough: a former holder could write such a
     record for a graph it no longer owns. The model check shows that this
     makes an honest destination a second owner.
   - **Its epoch.** The destination takes epoch max(e, the highest epoch
     it observed for the graph) + 1, with received epoch e + 1.

6. **Deletion and creation** (amend ADR 0037 decision 3).
   - **Deletion.** The owner turns its record into a tombstone that keeps
     its justification. Readers treat a current tombstone as a deleted
     graph.
   - **Creation.** A creation requires that no record, mark or tombstone
     for the graph ID exists in any namespace, so a graph ID is never
     reused.
   - **Cleanup.** Only the operator tool, with root, removes a tombstone,
     together with every other key of that graph ID. A creation mark
     written earlier by another node can therefore never revive a deleted
     graph.

7. **Tenant counts** (amends ADR 0037 decision 3).
   - **The counters stay.** Each creation compares every node's counter
     for the tenant, so the quota is exact among honest nodes.
   - **The new bound.** A node's counter counts for at most the number of
     current records it holds in that tenant. An inflated counter blocks
     nothing.
   - **What a compromised node can still do.** It can use up a tenant's
     quota only by creating real graphs on itself. Those graphs are
     visible, attributable to it, and removable by the operator.
   - **The residual of ADR 0037 decision 6.** "N can lie about its own
     tenant counts" becomes: N can take quota in any tenant, but only
     through graphs it creates on itself.
   - **Open for W2.** How the bound is computed and cached is settled in
     the #409 work package.

8. **What a compromised node can still do** (amends ADR 0037 decision 6).
   - **Graphs N owned before.**
     - **What changes.** Rewriting its old handing record no longer has any
       effect: the next holder's justification is in that holder's own
       record. ADR 0037's "unavailability" outcome disappears.
     - **What stays.** N keeps the data it once held.
   - **Graphs N owns.** Everything in ADR 0037 decision 6 stays. In
     addition, N can:
     - make the graph contested, by signing two receipts at one epoch;
     - show a lower epoch in its own record, but never below its received
       epoch.

     The next honest holder still starts above every epoch it observed
     (decision 5). P2 is guaranteed only while the graph is held by honest
     nodes.
   - **Automatic failover** (ADR 0042 decision 6) is not covered by this
     ADR. Justifying it by the previous owner's own record has the same
     flaw. The review note shows that a leader-signed in-sync set alone
     does not close it. It needs its own decision before #412.

## Alternatives considered

- **A different reader rule over the same keys** (highest epoch, highest
  received epoch, contested on any conflict). Impossible: the state after
  the attack equals a forgery state, so a reader must either give the graph
  to the former holder, give it to a forger, or let any node make any graph
  unavailable. Rejected.
- **Witnesses.** Other nodes record each handover they watch, and readers
  require a receipt confirmed by a third node. This is sound with one
  attacker, but:
  - it needs at least three nodes, so two-node clusters cannot use it;
  - every witness must be up at each handover;
  - each handover costs more writes, and readers get more complex.

  Rejected.
- **An operator record for every change of owner.** Sound, but every move,
  drain and graceful release would need operator credentials, which puts
  root in the data path. Rejected. It stays for adoption and manual
  promotion (ADR 0037 Q11), and for revocation anchors.
- **The internal certificate's key, or signing certificates from the
  operator's PKI with the node ID inside.** Rejected for the reasons of
  decision 3. The second also needs an X.509 parser and node-ID names,
  which ADR 0033 Q2 rejected.
- **Write-once permissions in etcd.** etcd roles grant read or readwrite on
  ranges. A key that only its writer can create but never overwrite does
  not exist. Rejected.
- **`ed25519-dalek`.** Well established, but it adds a dependency tree.
  `ring` 0.17.14 is already in `Cargo.lock` through `rustls`, so receipts
  use `ring::signature` (Ed25519) and `ring::digest` (SHA-256).

## Consequences

- **The #409 gate** checks P1 to P5 with this reader rule. The approved
  criteria do not change. The model must also cover:
  - receipts and the reader rule;
  - every replay case of decision 4;
  - key rotation and revocation with anchors.

  The model check in the review note is evidence for this ADR, not the
  W1 gate.
- **Costs.**
  - **Cryptography.** One signature per handover on the source. One
    verification at the destination. One per receipt a reader evaluates,
    cached by key and modification revision, so in steady state one per
    handover per node, and one per receipt-justified graph at startup.

    | Operation | Measured | Implied at startup |
    | --- | --- | --- |
    | Sign | 10 to 15 µs | — |
    | Verify | 30 to 52 µs | 3 to 5 s for 100,000 receipt-justified graphs, single-threaded |

    Measured once with `ring` 0.17.14 on a development Apple M3 shared with
    other workloads, over a 320-byte message. W2 measures again on the qualification setup, together with
    creation and claim latency against layout 1 (ADR 0037).
  - **Storage.** About 0.5 KB per graph for the receipt in the holder's
    record, while the source's handing record exists. 32 bytes per node per
    key in the registry. One tombstone per deleted graph until the operator
    removes it.
  - **Transactions.** The destination's claim compares one record per node
    (decision 5). etcd limits operations per transaction (`--max-txn-ops`,
    default 128). That bounds the cluster size unless the operator raises
    the limit. W2 measures it and documents it in the deployment guide.
  - **Dependencies.** No new crate. `knotrel-cluster` uses `ring` directly,
    at the version already locked.
  - **Operations.** More operator work:
    - a signing key per node, generated and registered at provisioning;
    - the rotation and revocation procedures;
    - the upgrade tool also writes the layout identifier and the key
      registry;
    - a metric and audit events for contested graphs and failed
      verifications.

    `docs/cluster-deployment.md` gets the commands when this is
    implemented.
- **ADRs 0038 to 0044 (#415, unmerged).**
  - ADR 0042 decision 6 must take manual promotion's lasting justification
    from the operator record alone. Its automatic-failover row stays open.
  - ADR 0043 decision 4, "a claim counts only at E", is already part of
    decision 2 here.
  - ADR 0038 decision 9 adds the receipt field, `/knotrel/admin/keys/` and
    `/knotrel/admin/anchors/` to its keys.

  The review note lists each point.
- **ADR 0037** gets a status line pointing here. Its accepted text is not
  rewritten.
