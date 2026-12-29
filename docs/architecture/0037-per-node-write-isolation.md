# ADR 0037: per-node write isolation in the control plane

Status: Accepted on 2026-12-24. Proposed on 2026-12-17 in [#414](https://github.com/knotrel/knotrel/pull/414),
as the protocol direction for [#409](https://github.com/knotrel/knotrel/issues/409)
(also [#402](https://github.com/knotrel/knotrel/issues/402) and
[#333](https://github.com/knotrel/knotrel/issues/333) part 2). On 2026-12-17
the maintainer approved the direction and made #409 a priority for 1.8.0. The
maintainer chose option A for Q10 (an offline data upgrade) and Q11 (an
operator record for adoption and manual promotion), and set the requirements
of decision 9 for the upgrade. The impact on 1.8.0 is analyzed on #414.

The protocol was checked on the deterministic in-memory control plane
([#436](https://github.com/knotrel/knotrel/pull/436)), then implemented for 1.8.0 as
control-plane layout 2: the etcd backend
([#440](https://github.com/knotrel/knotrel/pull/440)), the server
([#442](https://github.com/knotrel/knotrel/pull/442)) and the upgrade tool with the
operator commands ([#441](https://github.com/knotrel/knotrel/pull/441)). The maintainer
gave final approval on 2026-12-24. The qualification on a real etcd is still
required before the release (#409).

Decision 4 (who readers believe) is superseded by
[ADR 0045](0045-signed-handover-receipts.md) (signed handover receipts),
which also amends the handover, deletion and tenant-count points of
decision 3 and the parts of decision 6 that depend on decision 4.

Related: [ADR 0026](0026-ownership-epochs-and-fencing.md) (the invariants
kept), [ADR 0028](0028-planned-migration-and-bounded-cutover.md),
[ADR 0030](0030-graph-creation-in-cluster-mode.md),
[ADR 0031](0031-owner-loss-and-catalog-cleanup.md),
[ADR 0033](0033-node-identity-and-certificate-binding.md),
[ADR 0034](0034-internal-listener-mutual-tls.md),
[ADR 0035](0035-per-node-etcd-authentication.md),
[ADR 0038](0038-per-graph-replication-protocol.md) to ADR 0042, [ADR 0043](0043-leader-liveness-key-for-fencing.md) (proposed liveness key).

## Context

With ADR 0035 each node has its own etcd user, but it can still write claims,
catalog entries, moves, tokens, tenant counts and reservations of every
graph. Those keys are named after a graph or a tenant, not a node. A
compromised node can therefore:

- rewrite owners and epochs;
- forge a claim for another node, bound to that node's lease;
- record a move of any graph to itself and receive its data and ownership
  through the normal protocol;
- delete catalog entries.

The question #402 asked: can a protocol in which each node writes only its
own keys keep the invariants of ADR 0026?

## Decision

**Yes, with a changed key layout and three rules about who may write a
transition.**

1. **Layout.**
   - Every key a node writes lives under `/knotrel/n/<id>/`, and each node's
     user may write only that prefix. The trailing `/` keeps `n1` from
     covering `n10`.
   - Every node may read the whole prefix.
   - An operator user, not a node, writes `/knotrel/admin/`.
2. **Cross-namespace transactions.** An etcd transaction may compare keys
   the user may only read, and write the keys it may write (checked for
   1.8.0: the etcd results in the context of ADR 0035). Each transition is therefore
   one transaction by one node, written under its own name and guarded by
   comparisons on other nodes' keys.
3. **Who writes each transition.**
   - **Claims and re-claims**, by the owner:
     - `n/<owner>/claims/<graph>`, bound to the owner's lease. etcd deletes
       it at expiry, which needs no permission;
     - the owner's record `n/<owner>/graphs/<graph>`, which holds the epoch
       and the epoch at which the owner received the graph.
   - **Handover (migration):**
     - the source writes `n/<src>/graphs/<graph>` = handed to
       (destination, e, P), and releases its claim;
     - the destination claims e + 1 in one transaction that requires the
       source's record to hand the graph to it at e, no source claim, and no
       claim of its own. This is decision 3 of ADR 0026, spread over two
       namespaces.
   - **Creation**, by the owner itself:
     - a node that receives `POST /v1/graphs` for another owner writes an
       intent under its own name, and the owner creates the record in its
       own namespace. ADR 0030 changes from "the receiving node writes the
       entry" to "the owner accepts the intent";
     - the owner keeps a creation mark `n/<owner>/created/<graph>` for the
       graph's lifetime, wherever the graph moves. For one graph ID, only the
       mark with the oldest creation revision counts, so a later forged
       creation never does.
   - **Moves, drains, deletions and record changes**, by the current owner:
     - client resource routes that change a graph (`PATCH`, `DELETE`) are
       routed to the owner like the data routes, with a 421 hint;
     - move requests are recorded by the source's owner. A node can no longer
       make itself a move's destination.
   - **Adoption** of a lost owner's graph (ADR 0031) needs an operator
     record under `/knotrel/admin/`, so a node cannot adopt on its own
     (Q11).
   - **Tenant counts and reservations** become per node
     (`n/<id>/tenants/<tenant>`):
     - a creation compares the revisions of every node's counter for the
       tenant while it writes its own, so two concurrent creations conflict
       and one retries;
     - the quota is exact among honest nodes; a compromised node can still
       lie about its own count.
4. **Who readers believe.**
   - A node's record for a graph counts only when it is justified: by the
     previous owner's record handing the graph to it at the epoch at which
     it received it, or by its own creation mark.
   - A node can write any record under its own name, but nothing it writes
     makes another node hand it a graph.
   - One link of history is enough. The previous owner's handing record
     stays until that node owns the graph again, and from then on the
     current owner's handing record justifies it.
5. **The invariants of ADR 0026.**
   - **At most one owner serving.** The claim transaction requires that the
     previous owner's claim is gone, released or expired by etcd's clock, as
     today. Claims stay lease-bound, and the local deadline rule of decision
     4 is unchanged. Keep-alives by another node (unauthorized in etcd, ADR 0035) can delay
     an expiry, but cannot extend the owner's own deadline. They cost
     availability, never a second owner.
   - **Pending: [ADR 0043](0043-leader-liveness-key-for-fencing.md)**
     (proposed design, not approved; with #409 and #412) would remove that
     availability cost. If it is approved, it amends this point in three
     ways:
     - a node's local deadline also ends with its last confirmed write of
       `n/<id>/alive`;
     - a promotion may proceed when that key has stopped changing, even
       while the old claim still exists;
     - a claim counts only at the current epoch.
   - **Epochs only grow.** The destination's epoch is the handed epoch plus
     one, compared in the same transaction.
   - **Confirmed commits are kept.** P is in the source's handing record, and
     the destination verifies it before it claims (ADR 0028).
   - **Commit and abort exclude each other.** Both are transitions of the
     source's record, guarded by its revision.
6. **Trust assumptions, and what a compromised node can still do.**
   The #409 model gate checks P1 to P5
   ([#409](https://github.com/knotrel/knotrel/issues/409)) under these
   assumptions:
   - etcd, its members and its root credentials are trusted, and so are
     the operator's PKI and the operator records under `/knotrel/admin/`;
   - the attacker holds every credential of **one** node N: its etcd user
     and password, its etcd client certificate, its internal certificate
     and its data directory. N runs arbitrary code;
   - every other node runs Knotrel's code.

   **Graphs N owns.** Here no protocol can help, because N is the only
   writer and the only server:
   - P3, no lost acknowledged commit, holds for honest owners only. N can:
     - acknowledge writes it never persisted;
     - lose, corrupt or fabricate its graphs' data, and answer reads
       wrongly;
     - hand over a corrupted copy in a migration, or report false
       replication positions and in-sync sets (ADR 0038). The destination
       checks positions and chunks against what N itself declares;
     - set the lossy-failover consent of its own graphs (decision 8);
     - refuse service.
   - P1 and P2 still hold in the control plane: N cannot create a second
     owner of its graph elsewhere, or lower its epoch. But N, as that
     owner, decides what the graph contains.
   - Its tenants are exposed: N can lie about its own tenant counts.

   **Graphs N owned before,** or was given as destination or replica:
   - rewriting its old handing record leaves the current owner's record
     without justification. That is unavailability, not a second owner;
   - N has read the data of every graph an honest owner or the operator
     sent it as destination or replica. Isolation does not undo that
     disclosure.

   **Every other graph and node.** P4 holds, apart from the residuals
   below:
   - N cannot change their owner, epoch, entries, claims, moves or replica
     sets;
   - N cannot make itself their move destination or promotion candidate;
   - N cannot impersonate another node on the internal listener
     (ADR 0034).

   **Residuals**, all about availability or reading, none of them a second
   owner:
   - N reads every key (`knotrel-read`), and keeps open watches until the
     etcd members restart (ADR 0033 decision 6);
   - N can keep any lease alive, which delays expiry and automatic
     failover (ADR 0043 proposes the fix);
   - N can bind its own keys to another node's lease. That node's graceful
     revocation then fails, and it falls back to expiry;
   - N can fill etcd's storage quota by writing under its own prefix,
     because etcd has no per-user quota. etcd then refuses writes from
     every node until the operator removes N's keys as root. The guide asks
     for a monitored quota alarm;
   - N can flood other nodes' internal listeners with connections.

   The tokens N can read, and what each one grants, are listed in
   [ADR 0033](0033-node-identity-and-certificate-binding.md) decision 7.

7. **Cost.**
   - A new control-plane layout, so an opt-in upgrade of the cluster's etcd
     data, recorded by a layout version key (decision 9).
   - Creation and quota checks that grow with the number of nodes.
   - A watch over every `n/*/graphs/` key for routing.
   - The roles of ADR 0035 become one role per node, `readwrite` on
     `/knotrel/n/<id>/`, plus `knotrel-read`.
   - **Room for the liveness key of ADR 0043.** The layout reserves
     `n/<id>/alive`, a plain key that is not bound to a lease and is written
     only by node `<id>`. The node's own role already covers it, so the key
     needs no new grant and no upgrade step: layout 2 nodes ignore it until
     ADR 0043 is approved and implemented. The upgrade tool of decision 9
     neither writes it nor checks it. ADR 0043 evaluates its cost, one etcd
     write per node per renewal interval.
8. **Replication and promotion** ([#403](https://github.com/knotrel/knotrel/issues/403),
   [ADR 0038](0038-per-graph-replication-protocol.md) to [ADR 0042](0042-promotion-and-fencing.md)).
   - **Replicas write nothing.** They hold no claim and write no key. The
     replica set and its in-sync subset are fields of the owner's record
     `n/<owner>/graphs/<graph>`, written only by the owner.
   - **A promotion is a handover without the old owner.** Readers accept
     node X's record at epoch e + 1 as justified when all of these hold:
     1. **Candidate.** The previous owner's record at epoch e lists X in its
        in-sync set. A candidate that is only in the replica set may lose
        acknowledged data, so it counts only with the consent of point 3.
     2. **Fencing.** The previous owner holds no claim: released, or expired
        by etcd's clock. ADR 0043, if approved, adds a second path.
     3. **Authorization and consent.** Who authorizes the promotion depends
        on how it is made:

        | | Manual promotion (1.9.0) | Automatic failover (1.10.0, #412) |
        | --- | --- | --- |
        | Who decides that X may take over | The operator, at the time: the record `/knotrel/admin/promotions/<graph>`, written with operator credentials, names X and e | The previous owner, in advance: its record at e lists X, and the old claim is gone |
        | A candidate outside the in-sync set (may lose data) | Only if the operator record carries `accept_data_loss` | Only if the previous owner's record at e carries the graph's consent, `replication.failover = "automatic_lossy"`, set by a record update the owner applied |
        | What a compromised node can do | Nothing without the operator's credentials | As the owner, list an accomplice or set the consent, for graphs it owns, which it can already disrupt |

     A promotion that may lose data is never justified without one of these
     two explicit consents. Each consent is recorded by an audit event.
   - **Manual promotion mirrors adoption** (point 3 of decision 3, Q11).
     Neither an automatic promotion nor a node's own record can stand in
     for the operator record.
   - **Fencing (point 2) inherits the keep-alive residual.** A compromised
     node can keep a failed owner's lease alive and so delay an automatic
     promotion. That costs availability, never a second owner. A root
     `lease revoke` ends it ([ADR 0033](0033-node-identity-and-certificate-binding.md)
     decision 6), and ADR 0043 proposes a design that removes the need.
   - The audit events of ADR 0035 decision 4 record each promotion,
     demotion, consent and change to a replica set, under the name of the
     node that performs it. Their names and extra fields are in ADR 0038
     decision 11.

9. **The data upgrade** (Q10, option A). It is offline: every node is
   stopped. It uses one operator tool that runs with etcd's root user and
   writes nothing while any lease is alive. Layout 2 runs only with
   `KNOTREL_CLUSTER_ETCD_AUTH=password`, because without authentication it
   isolates nothing. A node reads the layout version from
   `/knotrel/admin/layout` and refuses to start if it does not support it.
   1. **Before.**
      - No move, drain, adoption or promotion is in flight.
      - Every node is stopped gracefully, and no lease remains.
   2. **Verified backup.**
      - `etcdctl snapshot save`, then `etcdutl snapshot status` for its hash
        and revision.
      - The snapshot is restored into a throwaway member, and its
        `/knotrel/` prefix is compared with the live one, key by key, by
        digest.
      - The upgrade does not start until the two are equal.
   3. **Integrity check before.** The tool reads layout 1 and refuses to go
      on if:
      - an entry has no owner or epoch;
      - a claim, move or migration record remains;
      - an index entry has no graph;
      - a tenant count differs from the number of the tenant's graphs.

      It then writes a manifest of every graph: owner, epoch, tenant and
      confirmed commit. The manifest's digest is printed for the operator.
   4. **Rewrite.**
      - Each graph is written under its owner: record, creation mark and
        tenant counter.
      - Old keys are left in place, read only.
      - The layout version is written last, in a transaction that compares
        the old version.
   5. **Integrity check after.**
      - The tool rebuilds the manifest from layout 2 with the reader rules
        of decision 4, so every record must be justified.
      - It must equal the manifest of step 3, digest included.
      - On any difference, the snapshot of step 2 is restored. No node has
        started, so nothing is lost.
   6. **Roles.**
      - Each node's three roles are replaced by its role on
        `/knotrel/n/<id>/` and `knotrel-read`.
      - Only then do nodes start.
   7. **Finalize** after an observation period the operator chooses: a
      second verified backup, then the old keys are deleted.

   **Rollback** before step 7 is the same procedure in reverse:
   - stop every node;
   - take a verified backup;
   - check layout 2 and write the manifest;
   - rewrite layout 1 from the current state, with no snapshot restore:
     that would lose graphs created since, and lower epochs that nodes have
     already seen;
   - check layout 1 against the manifest;
   - restore the three roles of ADR 0035 decision 3, then start the nodes.

   Security never drops below the state before the upgrade:
   - roles are changed only while every node is stopped;
   - etcd authentication stays on throughout;
   - layout 2 never runs without it.

   Undoing the security features follows the layout rollback, in the order
   of ADR 0033 decision 8:
   1. layout 2 back to layout 1;
   2. mutual TLS off;
   3. etcd authentication off, through the rollback record of ADR 0035;
   4. older binaries.

   The implementation tests the tool on an etcd cluster with a corrupted
   manifest, an interrupted rewrite and a full rollback. It also measures
   the downtime against the number of graphs.

## Alternatives considered

- **Keep shared keys and rely on code** (1.8.0 behavior). Simple, but one
  node's credentials reach every graph. That is what #409 exists to end.
- **A per-graph etcd user**, created when a graph is created. etcd's users
  and roles are not meant for thousands of entries, and every creation would
  need root. Rejected.
- **An external authorization proxy in front of etcd**, checking writes by
  content. It adds a component that must itself be trusted and highly
  available. Rejected.

## Consequences

- **Status of cluster mode.** None of ADRs 0033 to 0037, and no release
  that implements them, makes cluster mode Stable. Promotion to Stable
  requires the production gate
  ([#413](https://github.com/knotrel/knotrel/issues/413)) to have
  actually passed, plus an explicit maintainer decision.
- With #409, threat model C2 is closed and T8.10 shrinks to the node's own
  graphs.
- ADRs 0026, 0028, 0030 and 0031 are amended by #409 when it is decided.
- An upgrade to layout 2 needs a cluster-wide outage, sized by the
  measurement of decision 9.
- **#409 must deliver before this direction becomes a decision:**
  - the protocol on the in-memory control plane, with the existing
    fault-injection tests plus a compromised-node actor that writes
    anything under its own name;
  - the upgrade tool and its rollback, tested;
  - creation and claim latency measured against layout 1.
