# ADR 0037: per-node write isolation in the control plane

Status: **Proposed** on 2026-12-17, as the protocol direction for
[#409](https://github.com/knotrel/knotrel/issues/409) (milestone 1.9.0). The
maintainer approves the direction now. The final decision comes with #409,
after the protocol is checked in the deterministic in-memory control plane
and before any etcd change. Issues: [#402](https://github.com/knotrel/knotrel/issues/402),
[#333](https://github.com/knotrel/knotrel/issues/333) part 2. Nothing in this
ADR is implemented. Open questions: Q10 and Q11.

Related: [ADR 0026](0026-ownership-epochs-and-fencing.md) (the invariants
kept), [ADR 0028](0028-planned-migration-and-bounded-cutover.md) (migration),
[ADR 0030](0030-graph-creation-in-cluster-mode.md) (creation),
[ADR 0031](0031-owner-loss-and-catalog-cleanup.md) (adoption),
[ADR 0035](0035-per-node-etcd-authentication.md) (etcd users),
[ADR 0033](0033-node-identity-and-certificate-binding.md) (identity).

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

## Decision (proposed direction)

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
   1.8.0: ADR 0035, "Verification", case 5). Each transition is therefore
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
     4 is unchanged. Keep-alives by another node (ADR 0035, case 11) can delay
     an expiry, but cannot extend the owner's own deadline. They cost
     availability, never a second owner.
   - **Epochs only grow.** The destination's epoch is the handed epoch plus
     one, compared in the same transaction.
   - **Confirmed commits are kept.** P is in the source's handing record, and
     the destination verifies it before it claims (ADR 0028).
   - **Commit and abort exclude each other.** Both are transitions of the
     source's record, guarded by its revision.
6. **What a compromised node can still do:**
   - disrupt graphs it owns or previously owned. It can rewrite its handing
     record, which leaves the current owner's record without justification:
     unavailability, not a second owner;
   - lie about its own tenant counts;
   - read every key;
   - keep other nodes' leases alive;
   - bind its own keys to another node's lease. That node's graceful lease
     revocation then fails, because it lacks write on those keys, and it
     falls back to expiry.

   It can no longer take a graph, rewrite another node's claim, make itself
   a move's destination, or delete another owner's graph.
7. **Cost.**
   - A new control-plane layout, so an opt-in upgrade of the cluster's etcd
     data, recorded by a layout version key (Q10).
   - Creation and quota checks that grow with the number of nodes.
   - A watch over every `n/*/graphs/` key for routing.
   - The roles of ADR 0035 become one role per node, `readwrite` on
     `/knotrel/n/<id>/`, plus `knotrel-read`.
8. **Room for replication** ([#403](https://github.com/knotrel/knotrel/issues/403)).
   Any per-graph state a replica holds, such as its position or its own
   claim, lives under the replica's own namespace (for example
   `n/<id>/replicas/<graph>`). The same rule applies: a replica's promotion
   is justified only by a record of the current owner, or by an operator
   record. The replication ADRs, numbered from 0038, define those records.

## What #409 must deliver before this direction becomes a decision

- The protocol on the in-memory control plane, with the existing
  fault-injection tests plus a compromised-node actor that writes anything
  under its own name.
- The data upgrade path (Q10) and its rollback.
- Measurements of creation and claim latency against the layout of 1.8.0.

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

- With #409, threat model C2 is closed and T8.10 shrinks to the node's own
  graphs.
- ADRs 0026, 0028, 0030 and 0031 are amended by #409 when it is decided.
  This ADR only proposes the direction.

## Open questions for the maintainer

| Q | Alternatives | Recommended |
| --- | --- | --- |
| Q10 | Data upgrade: an offline rewrite with every node stopped, or an online period in which nodes read both layouts | Offline rewrite |
| Q11 | Adoption: through an operator etcd user writing `/knotrel/admin/`, or a node keeps the right to adopt | Operator user |

The reasons and the operational consequences of each alternative are in the
PR description of [#414](https://github.com/knotrel/knotrel/pull/414).
