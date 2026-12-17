# ADR 0029: trust boundary of migration traffic

Status: Accepted on 2026-12-05 (knotrel/knotrel#292). On 2026-12-05 the
maintainer chose a private network or a service mesh for migration traffic
in v1.5.0, leaving native mTLS to
[#223](https://github.com/knotrel/knotrel/issues/223) (Q5). The same decision
requires the infrastructure's guarantees to be stated. Condition 4 amended
by the maintainer on 2026-12-07 ([amendment](#amendment-of-2026-12-07)).
Decision 1 amended for backup discovery, following the maintainer's decision
of 2026-12-17 on [#406](https://github.com/knotrel/knotrel/issues/406) that
discovery uses the internal listener
([amendment](#amendment-of-2026-12-17-backup-discovery)).
Further amendments are proposed in
[ADR 0034](0034-internal-listener-mutual-tls.md) (conditions 2 and 3) and
[ADR 0035](0035-per-node-etcd-authentication.md) (condition 4), pending approval
([pending amendments](#pending-amendments-adr-0034-and-adr-0035-proposed-on-2026-12-17)).
Issue:
[#161](https://github.com/knotrel/knotrel/issues/161).

Related: [ADR 0017](0017-authentication-and-trust-boundary.md) (trust
boundary), [ADR 0025](0025-etcd-control-plane.md) (control plane),
[ADR 0028](0028-planned-migration-and-bounded-cutover.md) (migration).

## Context

A migration sends graph data between nodes: checkpoints, snapshots and log
records. Knotrel has no native TLS. ADR 0017 already supports exposure only
under conditions the deployment guarantees, such as a gateway that
authenticates every request.

## Decision

1. **Migration traffic uses a separate internal listener.** It serves only
   migration traffic, never client routes, and is never named in a hint.
2. **What Knotrel checks.**
   - A destination accepts a transfer only for a migration recorded in the
     control plane, for that graph, epoch and destination.
   - Each migration has a random transfer token, stored in the control plane
     where only cluster nodes can read it. The token is presented on every
     transfer request, and a request with another graph, epoch or token is
     refused.
   - The checksums of the snapshot, checkpoint and log formats detect
     corruption in transit. The destination verifies P before the commit.

   The token travels on the channel, so it adds a check but does not replace
   the channel's protection.
3. **What the infrastructure must guarantee.** These are conditions of a
   supported deployment:
   1. *Reachability.* Only cluster nodes can reach the internal listener,
      through a network policy, a private network with no other tenants, or
      an interface only the nodes share.
   2. *Peer authentication.* Each end of a connection to the internal
      listener is an authorized cluster node, for example through the mTLS
      identities of a service mesh.
   3. *Confidentiality and integrity in transit.* Graph data is encrypted
      and protected against modification between nodes, by mesh mTLS or an
      encrypted overlay such as WireGuard or IPsec.
   4. *A protected control plane.* etcd is a dedicated cluster, reachable
      only over TLS with client certificates, and its client CA signs only
      Knotrel node certificates. Any node holding such a certificate can
      write any Knotrel key and read the transfer tokens
      ([amendment](#amendment-of-2026-12-07)).
   5. *Bounded clock rate.* Node clocks may differ, but their rates stay
      within the drift margin the leases assume
      ([ADR 0026](0026-ownership-epochs-and-fencing.md)).

   A deployment that does not meet them is unsupported, like exposure E4 of
   ADR 0017.

## Amendment of 2026-12-07

Decided by the maintainer on 2026-12-07. Condition 4 first said that etcd's
access rules let nodes write only their own keys and read the transfer
tokens. etcd cannot enforce that with Knotrel 1.5 (see the
[amendment of ADR 0025](0025-etcd-control-plane.md#amendment-of-2026-12-07)).
Condition 4 now requires a dedicated etcd whose client CA signs only Knotrel
node certificates, and states that any node holding such a certificate can
write any Knotrel key. Per-node key isolation is deferred to
[#333](https://github.com/knotrel/knotrel/issues/333), together with native mTLS
([#223](https://github.com/knotrel/knotrel/issues/223)).

## Amendment of 2026-12-17 (backup discovery)

Follows the maintainer's decision of 2026-12-17 on
[#406](https://github.com/knotrel/knotrel/issues/406). Decision 1 said the
internal listener serves only migration traffic. It now also serves one
read-only route for cross-node backup discovery: a node lists the backups of
one tenant in its own backup directory, optionally of one graph, for another
node that answers a client's `GET /v1/backups?scope=cluster`.

- The route answers backup metadata only (identifier, graph, tenant, kind,
  positions, completion time, size), never a backup file or graph data.
- The node that received the client request authorizes the principal
  (`graph-admin` on the tenant) before it reads anything or asks any node,
  and drops any entry outside the request from an answer.
- The route carries no transfer token: there is no move to bind it to.
  Conditions 1 to 3 of decision 3 cover it as they cover transfers. A party
  that reaches the listener could read every tenant's backup metadata, which
  condition 1 limits to cluster nodes; they already read every tenant's graph
  identifiers in the catalog.
- If [ADR 0034](0034-internal-listener-mutual-tls.md) is accepted, its
  client-certificate check on the listener applies to this route too.
- The route and its answers are specified in the internal API contract
  (`docs/openapi-internal.yaml`). Restoring from a backup another node holds
  is not part of it ([#418](https://github.com/knotrel/knotrel/issues/418)).

## Pending amendments (ADR 0034 and ADR 0035, proposed on 2026-12-17)

Not approved. ADR 0029 is amended, not superseded, because plain HTTP stays
the default.

- **From [ADR 0034](0034-internal-listener-mutual-tls.md)**, if accepted:
  - New setting `KNOTREL_CLUSTER_INTERNAL_TLS=mutual` (default `off`). It
    requires `KNOTREL_CLUSTER_ETCD_AUTH=password`.
  - The internal listener then accepts only TLS 1.3 with a client
    certificate verified against `KNOTREL_CLUSTER_INTERNAL_CA_FILE`, and
    the internal advertise URL must be `https://`.
  - Each end checks that the peer's certificate is valid for the host of the
    peer's registered internal URL: the destination checks the source, and
    the source checks the destination named in the migration record. A
    mismatch answers 403 `transfer_refused` before anything is read.
  - The checks of decision 2 stay; the transfer token becomes a second
    factor.
  - With `mutual`, condition 2 (peer authentication) and condition 3
    (confidentiality and integrity in transit) are met by Knotrel. With
    `off`, they stay conditions on the infrastructure.
  - Condition 1 (reachability) stays a condition in both modes.
  - A new condition applies with `mutual`: the internal CA signs only
    Knotrel node certificates, or is name-constrained to the nodes' hosts.
- **From [ADR 0035](0035-per-node-etcd-authentication.md)**, if accepted:
  - Condition 4 adds, with `KNOTREL_CLUSTER_ETCD_AUTH=password`, one etcd
    user per node with the roles of ADR 0035 decision 3, and etcd client
    certificates without a common name.
  - Until [#409](https://github.com/knotrel/knotrel/issues/409)
    ([ADR 0037](0037-per-node-write-isolation.md)), any node can still write
    any Knotrel key except other nodes' registrations, and read the transfer
    tokens.

## Alternatives considered

- **Native mTLS before v1.5.0.** It would make #223 a prerequisite and
  delay the release. Rejected for v1.5.0 (Q5).
- **Send migration traffic on the client listener.** Client exposure and
  node-to-node exposure would then share one trust condition. Rejected.

## Consequences

- The deployment guide states the five conditions, and the threat model
  gains entries for the internal listener, the transfer token and the
  control plane.
- When #223 lands, native mTLS can replace conditions 2 and 3 in a new ADR
  that supersedes this one.
