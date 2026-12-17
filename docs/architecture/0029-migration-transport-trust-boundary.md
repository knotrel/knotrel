# ADR 0029: trust boundary of migration traffic

Status: Accepted on 2026-12-05 (knotrel/knotrel#292). On 2026-12-05 the
maintainer chose a private network or a service mesh for migration traffic
in v1.5.0, leaving native mTLS to
[#223](https://github.com/knotrel/knotrel/issues/223) (Q5). The same decision
requires the infrastructure's guarantees to be stated. Condition 4 amended
by the maintainer on 2026-12-07 ([amendment](#amendment-of-2026-12-07)).
A further amendment is proposed in
[ADR 0033](0033-node-identity-and-control-plane-authorization.md),
pending approval ([pending amendment](#pending-amendment-adr-0033-proposed-on-2026-12-17)).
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

## Pending amendment (ADR 0033, proposed on 2026-12-17)

Not approved. Applies only if [ADR 0033](0033-node-identity-and-control-plane-authorization.md)
is accepted. ADR 0029 is amended, not superseded, because plain HTTP stays
the default.

- **New setting `KNOTREL_CLUSTER_INTERNAL_TLS=mutual`** (default `off`).
  The internal listener then accepts only TLS 1.3 with a client certificate
  verified against `KNOTREL_CLUSTER_INTERNAL_CA_FILE`, the internal
  advertise URL must be `https://`, and each end checks that the peer's
  certificate is valid for the host of the peer's registered internal URL:
  the destination for the source, the source for the destination named in
  the migration record. A mismatch answers 403 `transfer_refused` before
  anything is read. The checks of decision 2 stay; the transfer token
  becomes a second factor.
- **Condition 2** (peer authentication) and **condition 3**
  (confidentiality and integrity in transit) are met by Knotrel with
  `mutual`, and stay infrastructure conditions with `off`.
- **Condition 1** (reachability) stays a condition of a supported
  deployment in both modes.
- **Condition 4** adds, with `KNOTREL_CLUSTER_ETCD_AUTH=password`, one etcd
  user per node with the roles of ADR 0033 decision 3. Any node can still
  write any Knotrel key except other nodes' registrations, and read the
  transfer tokens, until [#409](https://github.com/knotrel/knotrel/issues/409).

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
