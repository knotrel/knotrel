# ADR 0046: backup discovery over the internal listener

Status: Accepted. Decided by the maintainer on 2026-12-18 for
[#406](https://github.com/knotrel/knotrel/issues/406), milestone 1.8.0. On
that date the maintainer confirmed the use of the internal listener for
backup discovery and set the conditions of decision 3. The discovery code
was first merged in [#425](https://github.com/knotrel/knotrel/pull/425);
this ADR replaces the amendment that PR added to ADR 0029.

It supersedes [ADR 0029](0029-migration-transport-trust-boundary.md)
decision 1 only as far as one read-only route, `GET /internal/v1/backups`,
needs. The rest of ADR 0029 is unchanged.

Related: [ADR 0021](0021-backup-restore-and-format-upgrade.md) (backups),
[ADR 0033](0033-node-identity-and-certificate-binding.md) (node identity),
[ADR 0034](0034-internal-listener-mutual-tls.md) (internal mutual TLS),
[#223](https://github.com/knotrel/knotrel/issues/223),
[#418](https://github.com/knotrel/knotrel/issues/418) (restore from another
node).

## Context

Each node keeps its backups in its own backup directory, and a move does not
take a graph's backups along. Every release note since 1.5.0 has said that
the new owner does not list them. #406 asks that any node list a graph's
backups wherever they are, with the node that holds each one, under the
roles of the existing backup routes.

For that, the nodes must ask each other. ADR 0029 decision 1 says the
internal listener serves only migration traffic, and its protection is
today entirely the infrastructure's (ADR 0029 decision 3, conditions 1
to 3). ADR 0034 proposes native mutual TLS for it; it is not implemented.

## Decision

1. **One extra route on the internal listener.** Besides migration traffic,
   the internal listener serves `GET /internal/v1/backups`: a node lists the
   backups of one tenant in its own backup directory, optionally of one
   graph, for another node that answers a client's
   `GET /v1/backups?scope=cluster`. The wire format is in the internal API
   contract (`docs/openapi-internal.yaml`).
2. **What the route may do.**
   - It answers backup metadata only (identifier, graph, tenant, kind,
     positions, completion time, size), never a backup file or graph data.
   - The node that received the client request authorizes the principal
     (`graph-admin` on the tenant, or `tenant-admin` naming it) before it
     reads any backup or asks any node, and asks the others for that tenant
     only.
   - It drops any entry outside the request from a node's answer and reports
     that node as failed, so a faulty node can neither leak another tenant's
     backups nor go unnoticed.
   - It carries no transfer token. A token binds a request to a recorded
     move, and a listing has no move to bind to; the peer's identity, checked
     under decision 3, takes its place.
3. **Conditions.** Cluster-scope discovery is available only when all of
   these hold:
   1. *One internal client.* Migration and backup discovery use one shared
      client for the internal listener, with one TLS configuration.
   2. *Mutual authentication and node identity.* Both ends authenticate with
      internal mutual TLS ([ADR 0034](0034-internal-listener-mutual-tls.md)),
      and each checks that the peer's certificate binds it to a registered
      node ([ADR 0033](0033-node-identity-and-certificate-binding.md)
      decision 3).
   3. *Tested refusals.* Tests show that a connection without a client
      certificate, with an invalid certificate, or with the certificate of
      another node is refused before anything is listed.
   4. *Tenant isolation and authorization* as in decision 2, unchanged by the
      transport.
   5. *No plaintext fallback.* When internal mutual TLS is configured, a node
      never asks another node, or answers one, over plain HTTP.
4. **Disabled without internal mutual TLS.** Until ADR 0034's mutual TLS is
   implemented, and whenever it is configured `off`, `scope=cluster` is
   refused with an error that says so, and the internal route refuses every
   request before reading anything. Node scope, the default, keeps working.
   If internal mutual TLS slips out of 1.8.0, cluster-scope discovery stays
   disabled in 1.8.0.

## Alternatives considered

- **Use the internal listener without mutual TLS,** under ADR 0029's
  infrastructure conditions, as #425 first did. Rejected: anyone on the
  internal network could read every tenant's backup metadata, and the route
  has no token to check.
- **Ask the other nodes on their client listeners,** forwarding the client's
  credentials. Rejected: it relays a principal's identity between nodes, and
  [ADR 0027](0027-owner-routing-and-no-effect-answers.md) rules out
  forwarding.
- **A shared backup location that every node reads**
  ([#411](https://github.com/knotrel/knotrel/issues/411)). It removes the
  need to ask other nodes, but needs a layout and concurrency rules of its
  own. Planned for 1.9.0 with #418.

## Consequences

- Until internal mutual TLS is active, `GET /v1/backups?scope=cluster` and
  `GET /internal/v1/backups` answer 409 `cluster_discovery_disabled`. The
  migration routes are unaffected. The API contract, the cluster deployment
  guide and the threat model say so.
- The discovery code and its tests stay. Tests run them through a test-only
  switch, and the ADR 0034 implementation enables them once it meets
  decision 3.
- Restoring from a backup held on another node is unchanged: the operator
  sends the restore to the node that holds it. Direct support is #418.
