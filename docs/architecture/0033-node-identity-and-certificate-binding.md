# ADR 0033: node identity and certificate binding

Status: **Proposed** on 2026-12-17, awaiting the maintainer's approval.
Issue: [#402](https://github.com/knotrel/knotrel/issues/402). Scope approved by
the maintainer on 2026-12-17 (milestone 1.8.0). Nothing in this ADR is
implemented.

This is the first of five ADRs from #402. Each records one decision:

| ADR | Decision | Release |
| --- | --- | --- |
| 0033 (this one) | What identifies a node, and how its credentials are bound, rotated and revoked | 1.8.0 |
| [0034](0034-internal-listener-mutual-tls.md) | Native mutual TLS on the internal listener ([#223](https://github.com/knotrel/knotrel/issues/223) part 1) | 1.8.0 |
| [0035](0035-per-node-etcd-authentication.md) | One etcd user per node ([#333](https://github.com/knotrel/knotrel/issues/333) part 1) | 1.8.0 |
| [0036](0036-client-listener-tls.md) | Optional TLS on the client listener (#223 part 2) | 1.8.0, stretch |
| [0037](0037-per-node-write-isolation.md) | Per-node write isolation in the control plane ([#409](https://github.com/knotrel/knotrel/issues/409)) | 1.9.0 |

This ADR also holds what the five share: how long each credential stays
valid, what a compromised node can still impersonate, and the order of a
rolling upgrade from 1.7.0. Open questions Q2, Q4, Q9 and Q14 are at the end.
The full set, Q1 to Q14, is in each ADR that raises them.

Related: [ADR 0025](0025-etcd-control-plane.md) (control plane),
[ADR 0026](0026-ownership-epochs-and-fencing.md) (fencing),
[ADR 0029](0029-migration-transport-trust-boundary.md) (migration transport),
[threat model](../threat-model.md#11-cluster-mode-experimental-new-in-15).

## Context

Cluster mode (Experimental since 1.5) names each node by
`KNOTREL_CLUSTER_NODE_ID`. Nothing ties that name to a credential:

- every node's etcd client certificate is accepted by etcd as the same
  anonymous client, which can read and write every Knotrel key (threat model
  A11, C2, T8.10);
- the internal listener is plain HTTP, and a node is whoever presents a
  move's epoch, destination and transfer token (B8, T8.1, T8.2).

A node's registration `nodes/<id>` in etcd, bound to the node's lease,
holds its client URL and its internal advertise URL. Every node reads it to
route clients (hints) and to reach a move's source.

ADRs 0034 and 0035 add two credentials per node: an internal TLS certificate
and an etcd user. Both need the same answer to "which node is this?", and
the same rules for rotation, expiry and revocation.

## Decision

### 1. The identity

A node is identified by its node ID, as today. Each credential is bound to
it:

- **its etcd user** has exactly the node ID as its name
  ([ADR 0035](0035-per-node-etcd-authentication.md)). Only that user can
  write `nodes/<id>`;
- **its internal certificate** is valid for the host of the internal
  advertise URL in `nodes/<id>` (decision 3).

### 2. Issuance

Knotrel issues no certificates. They come from the operator's PKI (for
example cert-manager, Vault, step-ca or SPIRE) as PEM files. The guide
recommends lifetimes of days, not years, renewed by the PKI's agent, because
Knotrel reloads the files (decision 4) and checks no revocation lists
(decision 5).

- **Internal certificate** (ADR 0034):
  - extended key usages `serverAuth` and `clientAuth`;
  - one subject alternative name, a DNS name or IP address: the host of
    this node's internal advertise URL. No wildcard, and no name of another
    node;
  - signed by a CA in `KNOTREL_CLUSTER_INTERNAL_CA_FILE` that signs only
    Knotrel node certificates.
- **etcd client certificate** (ADR 0035, with etcd authentication on):
  - extended key usage `clientAuth`;
  - **no common name.** With authentication on, etcd's JSON gateway refuses
    every request, `/v3/auth/authenticate` included, from a certificate
    that has a common name. Over gRPC, a common name that names an etcd user
    would log in as that user without a password. Both behaviors were
    checked with etcd 3.5.21 and 3.6.5 (ADR 0035, "Verification").

### 3. Binding a peer certificate to a node

A peer is node N only when all of these hold:

- its certificate chain verifies against the internal CA;
- the certificate is valid for the host of N's registered internal URL. This
  is the standard server-name check of `rustls-webpki`, applied to both ends;
- the certificate has no wildcard name and is not valid for the internal
  host of any other live registration (Q14);
- N's registration is live, which means its lease has not expired.

When two live registrations name the same internal host, the one with the
older creation revision keeps it, and the other node is not accepted as a
peer until it re-registers with its own host.

The binding is exactly as strong as the protection of `nodes/<id>`. Without
etcd authentication, any node can rewrite another node's registration, point
it at a host it holds a certificate for, and act as that node. For that
reason ADR 0034 refuses internal mutual TLS without etcd authentication
(Q6).

Why the host and not the node ID: checking the host is what every TLS client
already does, `rustls-webpki` matches only DNS and IP names, and node IDs may
contain `_`, which is not valid in a DNS name. A SPIFFE URI or a node-ID DNS
name would need an X.509 parser as a new dependency (Q2).

### 4. Rotation

Knotrel re-reads every certificate, key, CA bundle and password file of ADRs
0034 to 0036 every 30 seconds and at startup (Q9).

- A change that loads (a matching key, a chain that parses, a certificate
  that passes decision 2) applies to new connections and new etcd tokens. A
  change that does not load keeps the previous material, logs a warning and
  counts a failure in a metric. At startup, material that does not load
  fails the start, as today.
- After a successful reload, the etcd connection pool closes idle
  connections and the watch reconnects, so that every connection moves to
  the new certificate within one poll and one request.
- A CA is rotated with a bundle that holds the old and the new CA until every
  node has a new certificate.
- Files are replaced by atomic rename, as PKI agents do. A file that is read
  half-written fails to load, and the next poll retries it.

### 5. How long each credential stays valid

TLS verifies a certificate only during the handshake. etcd checks a token
only on the requests that carry it. So each credential has a point where it
stops being accepted, and that point is not the moment it is rotated or
revoked:

| Credential or session | Rotated | Revoked | Still accepted for |
| --- | --- | --- | --- |
| Internal certificate, new connection | New certificate within 30 s (poll) | Not checked (no CRL); refused once the node's registration is gone (decision 6) | Its validity period, while the registration lives |
| Internal certificate, open connection | Keeps the old certificate | Keeps working at the TLS level; every request re-checks the registration, the authorization for the graph and the epoch | Migration: one request at most, since the transport opens one connection per request, bounded by 30 s. Kept-alive replication connections (ADR 0038 to 0042): closed and reopened within one poll after a reload, so they move to the new certificate |
| Migration in flight | Unaffected: the next request presents the new certificate for the same host | The lost lease makes its claims expire, and the move aborts ([ADR 0028](0028-planned-migration-and-bounded-cutover.md)); nothing confirmed is lost | Until the next request after the lease expires |
| etcd client certificate, open connection | Kept until the pool closes it (one poll, one request) | Not checked by etcd after the handshake | Until the connection closes |
| etcd password | No overlap in etcd: changing it invalidates the user's tokens at once (simple tokens answer `invalid auth token`, JWT tokens `revision of auth store is old`). The node also keeps the previous password in memory, so the order "update the file, then `etcdctl user passwd`" never locks it out | Deleting the user refuses authentication at once | Until the user is changed or deleted |
| etcd token | Refreshed by the node (ADR 0035) | Refused at the next request after the user is deleted or any role changes | JWT: fixed lifetime from issue, not extended by use; any change to etcd's users or roles invalidates every JWT of every user. Simple: lifetime extended by each use; invalidated when its own user changes |
| etcd lease and its keep-alives | Unaffected | **Not ended by deleting the user.** etcd does not authorize lease keep-alives: they succeed with a token of another user, an expired token, or no token at all. The lease ends only by expiry or by `etcdctl lease revoke` as root | Until revoked by root, or until 10 s pass with no keep-alive from anyone |
| etcd watch opened before revocation | Moves to the new certificate when it reconnects | **Keeps delivering events after the user is deleted.** A new watch without a valid token is refused | Until the watch's connection closes |
| Transfer token | Not rotated | Deleted with the migration record | The migration's lifetime |

### 6. Revocation

A node is revoked, for example after a compromise, by an operator holding
etcd's root credentials, in this order:

1. `etcdctl user delete <id>`. The node can no longer authenticate, read or
   write the catalog, or open new watches.
2. `etcdctl lease revoke <lease>`, where `<lease>` is the lease ID in the
   node's registration. etcd deletes the registration and every claim bound
   to it. The node's next renewal fails, and it stops serving its graphs once
   its local deadline passes, at most 9 seconds later
   ([ADR 0026](0026-ownership-epochs-and-fencing.md) decision 4). Other nodes
   refuse its internal certificate, because no live registration names its
   host.
3. Revoke or stop issuing its certificates at the PKI, so it cannot rejoin
   under a recreated user.

Step 2 is required. Without it the node keeps its lease alive by itself,
because keep-alives need no authorization. It then keeps serving its graphs
from local state, even though it can no longer write the catalog. The
guide's revocation section gives the commands. The node's graphs then
follow [ADR 0031](0031-owner-loss-and-catalog-cleanup.md) for a lost owner
(Q4).

### 7. What a compromised node can still impersonate

Here node N is compromised: an attacker holds its process, its host or its
credentials. M is another node. The table assumes ADR 0034 (`mutual`) and
ADR 0035 (`password`) are both on.

| Path | Can N act as M? | Why |
| --- | --- | --- |
| Internal listener, N as client (pretending to be M, the destination) | No | The source checks the client certificate against the host of M's registered internal URL; N's certificate names only N's host |
| Internal listener, N as server (pretending to be M, the source) | No | The destination connects to M's registered `https://` URL and checks the server certificate against that host. N would need M's key, M's host in its certificate, or a rewritten `nodes/M` |
| etcd: write `nodes/M` | No | Only user M has write on that single key; `nodes/M1`, `nodes/M10` and other prefixes are not covered (checked) |
| etcd: revoke M's lease | No | Revoking needs write on every key bound to the lease, and `nodes/M` is bound to it (checked) |
| etcd: keep M's lease alive | **Yes** | etcd does not authorize keep-alives (checked). Effect: M's claims do not expire after M stops, so its graphs stay unavailable instead of becoming adoptable. It is not a second owner: M stops serving at its own local deadline, which only M's own renewals extend |
| etcd: claims, catalog entries, moves and tokens of M's graphs | **Yes, until #409** | Keyed by graph and written by any node in 1.8.0 (ADR 0035). N can write a claim naming M, bound to M's lease |
| Transfer tokens | Reads them, cannot use them as M | Every node may read the prefix. A token alone no longer opens the internal listener, because the source also checks the certificate |
| Moves of M's graphs to N | **Yes, until #409** | Not an impersonation: N can record a move request and a migration naming itself as destination, and the source serves it as a legitimate destination. That gives N the graph's data and, after the cutover, its ownership. ADR 0037 closes it: only the source's owner records a move |
| Re-registering M's internal URL | No for `nodes/M`; partly for its own key | N can only write `nodes/N`, but it can put M's host in it. Readers then apply decision 3: the older registration keeps the host, and N's certificate is not valid for it anyway |

Remaining gaps, and what closes each:

| Gap | Effect | Closed by |
| --- | --- | --- |
| A CA shared with other workloads, or one that signs any host | Any holder of a certificate for M's host acts as M | A dedicated internal CA, or a CA with name constraints: a deployment condition (ADR 0034) |
| Wildcard names, or one certificate for several nodes | Any node acts as any other | Peers with such certificates are refused, and so is the node's own certificate at startup (decision 3, Q14) |
| IP subject names after IP reuse | A stolen old certificate matches a new node's address | DNS names, short lifetimes |
| etcd authentication off | `nodes/M` can be rewritten, which breaks the binding | ADR 0034 requires ADR 0035 (Q6) |
| Keep-alives of other nodes' leases | Delays expiry, so adoption waits (unavailability) | No etcd setting closes it. The operator revokes the lease as root (decision 6). Residual |
| Shared-key writes and self-chosen moves | Graph takeover and data theft | ADR 0037 (#409, 1.9.0) |
| Watches opened before revocation | Read-only catalog view until the connection closes | Decision 6 stops the node from serving; the read exposure is residual |
| A common name on an etcd client certificate that names a user | Logs in as that user over gRPC without a password | Etcd client certificates without a common name (decision 2) |

### 8. Rolling upgrade from 1.7.0

Each step is done node by node, without downtime. Step 1 changes the
binary; steps 2 and 3 each turn on one feature.

1. **Binary.** Upgrade every node from 1.7.0 to 1.8.0 with the defaults
   (`KNOTREL_CLUSTER_ETCD_AUTH=none`, `KNOTREL_CLUSTER_INTERNAL_TLS=off`).
   1.7 and 1.8 nodes share a cluster during this step, under the guide's
   usual upgrade rules. No new setting is used until every node runs 1.8.0.
2. **etcd authentication** (ADR 0035, its "Turning it on" section):
   1. reissue each node's etcd client certificate without a common name, and
      let the node pick it up: 1.8 reloads it, so no restart is needed;
   2. create the root user, the roles and one user per node. Authentication
      is still off, so this has no effect yet;
   3. restart each node with `password` and its password file. While etcd's
      authentication is off, the node runs without a token (Q5);
   4. run `etcdctl auth enable`. Each node gets `user name is empty`,
      authenticates and retries; lease keep-alives continue throughout.
3. **Internal mutual TLS** (ADR 0034): issue internal certificates, then
   restart each node with `mutual` and an `https://` internal advertise URL.
   Moves between nodes whose settings differ are refused before they start,
   so drains and move requests wait until the last node is done.

**Rollback**, in reverse order:

- **Internal mutual TLS:** restart nodes with `off`, under the same
  mixed-setting rule.
- **etcd authentication:** `etcdctl auth disable` first. etcd then ignores
  tokens, whether valid, expired or garbage (checked), so nodes still on
  `password` keep working. Then restart nodes with `none` when convenient.
- **Binary:** a 1.7.0 node needs etcd authentication disabled and internal
  TLS off on every node.

**What fails if a step is skipped:**

| Skipped | What happens |
| --- | --- |
| Step 2.1: an etcd client certificate with a common name | After `auth enable`, every gateway request from that node is refused, authentication included. The node keeps its lease, because keep-alives need no authorization, and keeps serving the graphs it already owns. It cannot create, claim, move or delete graphs, and after a restart it cannot register, so its graphs become unavailable |
| Step 2.2: a role or user missing | `permission denied` on the writes it would cover; without `knotrel-node-<id>` the node cannot register at its next start |
| Step 2.3: a node still on `none` at `auth enable` | The same as a certificate with a common name: `user name is empty` on every catalog request |
| Step 2 before step 3 | `mutual` without `password` fails startup (ADR 0034, Q6) |
| An `https://` internal URL with `off` | Startup fails, as in 1.7 |
| A new CA without an overlap bundle | Moves between nodes on different CAs fail before the cutover and abort; ownership is unaffected |

## Alternatives considered

- **The node ID as the certificate's identity** (a SPIFFE URI, or a DNS name
  built from the ID). It matches mesh identities, but needs an X.509 parser
  and a naming rule for IDs that contain `_`. Left open as Q2.
- **Knotrel as a CA**, issuing node certificates at join. That puts a
  signing key inside the cluster it protects. Rejected.
- **Revocation lists (CRL) or OCSP** for internal certificates. rustls
  supports CRLs, but a list must be distributed and refreshed, and decision
  6 already ends a node within 10 seconds. Left open as Q4.

## Consequences

- One name, the node ID, is the identity for etcd, for the internal listener
  and for hints.
- Revocation is an operator procedure with etcd's root credentials, and
  includes revoking the node's lease.
- The threat model gains A12 (internal TLS credentials) and the threats of
  decision 7. The guide gains a "Node certificates" section and a
  revocation procedure. Drafts are in ADRs 0034 and 0035, applied with the
  implementation.

## Open questions for the maintainer

| Q | Alternatives | Recommended |
| --- | --- | --- |
| Q2 | Peer identity in the internal certificate: the host of the registered internal URL, or the node ID (SPIFFE URI or DNS name, which needs an X.509 parser) | The host |
| Q4 | Revocation: the procedure of decision 6 with short-lived certificates, or also an optional CRL file | Decision 6 only |
| Q9 | Reload: a fixed 30-second poll, a setting, or a signal on Unix | Fixed poll |
| Q14 | Peer certificates with wildcard names or names of other nodes: refuse, or only document | Refuse |

The reasons and the operational consequences of each alternative are in the
PR description of [#414](https://github.com/knotrel/knotrel/pull/414).
