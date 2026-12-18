# ADR 0034: native mutual TLS on the internal listener

Status: Proposed on 2026-12-17 in [#414](https://github.com/knotrel/knotrel/pull/414)
for [#402](https://github.com/knotrel/knotrel/issues/402) and
[#223](https://github.com/knotrel/knotrel/issues/223) part 1, milestone 1.8.0.
The maintainer approved the direction on 2026-12-17, choosing option A for:
- Q3: reachability stays a deployment condition;
- Q6: `mutual` requires etcd authentication;
- Q14: wildcard and multi-node certificates are refused. The cases were
  tested; see ADR 0033 decision 3.

Implemented on 2026-12-18 for 1.8.0, as the maintainer authorized:
[#432](https://github.com/knotrel/knotrel/pull/432) (one shared internal
client), [#433](https://github.com/knotrel/knotrel/pull/433) (the
`mutual` mode) and [#434](https://github.com/knotrel/knotrel/pull/434)
(cluster backup discovery only with `mutual`, ADR 0046). The listener
authorizes only the destination of a move; replica-set members wait for
replication ([#403](https://github.com/knotrel/knotrel/issues/403)).
This ADR amends
[ADR 0029](0029-migration-transport-trust-boundary.md); the pending
amendment is noted in that file.

Related: [ADR 0033](0033-node-identity-and-certificate-binding.md) (identity
and binding), [ADR 0035](0035-per-node-etcd-authentication.md) (etcd
users), [ADR 0028](0028-planned-migration-and-bounded-cutover.md)
(migration).

## Context

The internal listener (`KNOTREL_CLUSTER_INTERNAL_LISTEN`) carries the data
of planned moves:

- the destination pulls from the source over HTTP/1.1
  (`crates/knotrel-server/src/migration/peer.rs`);
- each request uses its own connection and is bounded by 30 seconds;
- log records come in chunks of 4 MiB;
- every request presents the move's epoch, destination and transfer token,
  which are checked against the catalog before anything is read.

Peer authentication and confidentiality are conditions 2 and 3 of ADR 0029,
met by the infrastructure. Startup refuses an `https://` internal advertise
URL. ADR 0029 expected native mutual TLS to replace these two conditions.

The TLS stack is already in `Cargo.lock`, used by `knotrel-cluster` and
`knotrel-client`: `rustls` 0.23 with `ring`, `tokio-rustls` 0.26 and
`rustls-webpki`.

## Decision

1. **New setting `KNOTREL_CLUSTER_INTERNAL_TLS`**: `off` (default) or
   `mutual`.
   - With `off`, everything is as in 1.7: plain HTTP, an `https://` internal
     URL fails startup, and conditions 2 and 3 of ADR 0029 apply.
   - With `mutual`:
     - `KNOTREL_CLUSTER_INTERNAL_CA_FILE`,
       `KNOTREL_CLUSTER_INTERNAL_CERT_FILE` and
       `KNOTREL_CLUSTER_INTERNAL_KEY_FILE` are required;
     - the node's own certificate must pass ADR 0033 decision 2 (valid for
       the host of its internal advertise URL, no wildcard), or startup
       fails;
     - `KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL` must be `https://`. Its
       default becomes `https://`, with the same host rule as today;
     - `KNOTREL_CLUSTER_ETCD_AUTH=password` is required
       ([ADR 0035](0035-per-node-etcd-authentication.md)). Without etcd
       authentication, any node can rewrite another node's registration and
       defeat the binding of ADR 0033 decision 3 (Q6).
2. **The listener** accepts only TLS connections that present a client
   certificate verified against the internal CA. A connection without one
   fails the handshake.
3. **Who is checked, on every request.**
   - **The destination** connects only to the migration source's
     `https://` internal URL, read from the source's live registration, and
     checks the server certificate against that URL's host.
   - **The source**, before reading anything, checks the client
     certificate. It must be valid for the host of the live registered
     internal URL of a node the control plane authorizes for this graph at
     this epoch, and pass the rest of ADR 0033 decision 3. That rule was
     tested with `rustls-webpki` 0.103.17. It refuses certificates for
     several nodes, wildcards, common-name-only certificates, and another
     node's own certificate. Two kinds of node
     are authorized:
     - the destination named in the migration record;
     - a member of the graph's replica set, for replication
       ([ADR 0038](0038-per-graph-replication-protocol.md) to ADR 0042,
       [#403](https://github.com/knotrel/knotrel/issues/403)).

     A mismatch answers 403 `transfer_refused`, like a wrong token today,
     and writes an audit event (ADR 0035 decision 4).
     The check runs on every request, also on kept-alive connections, so it
     never depends on a connection closing.
   - The epoch, destination and token checks of ADR 0029 decision 2 stay.
     The token becomes a second factor instead of the only credential.
4. **No downgrade.**
   - A node with `mutual` never connects to an `http://` internal URL and
     never accepts a plain connection, whatever a registration says.
   - A move between a node with `mutual` and a node with `off` is refused
     before the migration record is written, with an error that names the
     setting. Nothing changes on either node.
5. **Cipher and version policy.**
   - TLS 1.3 only, on the listener and on its client, since both ends are
     Knotrel.
   - The suites of rustls's `ring` provider: AES-128-GCM, AES-256-GCM and
     ChaCha20-Poly1305. Key exchange X25519, P-256 or P-384.
   - Certificates with ECDSA P-256 or P-384 keys, Ed25519 keys, or RSA keys
     of at least 2048 bits.
   - No early data (0-RTT).
   - Session resumption on, so that the per-request connections of a move
     resume instead of repeating a full handshake.
   - ALPN `http/1.1`.
   - No setting changes suites or versions in 1.8.0. Post-quantum hybrid key
     exchange and FIPS-validated cryptography are not offered: they need
     rustls's `aws-lc-rs` provider, a new native build dependency.
6. **Reload** follows ADR 0033 decision 4:
   - a new certificate is used for new connections within 30 seconds;
   - an open connection lasts one request, at most 30 seconds;
   - a move in flight continues, because its next request presents the new
     certificate for the same host.
7. **What ADR 0029 becomes** (pending amendment in that file):
   - With `mutual`, Knotrel meets conditions 2 (peer authentication) and 3
     (confidentiality and integrity in transit) itself.
   - Condition 1 (only cluster nodes reach the listener) stays a condition of
     a supported deployment. It defends against connection floods and
     handshake cost from outside the cluster (Q3).
   - A new deployment condition applies with `mutual`: the internal CA signs
     only Knotrel node certificates, or carries name constraints that limit
     it to the nodes' hosts.
   - ADR 0029 is amended, not superseded, because `off` stays the default.
8. **Mixed settings.**
   - Nodes with `off` and with `mutual` share a cluster: ownership, claims,
     routing and hints do not depend on the setting.
   - Only moves between nodes with different settings are refused
     (point 4).
   - The order for turning it on is step 3 of ADR 0033 decision 8.

## Alternatives considered

- **Keep TLS in a service mesh only.** It stays supported with `off`. It
  cannot bind a peer to its registered node, and it leaves deployments
  without a mesh with no node-to-node protection.
- **TLS 1.2 as well.** Both ends are the same software, so it adds only
  downgrade surface. Rejected.
- **A plain listener next to the TLS one** during a migration of settings.
  It allows a silent downgrade. Rejected: moves wait instead (point 4).
- **Allow `mutual` without etcd authentication** for encryption only. The
  binding would then rest on code that a compromised node does not run.
  That is Q6.

## Consequences

- Deployments without a mesh get authenticated and encrypted moves.
- One certificate per node, renewed by the operator's PKI.
- The TLS handshake and encryption cost of moves is measured, not gated.
- New metrics in the implementation PR: internal TLS refusals by reason, and
  reloads with their failures.
- **What it does not close:**
  - **A compromised node as a legitimate destination.** Until ADR 0037, any node can
    record a move request and a migration that name itself as the destination
    (ADR 0035), and the source then serves it. Mutual TLS proves who the
    destination is, not that an operator asked for the move.
    [ADR 0037](0037-per-node-write-isolation.md) closes it: only the source's
    owner records a move.
  - **Denial of service from inside the cluster.** A node can still open
    connections to other nodes' internal listeners.
- **Dependent work.** Cross-node backup discovery over the internal
  listener (part of [#406](https://github.com/knotrel/knotrel/issues/406))
  relies on this ADR. If internal mutual TLS slips out of 1.8.0, that part
  of #406 slips with it.
- **Planned with the implementation:**
  - knotrel-benchmarks gets a descriptive cluster cell: migration
    throughput and cutover write suspension with `off` and `mutual`;
  - the threat model gets A12, B8, T8.1, T8.2 and new threats T8.15 and
    T8.17;
  - the deployment guide gets the four settings and a "Node certificates"
    section.
