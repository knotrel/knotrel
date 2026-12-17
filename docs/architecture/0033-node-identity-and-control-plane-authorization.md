# ADR 0033: node identity and control-plane authorization

Status: **Proposed** on 2026-12-17, awaiting the maintainer's approval.
Issue: [#402](https://github.com/knotrel/knotrel/issues/402). It covers
[#223](https://github.com/knotrel/knotrel/issues/223) parts 1 and 2 and
[#333](https://github.com/knotrel/knotrel/issues/333) part 1, and sketches the
protocol of [#409](https://github.com/knotrel/knotrel/issues/409) (1.9.0).
Scope approved by the maintainer on 2026-12-17 (milestone 1.8.0). The open
questions are listed at the end, as Q1 to Q11. Nothing in this ADR is
implemented.

Related: [ADR 0017](0017-authentication-and-trust-boundary.md) (trust
boundary), [ADR 0025](0025-etcd-control-plane.md) (control plane),
[ADR 0026](0026-ownership-epochs-and-fencing.md) (fencing),
[ADR 0028](0028-planned-migration-and-bounded-cutover.md) (migration),
[ADR 0029](0029-migration-transport-trust-boundary.md) (migration transport),
[ADR 0030](0030-graph-creation-in-cluster-mode.md) (creation),
[ADR 0031](0031-owner-loss-and-catalog-cleanup.md) (adoption),
[ADR 0032](0032-cluster-code-in-the-published-binary.md) (packaging),
[threat model](../threat-model.md#11-cluster-mode-experimental-new-in-15),
[cluster deployment guide](../cluster-deployment.md).

## Context

Cluster mode (Experimental since 1.5) has three gaps that the threat model
records as C2, T8.2 and T8.10:

- **Any node certificate is a full credential for the catalog.** etcd
  accepts every certificate its client CA signs, and Knotrel does not use
  etcd's user authentication. A node, or a stolen node certificate, can read
  and write every Knotrel key: owners, epochs, claims, moves, transfer
  tokens and other nodes' registrations (A11, B9, T8.10).
- **etcd's user authentication cannot be turned on.** Knotrel's etcd client
  uses etcd's JSON gateway (`/v3/...`) over hyper and rustls with the `ring`
  provider. WP-C chose it so that no build needs `protoc`. The gateway does
  not map the client certificate's common name to an etcd user, so with
  `etcdctl auth enable` etcd refuses every Knotrel request (checked with etcd
  3.6.5; amendments of 2026-12-07 to ADRs 0025, 0026 and 0029).
- **The internal listener is plain HTTP.** Graph data and transfer tokens
  cross the node-to-node network in clear text. Peer authentication and
  confidentiality are conditions 2 and 3 of ADR 0029, met by the
  infrastructure (a service mesh or an encrypted overlay), not by Knotrel
  (B8, T8.1, T8.2).

ADR 0029 expected native mutual TLS to replace its conditions 2 and 3.
ADR 0025 and ADR 0026 deferred per-node key isolation to #333. The client
listener also has no TLS of its own (ADR 0017 decision 4), which #223 part 2
addresses as a 1.8.0 stretch goal.

Facts this ADR builds on:

- **What is written where.** Under the prefix `/knotrel/` the etcd client
  writes `graphs/`, `index/`, `tenants/`, `claims/`, `migrations/`,
  `tokens/`, `moves/`, `reservations/<node>`, `drains/<node>` and
  `nodes/<node>` (`crates/knotrel-cluster/src/etcd/codec.rs`). Only
  `nodes/<node>` is written by one node alone: `register_node`, bound to the
  node's lease. Claims, catalog entries, tenant counts, moves, tokens,
  reservations and drains are written by whichever node creates, claims,
  places or moves a graph, or receives the administration request.
- **etcd's access model.** A role grants `read`, `write` or `readwrite` on
  one key or on a key range `[key, range_end)`. Grants only add; there is no
  deny. A user has roles. Over gRPC, a client certificate's common name can
  name the user; over the gateway, a user authenticates with a name and a
  password (`/v3/auth/authenticate`) and sends the token it gets on every
  request. etcd checks permissions on every request, both branches of a
  transaction included. A lease revocation needs write permission on every
  key attached to the lease.
- **The TLS stack already in the tree.** `rustls` 0.23 with `ring`,
  `tokio-rustls` 0.26 and `rustls-webpki` are in `Cargo.lock`, used by
  `knotrel-cluster` and `knotrel-client`. `h2`, `prost` and `tonic` are not.
  The server's HTTP stack is HTTP/1.1 only (`hyper` and `axum` with
  `http1`).
- **Migration transport.** The destination pulls from the source's internal
  listener (`migration/peer.rs`), one connection per request, in chunks of
  4 MiB. Every request carries the migration's epoch, destination and
  transfer token, checked against the catalog before anything is read.

## Decision

### 1. Node identity

1. **A node is identified by its node ID** (`KNOTREL_CLUSTER_NODE_ID`), as
   today. Every credential in this ADR is bound to that ID:
   - **its etcd user**, named exactly as the node ID (decision 3);
   - **its internal certificate**, bound to the node through its
     registration (point 3 below).
2. **Knotrel issues no certificates.** Certificates come from the
   operator's PKI (for example cert-manager, Vault, step-ca or SPIRE) as PEM
   files. An internal certificate:
   - has the extended key usages `serverAuth` and `clientAuth`, since a node
     is the server of moves out and the client of moves in;
   - names in its subject alternative names (DNS name or IP address) the
     host of the node's internal advertise URL;
   - is signed by a CA in `KNOTREL_CLUSTER_INTERNAL_CA_FILE`. That CA may
     be the etcd client CA or another one; the guide recommends a dedicated
     one.

   Short lifetimes (days, not years) are recommended, renewed by the PKI's
   agent, because Knotrel reloads the files (point 4) and does not check
   revocation lists (point 5).
3. **Binding a peer certificate to a registered node.** The registration
   `nodes/<id>`, bound to the node's lease, already holds the node's
   internal advertise URL. A peer is accepted as node N only when:
   - its certificate chain verifies against the internal CA;
   - the certificate is valid for the **host of N's registered internal
     URL** (the standard server-name check of `rustls-webpki`, applied to
     both ends);
   - N's registration is live (its lease has not expired).

   A registration is refused when another live registration already
   advertises the same internal host, so one host names one node.

   The binding is exactly as strong as the protection of `nodes/<id>`. With
   etcd authentication on (decision 3), only node N's etcd user can write
   `nodes/N`. Without it, any node can rewrite another node's registration
   and redirect its peers, so startup logs a warning when internal TLS is on
   and etcd authentication is off (Q6).

   Why the host and not the node ID: the host check is what any TLS client
   already does, `rustls-webpki` supports only DNS and IP names, and node
   IDs may contain `_`, which is not a valid DNS name. A SPIFFE URI or a
   node-ID DNS name would need an X.509 parser as a new dependency (Q2).
4. **Rotation.** Knotrel re-reads every certificate, key, CA bundle and
   password file of this ADR every 30 seconds and when it starts.
   - A change that loads (a matching key, a chain that parses) applies to
     new connections and new etcd tokens; open connections keep the old
     certificate until they close. The etcd connection pool closes idle
     connections after a reload, so it moves to the new certificate.
   - A change that does not load keeps the previous material, logs a
     warning and counts a failure in a metric. Startup with material that
     does not load fails, as today.
   - A CA change takes effect the same way. Rotating a CA uses a bundle that
     holds both the old and the new CA until every node has new
     certificates.

   Files are replaced by an atomic rename, as PKI agents do; a file read
   half-written fails to load and is retried at the next poll.
5. **Revocation.** Knotrel checks no CRL or OCSP in 1.8.0 (Q4). A node is
   revoked by:
   - **deleting its etcd user or removing its roles.** The node can no
     longer renew its lease, so within the lease's time-to-live (10 s) it
     stops serving, its claims and its registration expire, and other nodes
     refuse its internal certificate because no live registration names its
     host. Its graphs become unavailable as for any lost owner
     ([ADR 0031](0031-owner-loss-and-catalog-cleanup.md));
   - **letting its certificates expire**, which short lifetimes bound.

### 2. Native mutual TLS on the internal listener (#223, part 1)

1. **New setting `KNOTREL_CLUSTER_INTERNAL_TLS`**: `off` (default) or
   `mutual`. With `mutual`:
   - `KNOTREL_CLUSTER_INTERNAL_CA_FILE`, `KNOTREL_CLUSTER_INTERNAL_CERT_FILE`
     and `KNOTREL_CLUSTER_INTERNAL_KEY_FILE` are required;
   - the internal listener accepts only TLS connections that present a
     client certificate verified against the internal CA. A connection
     without one fails the handshake;
   - `KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL` must be `https://`; its
     default becomes `https://` with the same host rule as today. `http://`
     fails startup.

   With `off`, everything stays as in 1.7: plain HTTP, an `https://`
   internal URL fails startup, and conditions 2 and 3 of ADR 0029 apply.
2. **Who is checked, on every request.**
   - *The destination* connects only to the `https://` internal URL of the
     migration's source, read from the source's registration, and verifies
     the source's certificate against that URL's host (decision 1.3).
   - *The source* checks, before reading anything, that the client
     certificate is valid for the host of the registered internal URL of the
     destination named in the migration record. A mismatch answers 403
     `transfer_refused`, like a wrong token today.
   - The epoch, destination and transfer-token checks of ADR 0029 decision 2
     stay. The token becomes a second factor, no longer the only credential.
3. **No downgrade.** A node with `mutual` never connects to an `http://`
   internal URL and never accepts a plain connection, whatever a
   registration says. A move between a node with `mutual` and a node with
   `off` is refused before the migration record is written, with an error
   that names the setting. Nothing changes on either node.
4. **Cipher and version policy.**
   - **TLS 1.3 only** on the internal listener and its client, since both
     ends are Knotrel. The suites are those of rustls's `ring` provider:
     AES-128-GCM, AES-256-GCM and ChaCha20-Poly1305; key exchange X25519,
     P-256 or P-384.
   - Certificates with ECDSA P-256 or P-384, Ed25519, or RSA of at least
     2048 bits.
   - No early data (0-RTT). Session resumption is on, so the per-request
     connections of a move resume instead of repeating a full handshake.
   - ALPN `http/1.1`.
   - No setting to change suites or versions in 1.8.0. Post-quantum hybrid
     key exchange and FIPS-validated cryptography are not offered: they need
     the `aws-lc-rs` provider, a new native build dependency.
5. **What ADR 0029 becomes.** With `mutual`, Knotrel meets conditions 2
   (peer authentication) and 3 (confidentiality and integrity in transit)
   itself. Condition 1 (only cluster nodes reach the internal listener)
   stays a condition of a supported deployment, as a defense against
   connection floods and handshake cost from outside the cluster (Q3).
   Conditions 4 and 5 are unchanged by this decision; condition 4 changes
   with decision 3. ADR 0029 is amended, not superseded, because `off` stays
   the default.

### 3. One etcd user per node (#333, part 1)

1. **Token authentication on the JSON gateway** (Q1). New setting
   `KNOTREL_CLUSTER_ETCD_AUTH`: `none` (default) or `password`. With
   `password`:
   - `KNOTREL_CLUSTER_ETCD_PASSWORD_FILE` is required. The etcd user is the
     node ID; there is no setting for another name.
   - The node calls `/v3/auth/authenticate` and sends the token in the
     `Authorization` header of every request. The client certificate is
     still presented: TLS client authentication stays, and the password is a
     second, per-node credential.
   - At most one authentication is in flight per node. The node refreshes
     its token before half its lifetime, on the lease lane, so a refresh
     never delays a lease renewal behind catalog traffic.
   - A request refused because the token is invalid, expired or issued
     under an older authentication revision is a refusal: nothing was
     applied. The node authenticates again and retries it once. Such
     refusals are never reported as an unknown outcome.
   - If etcd answers that authentication is not enabled, the node continues
     without a token, logs a warning and authenticates when a request is
     refused as unauthenticated. This lets an operator switch nodes to
     `password` first and run `etcdctl auth enable` afterwards (Q5).
2. **Why token authentication and not gRPC.**

   | | Token on the JSON gateway (chosen) | gRPC with certificate common name |
   | --- | --- | --- |
   | New crates (`deny.toml`) | None | `tonic`, `prost`, `h2` and their transitive crates |
   | `protoc` | Not needed | Needed by `tonic-build`, unless the generated code is checked in and checked for drift in CI |
   | Code changed | One call and a header in the transport; error classification | The transport (≈840 lines) and the codec (≈960 lines) rewritten; the shipped classification of unknown outcomes requalified |
   | Per-node secret | A password file, in addition to the key | None beyond the key |
   | Identity | Password names the user; the certificate is checked separately | The certificate's common name is the user |
   | Watches | Chunked JSON, as today | Bidirectional streams |

   The certificate-only identity of gRPC is cleaner, but it costs a new
   HTTP/2 and protobuf stack and a rewrite of the transport whose failure
   semantics were qualified for 1.5 to 1.7. The gateway path keeps every
   dependency and every qualified error rule, at the price of one more
   secret file per node, which the same PKI agent or secret store
   distributes. The implementation starts with a CI test against etcd
   3.5.21 and 3.6.5 with client certificates and authentication on. If the
   gateway refuses tokens there, the implementation stops and the choice
   returns to the maintainer.
3. **Roles.** Three roles, created by the operator; every node's user gets
   all three:

   | Role | Permission | Keys |
   | --- | --- | --- |
   | `knotrel-read` | `read` | the prefix `/knotrel/` |
   | `knotrel-write` | `write` | `[/knotrel/, /knotrel/nodes/)` and `[/knotrel/nodes0, /knotrel0)`: the whole prefix except node registrations |
   | `knotrel-node-<id>` | `write` | the single key `/knotrel/nodes/<id>` (not a prefix: `nodes/n1` must not cover `nodes/n10`) |

   - The two ranges of `knotrel-write` leave out `nodes/` without listing
     the other kinds, so a kind added later needs no new grant. `0` is the
     byte after `/`.
   - Leases need no grant. Revoking its own lease needs write permission on
     the keys attached to it, its registration and its claims, which the
     roles give.
   - The implementation checks that no code path writes another node's
     registration or revokes another node's lease, and runs the etcd test
     suite with authentication on and these roles.

   What this gives in 1.8.0: a node can no longer forge, rewrite or delete
   another node's registration (and through it, its client URL in hints and
   its internal URL), and a single node can be revoked without reissuing
   anything for the others. What it does not give: a node can still write
   claims, entries, moves and tokens of any graph. Closing that is #409
   (decision 6).
4. **Audit.** Each node acts as its own etcd user, so etcd's log names the
   node in every authentication failure and permission refusal. etcd does
   not log successful requests by user. In 1.8.0 a successful write by a
   compromised node is therefore attributable only through its effects
   (the owner it names, its lease). With #409 every key a node writes is
   under its own name, which makes every record attributable (Q8).
5. **What ADR 0025 decision 3 and ADR 0029 condition 4 become.** With
   `password`, etcd runs with user authentication and these roles. The
   requirement of a dedicated etcd stays. The requirement that the client CA
   signs only Knotrel node certificates stays as defense in depth, since a
   certificate alone no longer grants access.

### 4. Optional TLS on the client listener (#223, part 2, stretch)

1. **New setting `KNOTREL_TLS`**: `off` (default) or `server`. With
   `server`, `KNOTREL_TLS_CERT_FILE` and `KNOTREL_TLS_KEY_FILE` are
   required, and the client listener (`KNOTREL_ADDR`) accepts only TLS.
   There is no plain listener next to it. Probes (`/health`, `/ready`) and
   metrics are served over TLS too.
2. **Policy:** TLS 1.2 and 1.3, rustls's default `ring` suites (ECDHE with
   AES-GCM or ChaCha20-Poly1305 only), no early data, ALPN `http/1.1`, the
   reload of decision 1.4.
3. **The header authenticator never runs on a TLS listener.**
   `KNOTREL_AUTH=gateway-identity` with `KNOTREL_TLS=server` fails startup
   in 1.8.0. On a listener that accepts TLS from anyone, the connection says
   nothing about who sent the headers; ADR 0017 decision 3 needs the
   listener to be reachable only by the gateway, which TLS alone does not
   establish. A client certificate that authorizes a gateway to forward
   identities is part of #410 (Q7).
4. The cluster settings are unchanged: `KNOTREL_CLUSTER_ADVERTISE_URL` is
   whatever clients use, `https://` behind a gateway or with `server`.
5. `serve` and `ServerConfig` gain additive TLS options only
   ([ADR 0018](0018-additive-core-api-in-1x.md)).

### 5. Packaging and dependencies

- No new crate is needed: `rustls`, `tokio-rustls` and `rustls-webpki` move
  from `knotrel-cluster` into `knotrel-server` as well. The `deny.toml`
  report of the implementation PR states this.
- Everything stays in the published binary, off by default
  ([ADR 0032](0032-cluster-code-in-the-published-binary.md)). Without
  `KNOTREL_CLUSTER=true`, every `KNOTREL_CLUSTER_*` setting of this ADR fails
  startup, as today (T8.13).

### 6. Per-node write isolation (#409, 1.9.0): can it keep ADR 0026's invariants?

**Yes, with a changed key layout and three rules about who may write a
transition.** This is a sketch for #409, not a decision of this ADR; #409
must check it in the deterministic in-memory control plane before any etcd
change.

1. **Layout.** Every key a node writes lives under `/knotrel/n/<id>/`, and
   each node's user may write only that prefix (the trailing `/` keeps `n1`
   from covering `n10`). Every node may read the whole prefix. An operator
   user writes `/knotrel/admin/`.
2. **Cross-namespace transactions.** An etcd transaction may compare keys it
   may only read and write keys it may write. Each transition is therefore
   one transaction by one node, written under its own name, guarded by
   comparisons on other nodes' keys.
3. **Who writes each transition.**
   - **Claims and re-claims** by the owner: `n/<owner>/claims/<graph>`,
     bound to its own lease. etcd deletes it at expiry, which needs no
     permission. The owner's record `n/<owner>/graphs/<graph>` holds the
     epoch and the epoch at which the owner received the graph.
   - **Handover (migration).** The source writes
     `n/<src>/graphs/<graph>` = handed to (destination, e, P) and releases its
     claim. The destination claims e + 1 in one transaction that requires:
     the source's record handing the graph to it at e, no source claim, and
     no claim of its own. That is decision 3 of ADR 0026, spread over two
     namespaces.
   - **Creation** by the owner itself. A node that receives `POST /v1/graphs`
     for another owner writes an intent under its own name; the owner
     creates the record in its namespace
     ([ADR 0030](0030-graph-creation-in-cluster-mode.md) changes from "the
     receiving node writes the entry" to "the owner accepts the intent").
     Graph IDs are global: the owner keeps a creation mark
     `n/<owner>/created/<graph>` for the graph's lifetime, wherever the
     graph moves, and for one graph ID only the mark with the oldest
     creation revision counts, so a later forged creation never does.
   - **Moves, drains, deletions and record changes** are written by the
     current owner. Client resource routes that change a graph (`PATCH`,
     `DELETE`) route to the owner like the data routes, with a 421 hint.
     Move requests are recorded by the source owner.
   - **Adoption** of a lost owner's graph
     ([ADR 0031](0031-owner-loss-and-catalog-cleanup.md)) needs an operator
     record under `/knotrel/admin/`, so a node cannot adopt on its own
     (Q11).
   - **Tenant counts and reservations** become per node
     (`n/<id>/tenants/<tenant>`). A creation compares the revisions of
     every node's counter for the tenant while it writes its own, so two
     concurrent creations conflict and one retries. The quota is then exact
     among honest nodes; a compromised node can still lie about its own
     count.
4. **Who readers believe.** A node's record for a graph at epoch k counts
   only when the previous owner's record hands the graph to it at the epoch
   at which it received it, or when it is the creation record. A node can
   write any record under its own name, but no record of its own makes
   another node hand it a graph. One link of history is enough: the
   previous owner's handing record stays until that node owns the graph
   again, and then the current owner's handing record justifies it.
5. **Invariants.**
   - *At most one owner serving:* the claim transaction requires that the
     previous owner's claim is gone (released, or expired by etcd's clock),
     as today; claims stay lease-bound; the local deadline rule of ADR 0026
     decision 4 is unchanged.
   - *Epochs only grow:* the destination's epoch is the handed epoch plus
     one, compared in the same transaction.
   - *Confirmed commits kept:* P is in the source's handing record and the
     destination verifies it before claiming, as in ADR 0028.
   - *Commit and abort exclude each other:* both are transitions of the
     source's record, guarded by its revision.
6. **What a compromised node can still do.** Disrupt graphs it owns or
   previously owned (rewrite its handing record, which leaves the current
   owner's record without justification: unavailability, not a second
   owner), lie about its own tenant counts, and read every key, transfer
   tokens included. With internal mTLS on, a token alone does not let it
   copy a graph, because the source checks the destination's certificate.
   It can no longer take a graph, rewrite another node's claim, or delete
   another owner's graph.
7. **Cost.** A new control-plane layout, so an opt-in upgrade of the
   cluster's etcd data, recorded by a layout version key (Q10); creation
   and quota checks that grow with the number of nodes; a watch over all
   `n/*/graphs/` keys for routing.

### 7. Compatibility

- **Off by default.** With `KNOTREL_CLUSTER_INTERNAL_TLS=off`,
  `KNOTREL_CLUSTER_ETCD_AUTH=none` and `KNOTREL_TLS=off`, a 1.8 node behaves
  as a 1.7 node: same settings, same wire behavior, same deployment
  conditions. A 1.7 node and a 1.8 node with these defaults can share a
  cluster during a rolling upgrade.
- **No control-plane data change in 1.8.0.** The roles of decision 3 work
  on the 1.5 key layout, so no etcd data upgrade is needed. #409 changes
  the layout and brings its own opt-in upgrade.
- **Turning internal mTLS on** is a rolling restart, node by node, with
  certificates in place. Ownership is not affected: graphs stay with their
  owner across a restart. Moves between nodes with different settings are
  refused before they start (decision 2.3), so drains and move requests
  wait until every node has `mutual`.
- **Turning etcd authentication on:** create the roles, the users and the
  root user; restart every node with `password`; then run
  `etcdctl auth enable`. A node still on `none` at that moment loses its
  lease and stops serving its created graphs until it is restarted with
  `password`.
- **Turning client TLS on** changes the listener's scheme: the gateway,
  probes, the console (`KNOTREL_CONSOLE_UPSTREAM=https://...`) and clients
  must switch to `https://` at the same time.
- All new settings and answers are Experimental, like the rest of cluster
  mode; `KNOTREL_TLS` is Experimental too in 1.8.0.

### 8. Qualification

Descriptive cluster cells in the 1.8.0 qualification, each run with the
feature off and on, on the same hardware and etcd (three members):

1. **Control-plane latency with etcd authentication**: median and p99 of
   graph creation, of a claim (a node restart re-claiming N graphs) and of a
   lease renewal round trip, with `none` and `password`; the cost of one
   authentication; renewal latency during token refreshes (a 30-minute
   run, JWT tokens).
2. **Migration with internal mTLS**: copy throughput (MiB/s) of a durable
   graph of fixed size and the cutover's write suspension (median and p99
   over several moves), with `off` and `mutual`.
3. **Client TLS cost** (only if the stretch goal lands): requests per second
   and p99 of a small read and a batch write on one node, plain and TLS,
   with kept-alive connections and with a new connection per request.

No cell has a pass threshold, except correctness: no lease lost and no
unconfirmed commit during the runs. The single-node cells are carried from
1.7.0, since the default path does not change.

## Alternatives considered

- **gRPC with certificate common names for etcd.** No password, one
  credential per node. Rejected for 1.8.0 (decision 3.2): a new HTTP/2 and
  protobuf stack, `protoc` or checked-in generated code, and a rewrite of a
  qualified transport. It stays the fallback if the gateway refuses tokens.
- **Keep TLS in a service mesh.** Valid, and still supported with `off`.
  It cannot bind a peer to its registered node, and leaves deployments
  without a mesh with no node-to-node protection.
- **Node ID in the certificate (SPIFFE URI or a node-ID DNS name).**
  Matches mesh identities, but needs an X.509 parser and a naming rule for
  IDs with `_`. Left as Q2.
- **A plain listener next to the TLS one** (client or internal). Allows a
  silent downgrade and doubles the exposure. Rejected.
- **Per-node isolation in 1.8.0 with the current layout.** Impossible:
  claims and entries are keyed by graph (decision 3.3). Deferred to #409.
- **Knotrel as a CA** that issues node certificates at join. Puts a signing
  key inside the cluster it protects. Rejected.

## Consequences

- Conditions 2 and 3 of ADR 0029 can be met by Knotrel itself, and a stolen
  node credential can be revoked alone. A single node's credentials still
  reach every graph's keys until #409.
- One more secret per node (the etcd password file) when etcd
  authentication is on.
- The threat model and the deployment guide change with the implementation
  (drafts below). ADRs 0025, 0026 and 0029 carry a pending amendment that
  points here, to be accepted with this ADR.
- New metrics, named in the implementation PRs: reloads and reload failures
  per listener, internal TLS refusals by reason, and etcd authentications
  by outcome.

## Open questions for the maintainer

- **Q1.** etcd authentication: token authentication on the JSON gateway
  (recommended), or a gRPC client with certificate common names?
- **Q2.** Peer identity in the internal certificate: the host of the
  registered internal URL (recommended, no new dependency), or a SPIFFE URI
  or node-ID DNS name, which needs an X.509 parser?
- **Q3.** With internal mTLS on, does condition 1 of ADR 0029
  (reachability by cluster nodes only) stay required (recommended), or
  become a recommendation?
- **Q4.** Revocation by etcd user removal and short-lived certificates only
  (recommended), or also an optional CRL file (rustls supports CRLs)?
- **Q5.** With `password`, may a node continue without a token while etcd
  says authentication is not enabled (recommended, it allows a switch
  without downtime), or must it refuse to start?
- **Q6.** Internal mTLS on with etcd authentication off: a startup warning
  (recommended), or a startup failure?
- **Q7.** In 1.8.0, refuse `KNOTREL_AUTH=gateway-identity` with client TLS
  (recommended), until #410 lets a gateway certificate authorize forwarded
  identities?
- **Q8.** Is etcd's per-user log of refusals enough for "audit per node" in
  1.8.0 (recommended), or should Knotrel's audit (`KNOTREL_AUDIT`) also
  record each node's control-plane transitions?
- **Q9.** Certificate reload: a fixed 30-second poll (recommended, works on
  every platform), or a setting, or a signal on Unix?
- **Q10.** #409 upgrade of the etcd data: an offline rewrite with every node
  stopped (recommended), or an online period in which nodes read both
  layouts?
- **Q11.** #409 adoption through an operator etcd user writing
  `/knotrel/admin/`: is that operational cost acceptable, or should a node
  keep the right to adopt (weaker isolation)?

## Appendix: draft amendments to the threat model and the deployment guide

Pending approval of this ADR. They are applied by the implementation PRs,
not before, because both documents describe what a release does. The
amendments of ADRs 0025, 0026 and 0029 are in those files, marked as
pending.

### Threat model, section 11

- **A11** becomes: "etcd client credentials: each node's client key and
  certificate and, with `KNOTREL_CLUSTER_ETCD_AUTH=password`, its etcd
  password. Without etcd authentication, whoever holds an accepted
  certificate can read and write the whole catalog. With it, a node's
  credentials write every key except other nodes' registrations (until
  #409)." New **A12**: "internal TLS credentials: each node's internal
  certificate and key. They let their holder act as that node on the
  internal listener while its registration is live."
- **B8**: "Node → node, plain HTTP, or TLS 1.3 with a client certificate on
  both ends with `KNOTREL_CLUSTER_INTERNAL_TLS=mutual`; with `mutual`, the
  peer's certificate must be valid for the host of its registered internal
  URL; conditions 2 and 3 in the infrastructure only with `off`."
- **B9**: add "with `password`, one etcd user per node with the roles
  `knotrel-read`, `knotrel-write` and `knotrel-node-<id>`".
- **T8.1** and **T8.2**: with `mutual`, mitigated in Knotrel (peer bound to
  its registration, TLS 1.3); with `off`, unchanged.
- **T8.10**: with `password`, a compromised node can no longer rewrite other
  nodes' registrations, and it is revoked by deleting its etcd user; it can
  still rewrite claims, entries, moves and tokens of any graph (C2, partly
  resolved).
- **C2**: "Partly resolved in 1.8.0 (ADR 0033): one etcd user per node,
  registrations isolated. Claims, entries and moves are isolated in #409."
- New threats:
  - **T8.15** stolen internal certificate: usable only while the node's
    registration is live and for that node's host; mitigations: short
    lifetimes, revocation through the etcd user.
  - **T8.16** registration rewrite to redirect peers or hints: refused by
    etcd with `password`; without it, a warning at startup.
  - **T8.17** header authenticator on a TLS client listener: refused at
    startup.
  - **T8.18** disclosure of the etcd password file: one node's access;
    file permissions, rotation by changing the user's password.
- Residual risks: the first two bullets change as above.

### Cluster deployment guide

- **Conditions:** with `KNOTREL_CLUSTER_INTERNAL_TLS=mutual`, conditions 2
  and 3 are met by Knotrel; condition 1 stays; condition 4 gains etcd user
  authentication when `KNOTREL_CLUSTER_ETCD_AUTH=password`. The sentence
  "the internal advertise URL must be plain `http://`" is replaced by the
  rule of decision 2.1.
- **Settings table:** `KNOTREL_CLUSTER_INTERNAL_TLS`,
  `KNOTREL_CLUSTER_INTERNAL_CA_FILE`, `KNOTREL_CLUSTER_INTERNAL_CERT_FILE`,
  `KNOTREL_CLUSTER_INTERNAL_KEY_FILE`, `KNOTREL_CLUSTER_ETCD_AUTH`,
  `KNOTREL_CLUSTER_ETCD_PASSWORD_FILE`.
- **New section "Node certificates":** what an internal certificate must
  name, a recommended lifetime, rotation by atomic rename, CA rotation with
  a bundle, and revocation.
- **etcd section:** replace "Do not turn on etcd's user authentication" with
  the steps below, recommend JWT tokens (`--auth-token jwt,...`), and keep
  the dedicated cluster and the Knotrel-only client CA.

  ```sh
  etcdctl role add knotrel-read
  etcdctl role grant-permission knotrel-read read /knotrel/ --prefix
  etcdctl role add knotrel-write
  etcdctl role grant-permission knotrel-write write /knotrel/ /knotrel/nodes/
  etcdctl role grant-permission knotrel-write write /knotrel/nodes0 /knotrel0
  # for each node, here n1:
  etcdctl role add knotrel-node-n1
  etcdctl role grant-permission knotrel-node-n1 write /knotrel/nodes/n1
  etcdctl user add n1 --interactive=false < n1.password
  etcdctl user grant-role n1 knotrel-read
  etcdctl user grant-role n1 knotrel-write
  etcdctl user grant-role n1 knotrel-node-n1
  # once every node runs with KNOTREL_CLUSTER_ETCD_AUTH=password:
  etcdctl auth enable
  ```

  The commands are checked against etcd 3.5 and 3.6 by the implementation's
  CI test before they are published.
- **Revoking a node:** `etcdctl user delete <id>`; the node stops serving
  within the lease time-to-live and its graphs are handled as in
  [When a node is lost](../cluster-deployment.md#when-a-node-is-lost).
- **Rolling restarts:** the order of decision 7 for turning each feature on.
