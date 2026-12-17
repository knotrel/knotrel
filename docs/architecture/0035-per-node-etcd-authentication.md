# ADR 0035: one etcd user per node

Status: **Proposed** on 2026-12-17, awaiting the maintainer's approval.
Issues: [#402](https://github.com/knotrel/knotrel/issues/402),
[#333](https://github.com/knotrel/knotrel/issues/333) part 1. Milestone 1.8.0.
Nothing in this ADR is implemented; the etcd behavior it relies on was
checked (see "Verification"). It amends
[ADR 0025](0025-etcd-control-plane.md) decision 3,
[ADR 0026](0026-ownership-epochs-and-fencing.md) decision 2 and
[ADR 0029](0029-migration-transport-trust-boundary.md) condition 4 (pending
amendments in those files). Open questions: Q1, Q5, Q8, Q12 and Q13.

Related: [ADR 0033](0033-node-identity-and-certificate-binding.md) (identity,
lifecycle, upgrade order), [ADR 0037](0037-per-node-write-isolation.md)
(#409).

## Context

- **etcd accepts any client certificate signed by its client CA.** Knotrel
  does not use etcd's user authentication, so any node, or a stolen node
  certificate, can read and write every Knotrel key (threat model A11, C2,
  T8.10).
- **The JSON gateway.** Knotrel's etcd client talks to etcd's JSON gateway
  (`/v3/...`) over hyper and rustls with the `ring` provider. WP-C chose the
  gateway so that no build needs `protoc`. In 1.5 we found that with
  `etcdctl auth enable`, etcd refuses every request from Knotrel nodes
  (etcd 3.6.5).
- **Who writes which keys.** Under `/knotrel/` the client writes `graphs/`,
  `index/`, `tenants/`, `claims/`, `migrations/`, `tokens/`, `moves/`,
  `reservations/<node>`, `drains/<node>` and `nodes/<node>`
  (`crates/knotrel-cluster/src/etcd/codec.rs`). Only `nodes/<node>` is
  written by one node alone: `register_node`, bound to the node's lease.
  Every other kind is written by whichever node creates, claims, places or
  moves a graph, or receives the administration request.
- **etcd's access model.** A role grants `read`, `write` or `readwrite` on a
  single key or on a range `[key, range_end)`. Grants only add; there is no
  deny.

## Verification

Run on 2026-12-17 with the official images. The script and the full
results are on [#414](https://github.com/knotrel/knotrel/pull/414).

- **Images:** `gcr.io/etcd-development/etcd:v3.6.5` (`sha256:042ef9c0…`)
  and `:v3.5.21` (`sha256:fd158fbe…`), single member.
- **etcd flags:** `--client-cert-auth --trusted-ca-file`, HTTPS client URLs,
  each version once with simple tokens (`--auth-token-ttl=6`) and once with
  JWT tokens (`ttl=6s`).
- **Clients:** throwaway CA and client certificates, the roles of decision
  3, users `n1` and `n2`, then `etcdctl auth enable`.
- **Requests:** curl to the gateway, and etcdctl over gRPC.

Every result below was the same on 3.5.21 and 3.6.5, except where token
types differ.

| # | Case | Result |
| --- | --- | --- |
| 1 | Client certificate **with a common name** (`CN=n1`), any gateway request, `/v3/auth/authenticate` included, with or without a token | **Refused**: "CommonName of client sending a request against gateway will be ignored and not used as expected". Token authentication on the gateway is impossible with such certificates |
| 2 | Client certificate **without a common name** (SAN only), token from `/v3/auth/authenticate` in the `Authorization` header | **Works** (HTTP 200) |
| 3 | Same certificate, no token | Refused: `user name is empty` (code 3) |
| 4 | Writes outside `/knotrel/`, to `nodes/n2` as n1, and to `nodes/n10` as n1 | Refused: `permission denied` (code 7) |
| 5 | n1 writes `nodes/n1`, a claim, a catalog key; reads the prefix; runs a transaction that compares `nodes/n2` and writes `graphs/` | Allowed |
| 6 | A transaction that writes `nodes/n2` only in its failure branch | Refused: etcd checks both branches |
| 7 | n1's certificate with n2's token | Acts as n2: the token decides the user, not the certificate |
| 8 | gRPC with a `CN=n1` certificate and no password | Logs in as user `n1`. With a certificate without a common name: `permission denied` |
| 9 | n1 grants a lease, binds `nodes/n1` and a claim, keeps it alive, revokes it | Allowed |
| 10 | n2 revokes a lease that holds `nodes/n1` | Refused: `permission denied` |
| 11 | **Lease keep-alive** with another user's token, with an expired token, with no token, after the owner's user was deleted | **Allowed in every case.** etcd does not authorize keep-alives. A lease grant without a token is allowed too |
| 12 | A token used after its lifetime | Refused: `invalid auth token` (code 16). JWT: fixed lifetime, not extended by use. Simple: extended by each use |
| 13 | Role revoked from n1, n1 reuses its token | Simple: `permission denied`. JWT: `revision of auth store is old` (code 3). After re-authentication: `permission denied` |
| 14 | Any change to users or roles (here: a role granted to n2), n1 reuses its JWT | JWT: `revision of auth store is old` for n1 too. Simple: still valid |
| 15 | User deleted, or its password changed: old token | Simple: `invalid auth token`. JWT: `revision of auth store is old`. Authentication as the deleted user fails |
| 16 | **Watch opened before the user is deleted** | **Keeps delivering events** after the deletion. A new watch without a valid token is canceled at creation |
| 17 | Lease of a deleted user, kept alive with no token past its TTL | Still alive. `etcdctl lease revoke` as root ends it |
| 18 | `/v3/auth/authenticate` while authentication is off | `authentication is not enabled` (code 9) |
| 19 | After `etcdctl auth disable`: requests with a valid, an expired or a garbage token, or none | All accepted: etcd ignores tokens |
| 20 | `etcdctl user add <id> --interactive=false`, password on standard input with a trailing newline | Works; the newline is not part of the password |

The design holds, with three corrections that the check forced:

- **Node etcd client certificates must have no common name** (case 1). This
  also closes case 8: a certificate whose common name names a user would
  log in as that user over gRPC without the password.
- **Deleting the user does not stop a node** (cases 11, 16, 17). Revocation
  needs `etcdctl lease revoke` as root
  ([ADR 0033](0033-node-identity-and-certificate-binding.md) decision 6).
- **Any change to users or roles invalidates every node's JWT** (case 14).
  Nodes must re-authenticate on code 3 `revision of auth store is old` as
  well as on code 16, and all of them do so at the same time.

## Decision

1. **Token authentication on the JSON gateway** (Q1). New setting
   `KNOTREL_CLUSTER_ETCD_AUTH`: `none` (default) or `password`. With
   `password`:
   - **Credentials.** `KNOTREL_CLUSTER_ETCD_PASSWORD_FILE` is required. The
     etcd user is the node ID; there is no setting for another name.
   - **Client certificate.** It is still presented, and must have no common
     name. A node whose authentication is refused with etcd's "CommonName …
     ignored" message logs an error naming that cause and the fix.
   - **Token use.** The node calls `/v3/auth/authenticate`, then sends the
     token in the `Authorization` header of every request and every new
     watch. At most one authentication is in flight per node. Tokens are
     refreshed before half their lifetime, on the lease lane, so a refresh
     never queues behind catalog traffic.
   - **Refusals that mean "authenticate again".** Code 16
     (`invalid auth token`), code 3 `revision of auth store is old`, and
     code 3 `user name is empty`. Each is a refusal with nothing applied: the
     node authenticates again and retries the request once. They are never
     reported as an unknown outcome. That matches the current
     classification, where only codes 1, 2, 4, 10 and 14 may have applied.
   - **etcd authentication still off.** If etcd answers code 9
     (`authentication is not enabled`), the node continues without a token,
     logs a warning, and authenticates when a request is refused with
     `user name is empty`. This allows step 2 of ADR 0033 decision 8 without
     downtime (Q5).
   - **Password rotation.** The node keeps the previous password in memory
     and tries it when the current file's password is refused, so the order
     "update the file, then `etcdctl user passwd`" never locks it out.
   - **Token types.** Both simple and JWT tokens work (cases 12 to 15). The
     guide recommends JWT, as etcd's documentation does for production
     (Q12).
2. **Why the gateway and not gRPC.**

   | | Token on the JSON gateway (chosen) | gRPC with the certificate's common name |
   | --- | --- | --- |
   | New crates (`deny.toml`) | None | `tonic`, `prost`, `h2` and their transitive crates |
   | `protoc` | Not needed | Needed by `tonic-build`, unless the generated code is checked in and checked for drift in CI |
   | Code changed | Authentication, a header, re-authentication on three refusals | Transport (≈840 lines) and codec (≈960 lines) rewritten, and the qualified classification of unknown outcomes requalified |
   | Per-node secret | A password file as well as the key | None beyond the key |
   | Certificates | Must have no common name (case 1) | The common name must be the node ID |
   | Lease keep-alives unauthorized (case 11) | Yes | Yes: it is etcd server behavior, not the gateway's |
   | Tokens invalidated by role changes (case 14) | Yes, with JWT | No tokens |
   | Watches | Chunked JSON, as today | Bidirectional streams |

   gRPC gives a cleaner identity: the certificate alone, with no password. It
   costs an HTTP/2 and protobuf stack and a rewrite of a transport whose
   failure semantics were qualified for 1.5 to 1.7. The gateway keeps every
   dependency and every qualified error rule. Its price is one secret file
   per node and certificates without a common name, both of which the same
   PKI and secret store provide.
3. **Roles.** The operator creates three roles. Every node's user gets all
   three:

   | Role | Permission | Keys |
   | --- | --- | --- |
   | `knotrel-read` | `read` | the prefix `/knotrel/` |
   | `knotrel-write` | `write` | `[/knotrel/, /knotrel/nodes/)` and `[/knotrel/nodes0, /knotrel0)`: the whole prefix except node registrations |
   | `knotrel-node-<id>` | `write` | the single key `/knotrel/nodes/<id>`, not a prefix, so `nodes/n1` does not cover `nodes/n10` |

   - The two ranges of `knotrel-write` leave out `nodes/` without listing
     the other kinds, so a kind added later needs no new grant. `0` is the
     byte after `/`.
   - Leases need no grant (case 11). A node revoking its own lease needs
     write permission on the keys bound to it, its registration and its
     claims, which the roles give (case 9).
   - The implementation checks two things: that no code path writes another
     node's registration or revokes another node's lease, even in an
     unexecuted transaction branch (case 6); and that the etcd test suite
     passes with authentication on and these roles.

   **What this gives in 1.8.0:**
   - no node can forge, rewrite or delete another node's registration, and
     through it the client URL in hints and the internal URL that
     [ADR 0034](0034-internal-listener-mutual-tls.md) binds;
   - a single node can be revoked (ADR 0033 decision 6) without reissuing
     anything for the others.

   **What it does not give:**
   - a node can still write claims, entries, moves and tokens of any graph,
     and keep any lease alive. ADR 0037 closes the first; the second is
     etcd behavior (Q13).
4. **Audit** (Q8).
   - Each node acts as its own etcd user, so etcd's log names the node in
     authentication failures and permission refusals.
   - etcd does not log successful requests by user. A successful write by a
     compromised node is attributable in 1.8.0 only through its effects.
   - With ADR 0037, every key a node writes is under its own name, which
     makes every record attributable.
5. **Compatibility.**
   - With `none`, a 1.8 node behaves as in 1.7.
   - The roles work on the 1.5 key layout, so 1.8.0 changes no
     control-plane data and needs no data upgrade.
   - The order for turning it on, the rollback and what fails if a step is
     skipped are in ADR 0033 decision 8.

## Qualification

A descriptive cluster cell for 1.8.0, **control-plane latency with etcd
authentication**:

- median and p99 of a graph creation, of a claim (a node restart that
  re-claims N graphs) and of a lease renewal round trip, with `none` and
  with `password` (JWT);
- the cost of one authentication;
- renewal latency during token refreshes, and during the herd of
  re-authentications that follows one `etcdctl role grant-permission`
  (case 14), in a 30-minute run.

There is no threshold. Correctness is still required: no lease lost and no
unconfirmed commit.

## Alternatives considered

- **gRPC with certificate common names.** Rejected for 1.8.0 (decision 2).
  It remains the choice if the maintainer prefers certificate-only identity
  over avoiding the HTTP/2 and protobuf stack.
- **Per-node isolation of every key in 1.8.0.** Impossible on the current
  layout, because claims and entries are keyed by graph. ADR 0037.
- **A Knotrel command that revokes a node.** A node's own credentials cannot
  revoke another node's lease (case 10), so such a command would need etcd's
  root credentials. The documented `etcdctl` procedure does the same without
  Knotrel holding root (Q13).

## Consequences

- etcd's user authentication becomes usable. Node registrations are
  isolated, and a node can be revoked alone.
- Operators reissue etcd client certificates without a common name, and
  distribute one password file per node.
- Every change to etcd's users or roles makes every node re-authenticate
  once (JWT).

## Draft amendments, applied with the implementation

**Threat model, section 11:**

- **A11:** "each node's client key and certificate (without a common name)
  and, with `password`, its etcd password. Without etcd authentication,
  whoever holds an accepted certificate can read and write the whole
  catalog. With it, a node's credentials can write every key except other
  nodes' registrations (until ADR 0037), and can keep any lease alive."
- **B9:** adds "with `password`, one etcd user per node with the roles
  `knotrel-read`, `knotrel-write` and `knotrel-node-<id>`".
- **T8.9:** adds token authentication. **T8.10:** a compromised node can no
  longer rewrite other nodes' registrations, and is revoked by the procedure
  of ADR 0033 decision 6.
- **C2:** "Partly resolved in 1.8.0 (ADR 0035): one etcd user per node, and
  registrations are isolated. Claims, entries and moves are isolated by
  ADR 0037."
- New threats:
  - **T8.16** a registration rewrite to redirect peers or hints: refused by
    etcd with `password`.
  - **T8.18** disclosure of a password file: gives one node's access.
    Mitigated by file permissions and rotation.
  - **T8.19** keep-alives of another node's lease: delayed expiry, no second
    owner. Ended by root revoking the lease. Residual.

**Cluster deployment guide, etcd section:**

- Replace "Do not turn on etcd's user authentication" with:
  - client certificates without a common name;
  - JWT tokens (`--auth-token jwt,...`);
  - the commands below;
  - the revocation procedure.
- Keep the dedicated cluster and the client CA that signs only Knotrel
  nodes.

```sh
etcdctl user add root                # interactive password
etcdctl user grant-role root root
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

Revoking node n1 (the lease ID is in n1's registration):

```sh
etcdctl --user root user delete n1
etcdctl --user root lease revoke <lease-id-in-hex>
```

## Open questions for the maintainer

| Q | Alternatives | Recommended |
| --- | --- | --- |
| Q1 | Token authentication on the JSON gateway with certificates without a common name, or a gRPC client with the certificate's common name | Gateway |
| Q5 | With `password` while etcd's authentication is off: continue without a token, or refuse to start | Continue, with a warning |
| Q8 | Audit per node: etcd's per-user log of refusals in 1.8.0, or also Knotrel audit events for each control-plane transition | etcd's log in 1.8.0; full attribution with ADR 0037 |
| Q12 | Token type: support both, guide recommends JWT; require JWT; or recommend simple | Support both, recommend JWT |
| Q13 | Unauthorized lease keep-alives: accept as residual with the root revocation procedure, or add a Knotrel command that holds root credentials | Accept, document the procedure |

The reasons and the operational consequences of each alternative are in the
PR description of [#414](https://github.com/knotrel/knotrel/pull/414).
