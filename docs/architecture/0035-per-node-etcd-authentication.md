# ADR 0035: one etcd user per node

Status: Accepted on 2026-12-24. Proposed on 2026-12-17 in [#414](https://github.com/knotrel/knotrel/pull/414)
for [#402](https://github.com/knotrel/knotrel/issues/402) and
[#333](https://github.com/knotrel/knotrel/issues/333) part 1, milestone 1.8.0.
The maintainer approved the direction on 2026-12-17:
- **option A** for Q1 (tokens on the JSON gateway), Q12 (both token types,
  JWT recommended) and Q13 (keep-alives as a documented residual);
- **option B** for Q8 (Knotrel audit events for control-plane transitions,
  decision 4).

For Q5 the maintainer required an explicit migration mode and the refusal of
an unexpected disable (decision 1). Implemented for 1.8.0 in
[#422](https://github.com/knotrel/knotrel/pull/422). The maintainer gave final approval on 2026-12-24.

It amends:
- [ADR 0025](0025-etcd-control-plane.md) decision 3;
- [ADR 0026](0026-ownership-epochs-and-fencing.md) decision 2;
- [ADR 0029](0029-migration-transport-trust-boundary.md) condition 4.

The amendments are noted in those files.

Related: [ADR 0033](0033-node-identity-and-certificate-binding.md) (identity,
revocation, order of change), [ADR 0037](0037-per-node-write-isolation.md)
(#409).

## Context

- **No etcd user authentication today.** etcd accepts any client certificate
  signed by its client CA. Any node, or a stolen node certificate, can read
  and write every Knotrel key (threat model A11, C2, T8.10).
- **The JSON gateway.** Knotrel talks to etcd's JSON gateway over hyper and
  rustls, so no build needs `protoc`. In 1.5, `etcdctl auth enable` made etcd
  refuse every Knotrel request.
- **Who writes which keys.** Only `nodes/<node>` is written by one node
  alone. Claims, entries, moves, tokens, tenant counts, reservations and
  drains are written by whichever node acts on a graph.
- **etcd roles** grant `read`, `write` or `readwrite` on a key or a range.
  Grants only add.

**What etcd does**, checked on 2026-12-17 with the official images:
- versions: 3.5.21 and 3.6.5;
- tokens: simple and JWT;
- setups: one member, then a three-member cluster with plain-HTTP peers;
- clients: client certificates without a common name, the roles of
  decision 3, and requests through curl to the gateway and etcdctl over
  gRPC.

Every result was the same on both versions. Scripts, raw output and image
digests are on #414.

| Behavior | Result |
| --- | --- |
| A client certificate **with a common name**, any gateway request | Refused while authentication is on: "CommonName of client sending a request against gateway will be ignored" |
| A certificate without a common name, plus a token in `Authorization` | Works |
| No token, permission denied, both branches of a transaction | Codes 3 `user name is empty` and 7 `permission denied`. etcd checks both branches of a transaction. A transaction may compare keys the user can only read, such as another node's registration |
| The token or the certificate: which one decides the user? | The token. Over gRPC, a common name logs in as that user with no password |
| Lease grant and keep-alive with any token, an expired token or none, and after the user is deleted | Allowed. etcd does not authorize keep-alives |
| Revoking another user's lease that holds `nodes/n1` | Refused |
| Expired token | Code 16. A JWT has a fixed lifetime; a simple token is extended by use |
| Users or roles changed | **JWT:** any change refuses every JWT of every user on every member, with code 3 `revision of auth store is old`. **Simple:** only the changed user's tokens are refused (code 16) |
| Member restart | **JWT:** unaffected. **Simple:** every token is refused on the restarted member (code 16) and still accepted on the others |
| A token issued by one member | Accepted by all members |
| Leader moved, then the leader killed, under load | **JWT:** no refusal from a surviving member. **Simple:** refusals only from the restarted member. Requests to the killed member got no answer. Keep-alives on surviving members continued: the longest gap was 1.1 to 2.6 s against a 0.5 s interval |
| All four nodes re-authenticate at once after one role change (JWT) | 83 to 123 ms each, against 71 to 85 ms for one alone |
| Password changed, user deleted, or role revoked | The old token and the old password are refused at once |
| A certificate from a new CA | Refused until the member restarts with a bundle that holds the new CA. The trusted CA file is not reloaded |
| A watch opened before user delete, lease revoke and leader move | Keeps delivering events. It ends when its member restarts, and reopening it is refused |
| `/v3/auth/status` with authentication on | Needs root: nodes get code 7 |
| `/v3/auth/authenticate` with authentication off | Code 9 `authentication is not enabled` |
| After `auth disable` | Every token is ignored: valid, expired, garbage or none |

## Decision

1. **Token authentication on the JSON gateway** (Q1).
   `KNOTREL_CLUSTER_ETCD_AUTH` takes one of three values:
   - `none` (default): no authentication, as in 1.7;
   - `password`;
   - `transition`.

   `password` and `transition` read the node's password from
   `KNOTREL_CLUSTER_ETCD_PASSWORD_FILE`. The etcd user is the node ID.
   - **Tokens.**
     - The node authenticates and sends the token on every request and new
       watch, with one authentication in flight at a time.
     - It refreshes the token on the lease lane before half its lifetime.
     - Codes 16, 3 `revision of auth store is old` and 3
       `user name is empty` are refusals with nothing applied. The node
       re-authenticates and retries once; none of them is an unknown
       outcome.
     - The 3-member check showed when that happens: after any change to
       users or roles (JWT), and after a member restart (simple).
   - **The certificate** must have no common name. A refusal with etcd's
     "CommonName" message is logged with its cause and the fix.
   - **Password rotation.** The node keeps its previous password, so "file
     first, then `etcdctl user passwd`" never locks it out.
   - **Migration mode (Q5).** Only `transition` runs without a token.
     - While etcd answers code 9, a `transition` node works without a token
       and logs a warning on every check.
     - Once it authenticates, it records in its data directory that it has
       seen authentication on. From then on it behaves as `password`, even
       after a restart.
     - The operator turns migration mode off by setting `password` once
       every node authenticates.
     - Setting `none` deletes the record.
   - **An unexpected disable is refused.**
     - **Detection while running.** A `password` node, or a `transition`
       node that has seen authentication on, runs an **authentication
       probe** every 5 seconds on the lease lane, separately from its token
       refreshes and its catalog traffic:
       1. a count-only range read of `/knotrel/admin/etcd-auth` **without a
          token**. With authentication on, etcd refuses it (code 3
          `user name is empty`). An answer means that authentication is off,
          because a disabled cluster accepts requests with no token;
       2. on that refusal, the same read **with** the node's token, which
          keeps the node's copy of the rollback record (next point) no
          older than one probe.

       Both reads are cheap: no password hashing, unlike `/v3/auth/authenticate`.
       A probe that gets no answer within the request timeout proves
       nothing either way and is repeated at the next interval. Code 9 from
       `/v3/auth/authenticate` at startup and at each token refresh is a
       second signal.
     - **Bound.** While etcd is reachable, a node detects a disable at most
       **10 seconds** after etcd applies it: one probe interval (5 s) plus
       one request timeout (5 s, ADR 0025). Clock drift adds at most the
       drift margin of ADR 0026 decision 4. While etcd is unreachable, no
       probe completes, but no renewal completes either, so the node stops
       serving at its local lease deadline (ADR 0026 decision 4).
     - **Response: fail closed.** A disable is unexpected unless the last
       rollback record the node read while authentication was on says
       `rollback` (next point). On an unexpected disable the node, at once
       and without waiting for its lease deadline:
       - stops serving every graph, as on a lost lease;
       - stops writing to etcd, its lease keep-alives included;
       - reports not ready on `/ready`;
       - logs an error and writes the audit event `etcd_auth_disabled`;
       - keeps probing every 5 seconds.

       It joins again through the normal claim path once a probe is refused
       again. With authentication off at startup, it refuses to start.
     - **How the bound is verified,** with the implementation:
       - **Deterministically:** a test on the in-memory control plane with a
         controllable clock disables authentication at every phase of the
         probe interval. It asserts that the node stops serving and reports
         not ready no later than interval plus timeout after the disable,
         and that it applies no write after detecting it.
       - **Against etcd:** a test in the gated etcd suite enables
         authentication, runs a node with `password`, then runs
         `etcdctl auth disable` 20 times at random offsets. It measures the
         time from etcd's answer to the node's `/ready` turning 503, and
         fails on any value above 10 seconds plus 1 second of scheduling
         slack. It runs on one member in CI, and on three members with a
         leader move through `scripts/etcd-stall-check.sh`.
   - **Intended rollback.** Only root can turn authentication off, and only
     root can write the rollback record.
     1. Turn mutual TLS off on every node (ADR 0034).
     2. While authentication is still on, root writes
        `/knotrel/admin/etcd-auth` = `rollback`. Nodes read it, and they
        trust it because no node's role can write `/knotrel/admin/`
        (decision 3).
     3. `etcdctl auth disable`. Nodes continue without a token and log an
        audit event.
     4. Set `KNOTREL_CLUSTER_ETCD_AUTH=none` with a rolling restart, then
        delete the record.

     Deleting the record before step 3 cancels the rollback. A record found
     while authentication is off is never trusted, because anyone could have
     written it.
   - **Token types** (Q12). Simple and JWT tokens both work. The guide
     recommends JWT:
     - JWT survives member restarts;
     - a simple token is refused by any member that restarted, which costs a
       re-authentication on each rolling restart.
2. **The gateway rather than gRPC.**
   - **gRPC** gives identity from the certificate alone. It needs `tonic`,
     `prost`, `h2` and `protoc` or checked-in generated code. It also
     rewrites a transport (about 840 lines) and a codec (about 960 lines)
     whose failure semantics were qualified for 1.5 to 1.7.
   - **The gateway** keeps every dependency and every qualified error rule.
     Its price is one password file per node, and certificates without a
     common name.
   - Lease keep-alives are unauthorized in both, because that is etcd server
     behavior.
3. **Roles.** Every node's user gets three roles:
   - `knotrel-read`: `read` on the prefix `/knotrel/`.
   - `knotrel-write`: `write` on three ranges, `[/knotrel/, /knotrel/admin/)`,
     `[/knotrel/admin0, /knotrel/nodes/)` and `[/knotrel/nodes0, /knotrel0)`.
     That is everything except operator records and node registrations, so
     a key kind added later needs no new grant.
   - `knotrel-node-<id>`: `write` on the single key `/knotrel/nodes/<id>`.

   Leases need no grant. The implementation runs the etcd suite with these
   roles and checks that no code path, not even an unexecuted transaction
   branch, writes another node's registration or revokes another node's
   lease.

   With ADR 0037 these roles become one role per node on `/knotrel/n/<id>/`.
   The operator prefix `/knotrel/admin/` stays root-only.
4. **Audit events** (Q8, option B).
   - **Target.** In cluster mode every node writes control-plane audit
     events on the log target `knotrel::audit::cluster`.
     - This is separate from `KNOTREL_AUDIT`, which records client requests
       by gateway subject. Here the actor is the node's etcd identity.
     - It does not depend on `KNOTREL_AUTH`.
   - **Events.** One for each transition the node performs or refuses:
     - register, lease lost or revoked;
     - claim, release, creation, deletion;
     - move start, commit and abort;
     - drain, adoption, promotion, a change to a replica set (ADRs 0038 to
       0042);
     - etcd authentication refused;
     - unexpected disable detected, rollback record seen;
     - a peer refused on the internal listener (ADR 0034).
   - **Fields:**
     - `event`, a snake_case name such as `claim`, `move_commit` or
       `replica_add`;
     - node, graph, epoch, the etcd revision of the transaction;
     - `outcome`: `applied`, `refused` or `lost`;
     - `reason`.

     Replication adds its own fields where needed (ADR 0042). The revision lets an operator compare an event
     with etcd's history until compaction.
   - **Limits, stated in the guide:**
     - The events record what an honest node does. A compromised node can
       omit, falsify or invent its own events.
     - etcd logs refusals by user but not successful requests. So a
       successful write by a compromised node shows in another node's events
       only when that node acts on it, for example by refusing a record it
       cannot justify (ADR 0037).
     - Like every Knotrel log line, the events are not a tamper-evident
       store. Retention and integrity belong to the log pipeline.
5. **Compatibility.**
   - `none` behaves as 1.7.
   - The roles work on the 1.5 key layout. ADR 0035 alone needs no data
     upgrade.
   - The order of change and of rollback is in ADR 0033 decision 8.

## Alternatives considered

- **gRPC with certificate common names.** Rejected for 1.8.0 (decision 2).
- **Continue without a token whenever etcd answers code 9.** That was the
  first draft of Q5. A root compromise or an operator error would silently
  drop every authorization check. Replaced by the explicit `transition` mode
  and the rollback record.
- **Audit from etcd's log only** (Q8, option A). It misses every successful
  write. Not chosen.
- **A Knotrel command that revokes a node.** It would need root credentials
  inside Knotrel. The documented `etcdctl` procedures do the same (Q13).

## Consequences

- Node registrations and operator records are isolated, and a node can be
  revoked alone (ADR 0033 decision 6).
- Operators reissue etcd client certificates without a common name, keep one
  password file per node, and restart etcd members to rotate the client CA.
- Every change to users or roles makes every node re-authenticate once
  (JWT).
- A node can still write claims, entries, moves and tokens of any graph
  until ADR 0037, and keep any lease alive (threat model T8.19, residual).
- **Planned with the implementation:**
  - the configuration guide gets the three values of
    `KNOTREL_CLUSTER_ETCD_AUTH`, the roles, the transition and rollback
    commands, and the revocation procedures;
  - the threat model gets A11, B9, C2, T8.9, T8.10 and new threats T8.16,
    T8.18 and T8.19;
  - knotrel-benchmarks gets a descriptive cluster cell: control-plane
    latency with and without authentication, and renewal latency during the
    re-authentication of all nodes.
