# ADR 0033: node identity and certificate binding

Status: Proposed on 2026-12-17 in [#414](https://github.com/knotrel/knotrel/pull/414)
for [#402](https://github.com/knotrel/knotrel/issues/402). The maintainer
approved the direction on 2026-12-17, choosing option A for Q2 (the host of
the registered internal URL), Q4 (revocation by etcd and lease, no CRL), Q9
(a fixed reload poll) and Q14 (refuse wildcard and multi-node certificates).
The same decision added four requirements, all addressed here: keep the
revocation outcomes apart (decision 6), verify them by test, drop time
figures the evidence does not prove, and test the certificate cases of Q14
(decision 3). Implemented on 2026-12-18 for 1.8.0, as the maintainer
authorized, in [#432](https://github.com/knotrel/knotrel/pull/432),
[#433](https://github.com/knotrel/knotrel/pull/433) and
[#434](https://github.com/knotrel/knotrel/pull/434). The time from a
revocation to the last answer against a real etcd is not measured yet.
On control-plane layout 2, [ADR 0052](0052-signed-transfer-steps-on-layout-2.md)
(proposed) changes how decision 7 describes the transfer token.

One decision per ADR. The ADRs from #402:

- **0033 (this one):** identity, credentials and revocation.
- **[0034](0034-internal-listener-mutual-tls.md):** internal mutual TLS.
- **[0035](0035-per-node-etcd-authentication.md):** one etcd user per node.
- **[0036](0036-client-listener-tls.md):** client listener TLS.
- **[0037](0037-per-node-write-isolation.md):** per-node write isolation
  (#409).

Related: [ADR 0026](0026-ownership-epochs-and-fencing.md),
[ADR 0029](0029-migration-transport-trust-boundary.md),
[ADR 0031](0031-owner-loss-and-catalog-cleanup.md),
[ADR 0038](0038-per-graph-replication-protocol.md) to ADR 0042
(replication), [ADR 0043](0043-leader-liveness-key-for-fencing.md) (proposed liveness key).

## Context

Cluster mode (Experimental since 1.5) names each node by
`KNOTREL_CLUSTER_NODE_ID`, but no credential is bound to that name:

- etcd accepts every node's client certificate as the same anonymous client
  (threat model A11, C2, T8.10);
- on the internal listener, a node is whoever presents a move's epoch,
  destination and transfer token (B8, T8.1, T8.2).

A node's registration `nodes/<id>`, bound to its lease, holds its client URL
and its internal advertise URL. Other nodes read it to route clients and to
reach a move's source. ADRs 0034 and 0035 add two credentials per node, an
internal certificate and an etcd user. Both need one answer to "which node
is this?" and one set of rules for rotation, expiry and revocation.

The rules below rest on checks run on 2026-12-17. The commands, versions and
results are on #414.

- **etcd:** 3.5.21 and 3.6.5, simple and JWT tokens, first with one member,
  then with a three-member cluster.
- **Certificate matching:** `rustls-webpki` 0.103.17, the version in
  `Cargo.lock`, against certificates generated for each Q14 case.

## Decision

1. **Identity.** A node is its node ID. Its etcd user has exactly that name
   (ADR 0035), and its internal certificate is bound to the host in
   `nodes/<id>` (point 3).

2. **Issuance.** Knotrel issues no certificates. They come from the
   operator's PKI as PEM files, and the guide recommends lifetimes of days.
   - **Internal certificate:**
     - extended key usages `serverAuth` and `clientAuth`;
     - subject alternative names only for this node's own host. Several
       names for the same node are allowed;
     - no wildcard;
     - signed by a CA that issues each host to one node only.
   - **etcd client certificate:** `clientAuth`, and **no common name**.
     - With authentication on, etcd's gateway refuses every request from a
       certificate that has one.
     - Over gRPC, a common name that names a user logs in as that user
       without a password.

3. **Binding.** A peer is node N only when:
   - its chain verifies against the internal CA;
   - it is valid for the host of N's live registered internal URL;
   - it has no wildcard name;
   - it is not valid for the host of any other live registration.

   When two live registrations name one host, the older one keeps it.

   **A live registration is a condition, not an exclusion mechanism.**
   - A node with "stop service" or "revoke ownership" can register again
     while its etcd user exists (decision 6).
   - Until a root `lease revoke`, anyone holding an accepted client
     certificate can keep its existing lease alive.

   What excludes a node from a graph is the control-plane record that
   authorizes it: the migration record, or the leader-written replica set
   of ADR 0038 decision 8, checked on every request.

   The binding is only as strong as `nodes/<id>`, so ADR 0034 requires
   ADR 0035.

   Tested with the proposed rule:

   | Certificate | Result |
   | --- | --- |
   | Several names, all N's own | Accepted |
   | One certificate for N and M | Refused |
   | Wildcard `*.nodes.internal` | Refused |
   | A wildcard over one label (`*.internal`) | Refused by `rustls-webpki` itself |
   | Common name only, no subject alternative name | Refused |
   | Node M presenting its own certificate as N | Refused |

   Two cases pass, and only the PKI can close them:
   - **a certificate the CA issued for N's host to another node** is
     accepted as N;
   - **an unexpired certificate for an IP address** is accepted for any node
     that later registers that address.

   They are closed by the issuance rule of point 2, DNS names instead of
   IPs, and short lifetimes.

4. **Rotation.**
   - **Knotrel's own files.** Every certificate, key, CA bundle and password
     file of ADRs 0034 to 0036 is re-read every 30 seconds (Q9) and at
     startup.
     - Material that loads applies to new connections.
     - Material that does not load keeps the old one, logs a warning and
       counts in a metric.
     - After a reload, idle etcd connections and kept-alive replication
       connections are closed and reopened.
   - **etcd's own trust bundle.** etcd does not reload its trusted CA file:
     a client certificate from a newly added CA was refused until the member
     restarted. Rotating the etcd client CA therefore needs the old and new
     CA in one bundle and a rolling restart of the etcd members.
   - **Simple tokens.** A member restart, such as a rolling restart for CA
     rotation, makes every simple token that member had issued or seen
     invalid there. Nodes then re-authenticate (ADR 0035).

5. **How long each credential stays valid.** A certificate is checked only
   at the TLS handshake, and a token only on requests that carry it. "Not
   verified" marks behavior that the implementation must test before this
   ADR is accepted.

   | Credential or session | After rotation | After revocation |
   | --- | --- | --- |
   | Internal certificate, open connection | Keeps the old certificate until the connection closes | Each request re-checks the registration, the authorization for the graph and the epoch |
   | etcd client certificate, open connection | Kept until the connection closes; the pool closes idle connections after a reload | etcd does not re-check it |
   | etcd password | Changing it invalidates the user's tokens at once. The node keeps its previous password, so "file first, then `etcdctl user passwd`" never locks it out | Deleting the user refuses authentication at once |
   | etcd token | JWT: fixed lifetime, valid on every member, survives member restarts; any change to users or roles invalidates every JWT of every user. Simple: lifetime extended by use; invalidated when its own user changes, and on any member that restarts | Refused at the next request |
   | Lease and keep-alives | Unaffected | Deleting the user does **not** end them: keep-alives need no authorization. A root `lease revoke` deletes the lease's keys at once, and the next keep-alive answers with no TTL |
   | Watch opened before revocation | Unaffected | Keeps delivering events after the user is deleted, after the lease is revoked and after a leader change. It ended only when the etcd member serving it restarted. Reopening it was refused |
   | Migration in flight | The next request uses the new certificate | The source's lost claim aborts the move ([ADR 0028](0028-planned-migration-and-bounded-cutover.md)) |

6. **Three outcomes of revocation** (Q4, Q13). Each needs etcd's root
   credentials.

   - **Stop a node's service.** `etcdctl lease revoke <lease>`.
     - etcd deletes its registration and claims at once (verified).
     - Its next renewal gets no TTL, and the node drops its lease, stops
       serving its created graphs and answers with no effect (verified in
       code and in `cluster.rs::a_lost_lease_stops_serving_with_no_effect`,
       with the in-memory control plane).
     - **Temporary.** The node still holds its etcd user, so it grants a new
       lease, registers and claims its graphs again
       ([ADR 0026](0026-ownership-epochs-and-fencing.md) decision 5).
       Re-registering was verified against etcd.
     - Watches and open connections are unaffected.
   - **Revoke its ownership.** Revoke its write role, then its lease. On the
     1.5 layout that is `etcdctl user revoke-role <id> knotrel-write`. With
     ADR 0037 it is the node's role on `/knotrel/n/<id>/`, which also stops
     it from registering.
     - The node can no longer write claims, so it cannot claim its graphs
       again, and it serves none.
     - It keeps read access, open watches and its registration role.
     - Its graphs can be adopted
       ([ADR 0031](0031-owner-loss-and-catalog-cleanup.md)) or promoted
       ([ADR 0042](0042-promotion-and-fencing.md)) once the operator has
       confirmed that it stopped.
   - **Exclude the node fully.**
     1. Delete its etcd user, then revoke its lease.
     2. Restart, one at a time, the etcd members it is connected to. This
        ends its open watches; watches survive everything else (point 5).
     3. Stop issuing and renewing its certificates, and remove it from the
        network policy of the internal listener and of etcd.

     Other nodes refuse its internal certificate as soon as no live
     registration names its host (ADR 0034).

   **Keep-alives.** In all three outcomes, only a root `lease revoke` ends
   the lease, because etcd does not authorize keep-alives. The pending
   design of [ADR 0043](0043-leader-liveness-key-for-fencing.md) (a
   leader-written liveness key, not approved) would make failover
   independent of the lease.

   **Removal from replica sets.** For a node that is a replica, each outcome
   also needs its removal from every replica set (ADR 0038 decision 8).

   **No figure is given for how long a stopped node keeps serving.** It
   depends on its renewal period and on whether its renewals fail or answer
   "no TTL". The implementation adds an end-to-end test against etcd that
   measures the time from revocation to the last answer. Until then, the
   only bound is ADR 0026 decision 4: nothing is served past the node's
   local lease deadline.

7. **What a compromised node N can still do as node M,** with ADRs 0034 and
   0035 on:
   - **Blocked:**
     - acting as M on the internal listener, as client or as server;
     - writing `nodes/M`, or revoking M's lease.
   - **Still possible:**
     - keeping M's lease alive. That delays expiry, which costs
       availability but never creates a second owner. The pending design of
       [ADR 0043](0043-leader-liveness-key-for-fencing.md) would make
       failover independent of it;
     - until ADR 0037: writing claims, entries, moves and tokens of any
       graph, and naming itself as a move's destination or a replica.
   - **Closed only by the PKI** (point 3): certificates issued for M's host,
     and IP reuse.
   - **Secrets N can read,** and what each grants:

     | Secret | Where | Readable by | What it grants |
     | --- | --- | --- | --- |
     | Transfer token of a move in progress | the control plane (`tokens/<graph>`; under the destination's prefix with ADR 0037), from the start of the move until it is cleared | every node (`knotrel-read`) | together with the move's epoch and destination, pulling the graph's data from the source's internal listener. With `mutual` (ADR 0034) it is not enough on its own: the source also requires the destination's certificate. With `off` it is the only credential, so N can read the graph's data while the move lasts. It grants no write and no ownership |
     | Other nodes' etcd tokens and passwords | in each node's memory and password file, never in etcd | only that node | nothing to N |
     | etcd's JWT signing key | etcd members only | etcd | nothing to N |
     | Registrations, catalog entries, claims, replica sets, operator records | the control plane | every node | no secret: URLs, owners, epochs and positions. They grant nothing by being read |

     Replication (ADRs 0038 to 0042) uses no bearer token: the leader
     checks the replica's certificate and its membership on every fetch.
   - **Residual:** watches opened before revocation (read only).

8. **Order of change, and of rollback.**
   - **Turning the features on:**
     1. 1.8.0 with the defaults on every node; 1.7 and 1.8 nodes may share
        the cluster.
     2. etcd authentication, through the transition of ADR 0035.
     3. Internal mutual TLS.
   - **Rolling back** goes in reverse, and must never leave a node with
     mutual TLS on while etcd authentication is off:
     1. mutual TLS off on every node;
     2. then etcd authentication off, through the transition of ADR 0035;
     3. then 1.7.0 binaries, if wanted.
   - **What happens when a step is skipped:**
     - a step done out of order, or a node not yet switched, fails its
       start or its catalog requests with an error that names the step;
     - its graphs stay with it, so they are unavailable, never served twice.

## Alternatives considered

- **The node ID in the certificate** (a SPIFFE URI or a DNS name built from
  the ID). It needs an X.509 parser and a mapping for IDs that contain `_`.
  Not chosen (Q2).
- **Knotrel as a CA.** It would put a signing key inside the cluster.
  Rejected.
- **CRL or OCSP.** Revocation through etcd and the lease already ends a
  node. Not chosen (Q4).
- **Promise a revocation time.** It is not proven end to end. Dropped until
  measured.

## Consequences

- One name, the node ID, serves etcd, the internal listener and hints.
- Revocation is an operator procedure with etcd's root credentials, in three
  outcomes. The guide gets the commands, and the threat model gets A12 and
  the threats of point 7. Both change with the implementation.
- The implementation must test:
  - the time from revocation to the last answer;
  - the reload of each kind of file;
  - the acceptance rule of point 3.
