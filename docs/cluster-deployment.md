# Deployment guide: cluster mode (experimental, new in 1.5)

Cluster mode spreads created graphs over several `knotrel-server` nodes. Each
created graph lives whole on one node at a time, its owner, and a planned move
can hand it to another node. The nodes agree on who owns what through an etcd
cluster. Cluster mode is off by default: without `KNOTREL_CLUSTER=true`
nothing on this page applies, the server opens no connection to etcd, and every
answer, field and header stays as in 1.4.

Everything on this page is **Experimental**: settings, answers and the
deployment conditions may change in a later release. The HTTP behavior is
defined in [Cluster mode](http-api.md#cluster-mode-experimental-new-in-15) of
the HTTP API, the security analysis is in the
[threat model](threat-model.md#11-cluster-mode-experimental-new-in-15), and
the design is in [ADR 0024](architecture/0024-whole-graph-distribution.md) to
[ADR 0032](architecture/0032-cluster-code-in-the-published-binary.md). This
guide adds no guarantee of its own.

## What cluster mode does and does not do

- **Whole graphs, one owner.** A graph is never split across nodes, and only
  its owner serves its data, feeder, snapshot and backup routes. Any node
  serves the resource routes (`GET /v1/graphs`, and `GET`, `PATCH` and
  `DELETE /v1/graphs/{graph_id}`) from the cluster catalog.
- **No forwarding.** A node never forwards a request. A node that does not
  own the graph answers 421 `graph_not_owned` with the owner's client URL, and
  the client sends the request there ([what clients see](#what-clients-see)).
- **No automatic failover.** While the owner is down, the graph is unavailable
  on every node until the owner returns or the operator acts
  ([owner loss](#when-a-node-is-lost)). By default a graph exists on its owner
  only. New in 1.9, a durable graph can have [replicas](#replicated-graphs) on
  other nodes, and the operator can make one of them the owner. Plan backups as
  for a single node in both cases.
- **The default graph stays local.** Each node keeps its own default graph,
  outside the cluster, served by the single-graph routes as in 1.4.
- **What can move:** `durable` graphs and `source_managed` graphs with
  persistence `snapshot`. `standalone` graphs and `source_managed` graphs
  without persistence stay on the node that created them.

## Conditions of a supported deployment

With `KNOTREL_CLUSTER_INTERNAL_TLS=off` (the default), the node-to-node
channel has no TLS and no authentication of its own. A cluster deployment is
supported only when its infrastructure guarantees all of the following
([ADR 0029](architecture/0029-migration-transport-trust-boundary.md)). A
deployment that does not meet them is unsupported, like direct exposure of the
client listener to untrusted clients.

1. **Reachability.** Only cluster nodes can reach the internal listener
   (`KNOTREL_CLUSTER_INTERNAL_LISTEN`): a network policy, a private network
   with no other tenants, or an interface only the nodes share.
2. **Peer authentication.** Each end of a connection to the internal listener
   is an authorized cluster node, for example through the mutual TLS
   identities of a service mesh.
3. **Confidentiality and integrity in transit.** Graph data between nodes is
   encrypted and protected against modification, by mesh mutual TLS or an
   encrypted overlay such as WireGuard or IPsec.
4. **A protected control plane.** etcd is a dedicated cluster, reachable
   only over TLS with a client certificate, and its client CA signs only
   Knotrel node certificates. Any node holding such a certificate can write
   any Knotrel key, except what [etcd authentication](#etcd-authentication)
   isolates when it is on ([etcd](#etcd)).
5. **Bounded clock rate.** Node clocks may show different times, but their
   rates stay within 10 % of etcd's. Any machine that keeps its clock with NTP
   or a similar service meets this; a paused or migrated virtual machine is
   covered by the lease checks below.

With `KNOTREL_CLUSTER_INTERNAL_TLS=mutual` (new in 1.8), Knotrel meets
conditions 2 and 3 itself: every connection to the internal listener is TLS
1.3, both ends present a certificate, and each end checks that the other's
certificate names the node it claims to be
([internal mutual TLS](#internal-mutual-tls),
[ADR 0034](architecture/0034-internal-listener-mutual-tls.md)). Conditions
1, 4 and 5 stay, and one is added: the internal CA signs only Knotrel node
certificates, or carries name constraints that limit it to the nodes' hosts.

The client listener keeps the [1.4 trust model](http-api.md#trust-model):
every client that can reach it directly is trusted, and untrusted clients are
supported only through a gateway that meets the
[conditions for untrusted clients](deployment.md#supported-deployment-for-untrusted-clients).

## Layout

```text
 clients ──TLS──> gateway ──> n1 client listener (KNOTREL_ADDR)   ┐
                      └─────> n2 client listener                  │ one per node
                                                                  ┘
 n1 internal listener <── private network or mesh ──> n2 internal listener
         (KNOTREL_CLUSTER_INTERNAL_LISTEN, nodes only:
          plain HTTP with TLS off, mutual TLS with TLS mutual)

 n1, n2 ──TLS + client certificate──> etcd (3 or 5 members, dedicated)
```

Each node has three connections, each with its own trust condition:

| Connection | Who connects | Protection |
| --- | --- | --- |
| Client listener (`KNOTREL_ADDR`) | Clients, the gateway, the console | As for a single node: loopback, a trusted network, or a gateway |
| Internal listener (`KNOTREL_CLUSTER_INTERNAL_LISTEN`) | Other cluster nodes only, for the data of planned moves and cluster-wide backup listings | Condition 1, and conditions 2 and 3 unless internal mutual TLS is on; Knotrel also checks a per-move transfer token |
| etcd | Each node, as a client | Condition 4: TLS and a client certificate per node |

**Client URLs and the gateway.** `KNOTREL_CLUSTER_ADVERTISE_URL` is the URL
returned to clients in owner hints and in `GET /v1/info`. Set it to the address
where clients reach **this node**, as they see it. Behind a gateway that is a
per-node gateway address, such as `https://n1.graphs.example.com`, routed by
the gateway to that node's client listener; never the node's private address,
and never one shared name that load-balances over all nodes (a hint to it
could land on another node again). Each per-node address needs the same
authentication and route rules as the others.

**The internal listener** must use another socket than `KNOTREL_ADDR`, and
serves no client route. Other nodes reach it at
`KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL`; by default that is `http://` (or
`https://` with internal mutual TLS) and the listen address, or, when the listener binds every interface, the host of
the client URL with the internal port. Set it explicitly when the nodes reach
each other on another network than the clients do, which is the usual case.
The internal address is never shown to clients.

## Settings

Every node needs a data directory and the storage format upgrade, because
cluster mode records ownership epochs in catalog format version 2
([storage format versions](compatibility.md#71-storage-format-versions)).
Take a backup before the first start in cluster mode: after it, a 1.4 server
can no longer open the data directory.

| Variable | Set it to | Same on every node |
| --- | --- | --- |
| `KNOTREL_CLUSTER` | `true` | yes |
| `KNOTREL_DATA_DIR` | This node's own data directory (never shared between nodes) | no |
| `KNOTREL_STORAGE_FORMAT_UPGRADE` | `true` | yes |
| `KNOTREL_CLUSTER_NODE_ID` | A name unique in the cluster and stable across restarts: 1 to 64 ASCII letters, digits, `.`, `_` and `-` | no |
| `KNOTREL_CLUSTER_ADVERTISE_URL` | This node's client URL, as clients reach it (see [Layout](#layout)) | no |
| `KNOTREL_CLUSTER_INTERNAL_LISTEN` | The internal listener's socket address, on the nodes' private network | no |
| `KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL` | `http://` (or `https://` with internal mutual TLS) and the address other nodes use for this node's internal listener | no |
| `KNOTREL_CLUSTER_INTERNAL_TLS` | `off` or `mutual` ([internal mutual TLS](#internal-mutual-tls)) | yes, except while you turn it on or off (default `off`) |
| `KNOTREL_CLUSTER_INTERNAL_CA_FILE` | With `mutual`: the PEM file of the CA certificates that sign node certificates | yes |
| `KNOTREL_CLUSTER_INTERNAL_CERT_FILE` | With `mutual`: this node's internal certificate chain (PEM) | no |
| `KNOTREL_CLUSTER_INTERNAL_KEY_FILE` | With `mutual`: this node's internal private key (PEM: PKCS #8, PKCS #1 or SEC 1) | no |
| `KNOTREL_CLUSTER_ETCD_ENDPOINTS` | The etcd members' client URLs, `https://host:port`, comma-separated (1 to 16) | yes |
| `KNOTREL_CLUSTER_ETCD_CA_FILE` | The PEM file of the certificate authorities that sign etcd's server certificates | yes |
| `KNOTREL_CLUSTER_ETCD_CERT_FILE` | This node's client certificate chain (PEM) | no |
| `KNOTREL_CLUSTER_ETCD_KEY_FILE` | This node's private key (PEM: PKCS #8, PKCS #1 or SEC 1) | no |
| `KNOTREL_CLUSTER_ETCD_AUTH` | `none`, `password` or `transition` ([etcd authentication](#etcd-authentication)) | yes, except during a change of mode (default `none`) |
| `KNOTREL_CLUSTER_ETCD_PASSWORD_FILE` | This node's etcd password file, with `password` or `transition` | no |
| `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` | Layout 2 only: the `--max-txn-ops` every etcd member runs with, at least 8 ([node limit](#node-limit)) | yes (default `128`) |
| `KNOTREL_CLUSTER_SIGNING_KEY_FILE` | Layout 2 only: this node's Ed25519 signing key, PKCS #8 in PEM or DER ([starting a node on layout 2](#starting-a-node-on-layout-2)) | no (required on layout 2) |
| `KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS` | How long writes to a moving graph may stay suspended before the move may be aborted: 1 to 60000 | recommended (default `5000`) |
| `KNOTREL_CLUSTER_TENANT_MAX_GRAPHS` | The most created graphs a tenant may have in the whole cluster | yes (default: no limit) |
| `KNOTREL_CLUSTER_ANTI_AFFINITY` | `none`, or `tenant` to spread each tenant's new persisted graphs over the nodes | yes (default `none`) |
| `KNOTREL_CLUSTER_ZONE`, `KNOTREL_CLUSTER_MAX_REPLICAS`, `KNOTREL_CLUSTER_REPLICA_*` | Where the replicas of a graph go, and how far they may fall behind (new in 1.9; eight variables in the [startup settings](http-api.md#startup-configuration-and-engine-selection)) | yes |

The exact syntax and validation of each variable are in the
[startup settings](http-api.md#startup-configuration-and-engine-selection).
Every node must also be able to bind a non-loopback client address when
clients or the gateway run elsewhere (`KNOTREL_ALLOW_NON_LOOPBACK=true`, as
for a single node).

A node that receives a creation applies its own `KNOTREL_CLUSTER_TENANT_MAX_GRAPHS`
and `KNOTREL_CLUSTER_ANTI_AFFINITY`, so different values on different nodes
give different answers depending on which node a client reaches. Per-node
limits (`KNOTREL_MAX_GRAPHS`, `KNOTREL_TENANT_MAX_GRAPHS`,
`KNOTREL_MEMORY_BUDGET`) keep counting each node's own graphs.

Example for the first of three nodes:

```sh
KNOTREL_ADDR=0.0.0.0:8080
KNOTREL_ALLOW_NON_LOOPBACK=true
KNOTREL_DATA_DIR=/var/lib/knotrel
KNOTREL_STORAGE_FORMAT_UPGRADE=true
KNOTREL_CLUSTER=true
KNOTREL_CLUSTER_NODE_ID=n1
KNOTREL_CLUSTER_ADVERTISE_URL=https://n1.graphs.example.com
KNOTREL_CLUSTER_INTERNAL_LISTEN=10.0.0.11:7000
KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL=http://10.0.0.11:7000
KNOTREL_CLUSTER_ETCD_ENDPOINTS=https://etcd-0.internal:2379,https://etcd-1.internal:2379,https://etcd-2.internal:2379
KNOTREL_CLUSTER_ETCD_CA_FILE=/etc/knotrel/etcd-ca.pem
KNOTREL_CLUSTER_ETCD_CERT_FILE=/etc/knotrel/n1.pem
KNOTREL_CLUSTER_ETCD_KEY_FILE=/etc/knotrel/n1-key.pem
```

## etcd

Knotrel needs etcd 3.5 or later. It stores the cluster catalog under the key
prefix `/knotrel/`: graph entries, node registrations, ownership claims, moves
in progress with their transfer tokens, tenant counts and creation keys, and
capacity reservations. etcd is the authority for who owns each graph, so
treat it as critical state.

- **Run a dedicated etcd cluster** of three or five members, on separate
  machines or failure domains, with its data on low-latency disks. Do not
  share it with Kubernetes or another application.
- **List every member** in `KNOTREL_CLUSTER_ETCD_ENDPOINTS`. A node talks to
  one member at a time, the first one at startup, and moves to the next when
  a member cannot serve it: one that is down, cut off by the network, that
  accepts connections and never answers (behind a proxy, for example), or
  that the node still reaches but that has lost the other members (it
  answers that it has no leader, or nothing at all). Opening a connection to
  one member takes at most the 5 second request timeout divided by the
  number of endpoints, but at least half a second; a lease renewal takes at
  most a third of the timeout; and a watch that stays silent for 15 seconds
  is opened again on another member (15 more seconds for each member that
  lost its peers and accepts the watch without sending anything). So while the other members answer, a
  node keeps its lease and goes on serving. A read already sent to that
  member (a node reads the catalog to answer graph requests) is sent again
  to another member after a third of the timeout, or at once when the
  member answers that it has no leader or that its leader changed, at most
  three times and within the 5 second timeout in all. A write already sent
  to it ends like a timeout: the outcome is unknown, and the node does not
  send it again. Before 1.8.0, a node could stay on such a member until its
  lease ran out, and a read waited for the whole timeout on it.
- **TLS with client certificates.** Start every member with
  `--client-cert-auth` and `--trusted-ca-file`, and with HTTPS client URLs
  only. Give each Knotrel node its own client certificate (extended key usage
  `clientAuth`), so a single node's certificate can be revoked.
- **A client CA for Knotrel nodes only.** The CA in etcd's
  `--trusted-ca-file` must sign only Knotrel node certificates; etcd's peer
  connections use their own CA (`--peer-trusted-ca-file`). Any node holding
  an accepted certificate can read and write every Knotrel key, the claims
  and transfer tokens of other nodes' graphs included: etcd does not isolate
  one node's keys from another's unless you turn on
  [etcd authentication](#etcd-authentication) (new in 1.8), which keeps node
  registrations and operator records apart. Before 1.8, do not turn on etcd's
  user authentication: etcd then refuses every request from Knotrel nodes.
- **Network.** Only the Knotrel nodes and etcd's own members need to reach
  etcd's client port.
- **Maintenance.** Turn on etcd's automatic compaction (for example
  `--auto-compaction-retention=1h`) and defragment members from time to time,
  as etcd's own operations guide recommends. Monitor etcd's health, its
  database size against its quota (`--quota-backend-bytes`), and its fsync
  latency.
- **Backups.** Take regular etcd snapshots for disaster recovery, but see the
  warning below before restoring one.

**Never point a node at another or an emptied catalog.** A node trusts the
catalog it reads, with two safeguards:

- **It never joins another etcd cluster.** The first time a node reaches etcd,
  it records etcd's cluster ID in its data directory. If its
  `KNOTREL_CLUSTER_ETCD_ENDPOINTS` later reach another etcd cluster, such as a
  wrong endpoint or a rebuilt or wiped etcd, the node refuses to start, with
  an error that names both cluster IDs. If etcd cannot be reached at startup,
  the node starts and runs the same check before it joins, and never joins
  another cluster. Nothing is claimed, changed or deleted on either side.
- **It never deletes data because a catalog entry is missing.** When a node
  restarts, it quarantines the local copy of each graph it had claimed whose
  catalog entry is gone: the copy is kept on disk and never served or loaded
  again. Removing a quarantined copy is an operator action: on that node,
  `GET /v1/cluster/copies` lists the copies it keeps without serving them and
  `DELETE /v1/cluster/copies/{graph_id}` removes one. New in 1.9,
  `POST /v1/cluster/copies/{graph_id}/release` makes a new graph from one
  ([cluster administration](http-api.md#cluster-administration-cluster-mode-experimental)).
  A node deletes a local copy only when the catalog records the deletion
  for it: a deletion marked while it still held the graph, which it
  completes when it returns.
  A graph deleted through another node once no node held it loses its entry
  at once, so its old owner quarantines its copy.

Restoring etcd from a snapshot still needs care. A restored etcd may keep its
cluster ID, so the first safeguard does not apply. It also rolls back
ownership: graphs moved after the snapshot are named under their old owner,
and copies whose recorded epoch no longer matches are quarantined. Graphs
created after the snapshot have no entry, so their copies are quarantined
too. Do not start nodes on a restored etcd.

**If etcd is lost, or only an old snapshot of it is left**, stop every node and
[rebuild the catalog](cluster-operations.md#etcd-is-lost-rebuilding-the-catalog)
on a new etcd cluster from the nodes' data directories (new in 1.9,
experimental, control-plane layout 2). The same procedure replaces etcd with a
new cluster on purpose.

**What happens when etcd is unavailable.** Each node holds a 10 second lease in
etcd, renewed every 3 seconds. A node that cannot renew stops serving its
created graphs about 9 seconds after its last successful renewal (the lease
minus a 1 second drift margin), and answers 503 `graph_owner_unavailable` for
them; the resource routes answer the same while the catalog cannot be read.
Every node's default graph keeps serving. When etcd returns, each node claims
its graphs again and serves them.

**Monitoring.** With `KNOTREL_METRICS_ENABLED=true`, each node also exposes
its requests to etcd, its claims and its lease, its audit events and its
etcd authentication
([observability contract, section 27](observability-contract.md#27-cluster-metrics-experimental-new-in-18)).
Suggested alerts for them are in [alerting](alerting.md#cluster-mode).

## Internal mutual TLS

New in 1.8, off by default. With `KNOTREL_CLUSTER_INTERNAL_TLS=mutual` the
nodes protect their internal listener with TLS themselves, and check who is
at the other end of every connection
([ADR 0033](architecture/0033-node-identity-and-certificate-binding.md),
[ADR 0034](architecture/0034-internal-listener-mutual-tls.md)). It needs
[etcd authentication](#etcd-authentication) with
`KNOTREL_CLUSTER_ETCD_AUTH=password`: without it, any node could rewrite
another node's registration and take its identity. With `off`, everything
stays as in 1.7, and the [conditions](#conditions-of-a-supported-deployment)
ask your infrastructure for peer authentication and encryption.

### How a node is recognized

A node is known by the **host of its internal advertise URL**
(`KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL`), as it registered it in etcd. A
peer is node N only when its certificate:

- is signed by a CA in `KNOTREL_CLUSTER_INTERNAL_CA_FILE` and is valid now;
- is valid for the host of N's live registration;
- has no wildcard name;
- is not valid for the host of any other live registration.

If two live registrations name the same host, the older one keeps it, and
the newer node is refused until one of them goes. A node whose registration
is gone (its lease expired or was revoked) is refused at once, on its next
request, even on a connection that is already open.

The checks run on both sides:

- the node that **connects** (the destination of a move, or a node listing
  the cluster's backups) checks that the listener's certificate names the node
  it means to reach;
- the **listener** refuses a connection without a valid client certificate
  during the handshake, and on every request checks that the certificate
  names the node the request comes from. For a move, that is the
  destination the migration record names; the transfer token is still
  checked as a second factor. Any other certificate answers 403
  `transfer_refused`.

There is never a plain-HTTP fallback: a node with `mutual` never connects to
an `http://` internal URL and accepts only TLS connections.

### Node certificates

Knotrel issues no certificates. Each node needs one from your PKI, as PEM
files:

- **Names.** Subject alternative names (`DNS:` or `IP:`) only for this
  node's own internal host, the host of its
  `KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL`. Several names for the same node
  are fine. A certificate with a name of another node, or with a wildcard
  such as `*.knotrel.internal`, is refused, at startup for the node's own and
  on every connection for a peer's. A common name alone is not used.
- **Key usages.** Extended key usages `serverAuth` and `clientAuth`: the
  same certificate serves the listener and the client.
- **Keys.** ECDSA P-256 or P-384, Ed25519, or RSA of at least 2048 bits.
- **CA.** Use a CA for the internal listener only, which issues each host to
  one node only. It may be a bundle of several CA certificates (used during
  a CA rotation).
- **Lifetime.** Short, such as a few days, renewed automatically.

The internal advertise URL must then use a name or address that is in the
certificate, so set `KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL` explicitly, for
example `https://n1.knotrel.internal:7000`. The connection uses TLS 1.3
only, with the ALPN protocol `http/1.1`; no setting changes versions or
cipher suites.

Example additions for node `n1`:

```sh
KNOTREL_CLUSTER_ETCD_AUTH=password
KNOTREL_CLUSTER_ETCD_PASSWORD_FILE=/etc/knotrel/etcd-password
KNOTREL_CLUSTER_INTERNAL_TLS=mutual
KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL=https://n1.knotrel.internal:7000
KNOTREL_CLUSTER_INTERNAL_CA_FILE=/etc/knotrel/internal-ca.pem
KNOTREL_CLUSTER_INTERNAL_CERT_FILE=/etc/knotrel/n1-internal.pem
KNOTREL_CLUSTER_INTERNAL_KEY_FILE=/etc/knotrel/n1-internal-key.pem
```

Startup fails, with a message that names the setting, when the files are
missing or do not load, when the certificate does not match the key, when it
is not valid for the host of the advertise URL, when it has a wildcard or
lacks a key usage, when the advertise URL is `http://`, or when etcd
authentication is not `password`. With `off`, the three file settings are
refused and an `https://` advertise URL fails startup.

### Renewing certificates

Every node re-reads its three files every 30 seconds. To renew a
certificate, replace the files in place; there is nothing to restart.

- New connections use the new certificate within 30 seconds. An open
  connection carries one request, at most 30 seconds, so the old certificate
  is gone soon after.
- A move in flight goes on: its next request presents the new certificate,
  for the same host.
- Write the key and the certificate together (for example, write both to
  temporary files, then rename them over the old ones). A certificate that
  does not match the key does not load.
- Files that do not load leave the node with its previous certificate. The
  node logs a warning and counts the failure in
  `knotrel_cluster_internal_tls_reloads_total{result="failure"}`; fix the
  files before the old certificate expires.

**Rotating the CA:** put the old and the new CA certificate in the CA file
of every node, wait 30 seconds, renew the node certificates from the new
CA, then remove the old CA certificate from the CA files.

### Turning it on in a running cluster

The order matters: first 1.8 on every node, then etcd authentication
([turning authentication on](#turning-authentication-on-in-a-running-cluster)),
then internal mutual TLS. Nodes with `off` and with `mutual` can share the
cluster: clients, ownership and routing do not depend on the setting. Only a
move between a node with `off` and a node with `mutual` is refused, before
anything is written, with a message that names the setting; a node being
drained moves its graphs only to nodes with its own setting.

1. Issue a certificate for every node, and put the CA file on every node.
2. Restart the nodes one at a time with the settings above, including the
   `https://` internal advertise URL. Wait for each to be ready
   (`GET /ready`) before the next.
3. Check that `knotrel_cluster_internal_tls_refusals_total` does not grow,
   and do a planned move between two switched nodes.
4. Plan your moves for after the last node is switched; until then a move
   between a switched and an unswitched node waits.

**Turning it off** goes the same way with `off` and an `http://` advertise
URL, and always before etcd authentication is turned off: a node with
`mutual` never runs with etcd authentication off.

### Revocation

There is no certificate revocation list. A node stops being accepted when its
etcd registration goes: other nodes refuse its certificate as soon as no live
registration names its host. The three ways to revoke a node are in
[Revoking a node](#revoking-a-node); with internal mutual TLS, also stop
issuing and renewing its certificates. A node that only lost its lease
registers again with its etcd user, and is then accepted again.

### What to watch

- `knotrel_cluster_internal_tls_refusals_total{side, reason}` counts refused
  peers, by the side that refused (`listener` or `client`) and the reason:
  `no_certificate`, `invalid_certificate`, `not_registered`, `wrong_host`,
  `wildcard`, `other_node`, `contested_host`, `handshake` or
  `mixed_settings`.
- `knotrel_cluster_internal_tls_reloads_total{result}` counts reloads that
  applied new files (`success`) or kept the old ones (`failure`).
- The audit event `internal_peer_refused` records each request the listener
  refuses because of the certificate, with the node it claimed to be.

## etcd authentication

**Experimental, new in 1.8.** Without etcd authentication, every node that
holds an accepted client certificate can write every Knotrel key. With it,
each node signs in to etcd as a user of its own, and etcd roles keep two
kinds of keys apart:

- **Node registrations.** A node can write only its own registration, and
  cannot revoke another node's lease. A compromised node therefore cannot
  register in another node's place or end another node's membership.
- **Operator records** under `/knotrel/admin/`. Only etcd's root user can
  write them; no node can.

On control-plane layout 1, the layout every cluster has used since 1.5,
it does not isolate everything:

- Every node can still write the ownership claims, catalog entries, moves
  and transfer tokens of any graph. [Control-plane layout 2](#control-plane-layout-2)
  (experimental, new in 1.8) closes this: each node writes only its own
  keys.
- etcd does not check credentials on lease keep-alives, so any client with
  an accepted certificate can keep any lease alive. Only root ending the
  lease (`etcdctl lease revoke`) stops it. This holds on both layouts.

### Settings

`KNOTREL_CLUSTER_ETCD_AUTH` chooses the mode, and
`KNOTREL_CLUSTER_ETCD_PASSWORD_FILE` names the file that holds the node's
password ([startup settings](http-api.md#startup-configuration-and-engine-selection)).
The node's etcd user name is its `KNOTREL_CLUSTER_NODE_ID`.

| Mode | When to use it | What the node does |
| --- | --- | --- |
| `none` (default) | Authentication off, as before 1.8 | Sends no credentials. Refuses to start while etcd has authentication on, on either layout: etcd answers it "user name is empty", so it could read nothing. If etcd was unreachable at startup and has authentication on once it answers, the node keeps running without joining and logs why once a minute |
| `transition` | While turning authentication on | Works without credentials while etcd has authentication off, and logs a warning every 5 seconds. Once it has signed in, it records this in its data directory and behaves as `password` from then on, also after a restart. `none` deletes the record |
| `password` | Normal operation with authentication on | Signs in with its password and sends its token with every request. Refuses to start while etcd has authentication off |

Keep the password file readable by the Knotrel process only. The node reads
it again each time it signs in, so a new password applies without a
restart.

### Before you turn it on

- **Client certificates without a common name.** With authentication on,
  etcd refuses every request from Knotrel whose client certificate has a
  common name: Knotrel reaches etcd through etcd's HTTP gateway, and etcd
  does not accept a common name there. Issue each node a certificate whose
  subject has no `CN`, for example `/O=knotrel-node`, with extended key usage
  `clientAuth`. A node that is refused for this reason logs the cause and
  this fix.
- **Token type.** etcd issues either simple tokens or JWTs; Knotrel works
  with both. Prefer JWT (`--auth-token jwt,...` on every member): a JWT stays
  valid when an etcd member restarts, while a member that restarts refuses
  every simple token, and every node then signs in again.
- **etcd root.** Every step below that changes users, roles or the
  authentication state runs as etcd's root user (`etcdctl --user root`).

### Users and roles

This section is for layout 1. On layout 2 the operator commands create the
users and roles instead
([etcd users and roles on layout 2](#etcd-users-and-roles-on-layout-2)).

On layout 1, each node's user gets three roles:

- `knotrel-read`: read access to everything under `/knotrel/`;
- `knotrel-write`: write access to everything under `/knotrel/` except
  `/knotrel/admin/` and `/knotrel/nodes/`;
- `knotrel-node-<id>`: write access to the single key `/knotrel/nodes/<id>`,
  the node's own registration.

Create the shared roles once:

```sh
etcdctl role add knotrel-read
etcdctl role grant-permission knotrel-read --prefix read /knotrel/
etcdctl role add knotrel-write
etcdctl role grant-permission knotrel-write write /knotrel/ /knotrel/admin/
etcdctl role grant-permission knotrel-write write /knotrel/admin0 /knotrel/nodes/
etcdctl role grant-permission knotrel-write write /knotrel/nodes0 /knotrel0
```

The three ranges of `knotrel-write` cover every key under `/knotrel/`
except the two prefixes, so key kinds added in later releases need no new
grant.

Then, for each node (here `n1`, whose password is in `n1-password`):

```sh
etcdctl user add n1 --interactive=false --new-user-password="$(cat n1-password)"
etcdctl role add knotrel-node-n1
etcdctl role grant-permission knotrel-node-n1 write /knotrel/nodes/n1
etcdctl user grant-role n1 knotrel-read
etcdctl user grant-role n1 knotrel-write
etcdctl user grant-role n1 knotrel-node-n1
```

Leases need no grant.

### Turning authentication on in a running cluster

1. Run 1.8 or later on every node, with the default `none`.
2. While authentication is still off, create etcd's root user
   (`etcdctl user add root`, `etcdctl user grant-role root root`), the shared
   roles, and each node's user and roles (above). Give every node a client
   certificate without a common name, and its password file.
3. Restart the nodes one at a time with `KNOTREL_CLUSTER_ETCD_AUTH=transition`
   and `KNOTREL_CLUSTER_ETCD_PASSWORD_FILE`, as in a
   [rolling restart](#rolling-restarts-and-upgrades).
4. Turn authentication on: `etcdctl auth enable`. Each node signs in at its
   next request. Check that every node still serves its graphs.
5. Restart the nodes one at a time with `KNOTREL_CLUSTER_ETCD_AUTH=password`.

### Turning it off on purpose

A node that finds authentication turned off stops serving (next section),
unless root announced the change first with a rollback record. Only root can
write that record, because no node's role reaches `/knotrel/admin/`.

1. While authentication is still on, write the record as root:
   `etcdctl put /knotrel/admin/etcd-auth rollback`.
2. Wait at least 5 seconds, and check that every node logged the audit event
   `etcd_auth_rollback_record` (see [audit events](#control-plane-audit-events)).
3. `etcdctl auth disable`. The nodes continue without credentials, and each
   logs `etcd_auth_disabled` with the outcome `applied`.
4. Restart the nodes one at a time with `KNOTREL_CLUSTER_ETCD_AUTH=none`,
   then delete the record: `etcdctl del /knotrel/admin/etcd-auth`.

Deleting the record before step 3 cancels the rollback. A record written
while authentication is off is never trusted, because then anyone could
have written it.

### When authentication is turned off unexpectedly

A node in `password` mode, or in `transition` mode once it has signed in,
checks every 5 seconds whether etcd still requires authentication. When it
finds authentication off without a rollback record, which can be an
operator mistake or someone holding etcd's root credentials:

- it stops serving every created graph at once, as when it loses its lease,
  without waiting for its lease to run out;
- it stops writing to etcd, its lease renewals included, so its lease and
  its claims expire;
- `/ready` answers 503 `unavailable`;
- it logs an error and the audit event `etcd_auth_disabled` with the outcome
  `refused`;
- it keeps checking every 5 seconds.

While etcd is reachable, this happens at most 10 seconds after etcd turns
authentication off (5 seconds between checks plus the 5 second request
timeout); a node whose clock runs fast or slow may take slightly longer.
While etcd is unreachable no check completes, but no lease renewal does
either, so the node stops serving when its lease runs out.

To recover, turn authentication on again (`etcdctl auth enable`). Each node
notices within 5 seconds, joins the cluster again with a new lease, and
claims its graphs again; `/ready` answers 200 again.

### Changing a node's password

1. Write the new password to the node's password file.
2. Change it in etcd: `etcdctl user passwd n1`.

The node keeps the last password etcd accepted, so it is never locked out
between the two steps. Do not restart the node between them: after a
restart it knows only the file's password. A node whose password etcd
refuses logs an error and the audit event `etcd_auth_refused`, and keeps
trying every 5 seconds.

### Revoking a node

This section is for layout 1. On layout 2, run
`knotrel-server cluster exclude <node> --yes` instead
([excluding a node](#excluding-a-node)).

Each procedure needs etcd's root user. A node's lease ID is in its
registration: `etcdctl get /knotrel/nodes/n1 --write-out=json` shows it as a
decimal `lease`, and `etcdctl lease revoke` takes it in hexadecimal
(`printf '%x\n' <lease>`).

- **Stop its service for now:** `etcdctl lease revoke <lease>`. etcd deletes
  the node's registration and claims at once; the node stops serving its
  graphs at its next lease renewal. This is temporary: the node still has
  its user, so it joins again and claims its graphs again.
- **Take its graphs away:** `etcdctl user revoke-role n1 knotrel-write`, then
  revoke its lease. The node can no longer write claims, so it serves no
  graph. It keeps read access and can still register. Its graphs can be
  [adopted](#when-a-node-is-lost) once you have confirmed that it stopped.
- **Exclude it completely:** `etcdctl user delete n1`, then revoke its lease.
  Then restart the etcd members it was connected to, one at a time: a watch
  the node opened before keeps receiving changes until the member serving it
  restarts. Stop issuing and renewing its certificates, and remove it from
  the network rules of etcd and of the internal listener. With
  [internal mutual TLS](#internal-mutual-tls), other nodes refuse its
  internal certificate from the moment its registration is gone.

In every case, only revoking the lease ends it: etcd does not check
credentials on lease keep-alives.

### Control-plane audit events

In cluster mode every node writes a structured log event for each change to
the cluster it makes or is refused, on the log target
**`knotrel::audit::cluster`** at level INFO (for example
`RUST_LOG=info,knotrel::audit::cluster=info`). This is separate from
`KNOTREL_AUDIT`, which records client requests by gateway identity, and does
not depend on `KNOTREL_AUTH`. The node writes these events with or without
etcd authentication.

| Field | Meaning |
| --- | --- |
| `event` | What happened, for example `claim` or `move_commit` (list below) |
| `node` | The node that wrote the event; with etcd authentication, also its etcd user |
| `graph` | The graph concerned, when there is one |
| `epoch` | The graph's ownership epoch, when there is one |
| `revision` | The etcd revision of the change, when known; compare it with etcd's history until etcd compacts it |
| `outcome` | `applied`; `refused` (nothing changed); or `lost` (the answer was lost and the change may or may not have been applied, or the node lost its lease) |
| `reason` | A short explanation |

Events: `register`, `lease_lost`, `lease_revoked`, `claim`, `release`,
`create_place`, `create`, `delete_start`, `delete`, `move_request`,
`move_start`, `move_takeover`, `move_commit`, `move_abort`, `drain`,
`drain_end`, `adoption`, `copy_release` (new in 1.9), `etcd_auth_enabled`, `etcd_auth_disabled`,
`etcd_auth_rollback_record`, `etcd_auth_refused` and, new in 1.8,
`internal_peer_refused` (the internal listener refused a request whose
client certificate does not identify the node it comes from;
[internal mutual TLS](#internal-mutual-tls)) and `excluded` (outcome `lost`:
the operator excluded the node from
[control-plane layout 2](#control-plane-layout-2)). For replicated graphs, new
in 1.9: `replica_join` and `replica_leave` (a replica joined or left the
graph's in-sync set), and `replication_lag` and `replication_lag_end` (writes
of a graph are refused because its replicas are too far behind, and are
admitted again), and `replication_enable`, `replication_change` and
`replication_disable` (the graph's `replication` setting was applied),
`promotion_request` and `promotion` (an operator asked to make a replica the
owner, and what came of it, with the consent to lose data) and
`lost_acknowledged_write` (this node had writes that the graph's new owner does
not have, and that may have been acknowledged; the reason says how many).

What these events can and cannot show:

- They record what an honest node does. A compromised node can leave out,
  change or invent its own events.
- etcd logs refused requests by user, but not successful ones. A change that
  a compromised node made successfully shows in other nodes' events only
  when one of them acts on it.
- Like every log line, they are not tamper-evident. Retention and integrity
  belong to your log pipeline.

With `KNOTREL_METRICS_ENABLED=true`, each node also counts its events by
`event` and `outcome` in `knotrel_cluster_audit_events_total`, whether or
not the log target is enabled
([observability contract, section 27](observability-contract.md#27-cluster-metrics-experimental-new-in-18)).

## Control-plane layout 2

Experimental, new in 1.8 ([#409](https://github.com/knotrel/knotrel/issues/409),
[ADR 0037](architecture/0037-per-node-write-isolation.md)). In layout 2 each
node is an etcd user that can write only its own keys (`n/<node>/`), and the
operator alone writes the shared records (`admin/`). A node with stolen etcd
credentials can then no longer rewrite another node's claims or the catalog
entries of graphs it does not hold; handovers between nodes carry signed
receipts ([ADR 0045](architecture/0045-signed-handover-receipts.md)). The
same server binary runs both layouts: at startup each node reads the layout
record `admin/layout` (absent means layout 1) and runs the layout it names.
Moving a cluster from layout 1 to layout 2 is an offline upgrade with every
node stopped, done with the operator commands (`knotrel-server cluster
upgrade-layout`); a new cluster starts on layout 2 with `knotrel-server
cluster init`. The operator commands also provision and exclude nodes,
generate signing keys and assign adoptions. They run with the operator's
own etcd credentials, never a node's; the
[cluster operations guide](cluster-operations.md) describes each command
with examples, and the procedures to recover from an interrupted upgrade, a
failed provisioning or a lost node. Layout 2 and the operator commands are
experimental in 1.8.0: the commands, their options and their output may
change in a later release.

Every node of a layout-2 cluster runs 1.8 or later. To go back to an
earlier version, first return the cluster to layout 1
([rolling back to layout 1](cluster-operations.md#rolling-back-to-layout-1)),
which is possible until the upgrade is finalized; after that, only the
backup taken before the upgrade brings layout 1 back.

### etcd users and roles on layout 2

The operator commands create the users and roles of layout 2; do not create
them by hand. Under the default key prefix `/knotrel/`:

| Who | Role | Access |
| --- | --- | --- |
| Every node | `knotrel-read` | read everything under `/knotrel/` |
| Node `<id>` | `knotrel-node-<id>` | read and write the keys under `/knotrel/n/<id>/`, and nothing else |
| The operator | etcd's `root` | everything, including the shared records under `/knotrel/admin/` |

`cluster init` creates `knotrel-read`; `cluster provision <id>` creates the
user `<id>` and the role `knotrel-node-<id>` and grants both roles. The
upgrade from layout 1 revokes the layout-1 roles of
[users and roles](#users-and-roles) when it starts, points each
`knotrel-node-<id>` at the node's new prefix when it switches, and deletes
`knotrel-write` when it is finalized. To check a node's access as etcd's
root user:

```sh
etcdctl user get n1
etcdctl role get knotrel-node-n1
```

`etcdctl user get n1` lists the roles `knotrel-node-n1` and `knotrel-read`.
`etcdctl role get knotrel-node-n1` shows the same single range under both
`KV Read` and `KV Write`: `[/knotrel/n/n1/, /knotrel/n/n10) (prefix
/knotrel/n/n1/)`. An excluded node keeps its user and `knotrel-read`, but
not `knotrel-node-<id>`.

### Starting a node on layout 2

A node refuses to start on layout 2 unless:

- `KNOTREL_CLUSTER_ETCD_AUTH=password`
  ([etcd authentication](#etcd-authentication));
- `KNOTREL_CLUSTER_SIGNING_KEY_FILE` holds the node's Ed25519 signing key
  (PKCS #8, PEM or DER), and the operator registered its public key as
  `active` for this node;
- every etcd member accepts transactions of
  `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` operations (default 128, etcd's
  default `--max-txn-ops`). The node checks each member at startup with a
  transaction of exactly that size that writes nothing;
- the operator provisioned the node (its etcd user, its role and its entry
  in the node list), and the node list has no more nodes than that limit
  allows.

Each refusal names what to fix. When one setting of the node is the cause,
the message starts with that setting's name, such as
`KNOTREL_CLUSTER_SIGNING_KEY_FILE: ...`. Otherwise it starts with no
setting name: the fix is an operator step or a change in etcd.

| Refused because | The message names |
| --- | --- |
| `KNOTREL_CLUSTER_ETCD_AUTH` is not `password` | `KNOTREL_CLUSTER_ETCD_AUTH=password` and the node's current mode |
| Mode `none` while etcd has authentication on (on layout 1 as well) | etcd's answer "user name is empty", `KNOTREL_CLUSTER_ETCD_AUTH=none`, and `KNOTREL_CLUSTER_ETCD_AUTH=password` with `KNOTREL_CLUSTER_ETCD_PASSWORD_FILE`, or `transition` on layout 1 while authentication is being turned on |
| No signing key | `KNOTREL_CLUSTER_SIGNING_KEY_FILE` |
| The key is not registered | the key id, `KNOTREL_CLUSTER_SIGNING_KEY_FILE`, the state `not registered`, and `cluster provision <node> --public-key` to register it |
| The key is `retired` or `revoked` | the key id, `KNOTREL_CLUSTER_SIGNING_KEY_FILE`, the state, and what to do: a key never becomes active again, so generate a new key (`cluster generate-key`), register it (`cluster provision <node> --public-key`) and start the node on the new file |
| A member's `--max-txn-ops` is too low | the member's endpoint and `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` |
| The node is not provisioned | the node and `admin/members`, with the operator step (`provision`) |
| More nodes than the limit | the node count, the limit and `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` |

When etcd cannot be reached at startup, the node runs these checks before it
first joins instead.

A node reads its signing key only at startup. To change it, register the
new key, restart the node on it, then retire the old one
([rotating a node's signing key](cluster-operations.md#rotating-a-nodes-signing-key));
for a key that may be exposed, see
[when a signing key is exposed](cluster-operations.md#when-a-signing-key-is-exposed).

### Node limit

A layout-2 transaction grows with the number of nodes (the largest has
`3n + 3` operations, plus one comparison on the node list), so etcd's
`--max-txn-ops` caps the cluster: 41 nodes at the default of 128. Each
node exports the limit and the margin left under it
(`knotrel_cluster_layout2_node_limit`, `knotrel_cluster_layout2_node_margin`)
and logs a warning when the node count reaches 80 % of the limit.

| etcd `--max-txn-ops` | Most nodes on layout 2 |
| --- | --- |
| 128 (etcd's default) | 41 |
| 256 | 84 |
| 512 | 169 |

From 16 up, the limit is `(max-txn-ops − 4) / 3`, rounded down. To grow
past it, raise `--max-txn-ops` on every etcd member first, then
`KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` on every node and in the operator's
environment, then provision more nodes.

### Excluding a node

To exclude a node whose credentials may be compromised, run
`knotrel-server cluster exclude <node> --yes`
([cluster operations](cluster-operations.md#commands)). It
revokes the node's etcd write role, then its lease, then waits 10.1 seconds (the
lease TTL of 10 seconds plus 1 % for clock drift) before reassigning its
graphs. The node stops serving every graph as soon as it notices: a write
refused for its role, its write-role check (every few seconds, apart from
the lease renewals, so a check that etcd holds never delays a renewal), or
its lease gone. It then reports `excluded` on
`GET /ready/cluster`, answers 503 on `/ready`, sets `knotrel_cluster_excluded`
to 1, writes the audit event `excluded`, and never joins again until it is
restarted after being admitted again. A node cut off from etcd that never
notices stops anyway when its lease deadline passes, which is shorter than
the operator's wait.

etcd has no quota per user, so a compromised node can still fill etcd's
storage by writing under its own prefix, and etcd then refuses writes from
every node. Monitor etcd's database size against its quota, as the
[etcd section](#etcd) asks; a node whose keys under `/knotrel/n/<id>/`
keep growing is a reason to exclude it.

### What changes for clients

- A graph is created on the node that receives the request: a node cannot
  write a catalog entry naming another owner. Balance with moves.
- `PATCH` and `DELETE /v1/graphs/{graph_id}` on a node that does not own the
  graph answer 421 `graph_not_owned` with the owner hint, as data routes do;
  repeat them on the owner.
- Only the drained node itself records or ends its drain, only a graph's
  owner requests its move, and only a move's destination withdraws it.
  Elsewhere these routes answer 421 `wrong_node`, whose message names the
  node to send the request to.
- A planned move or a drain works as on layout 1, but the migration record
  is written by the source: the destination still coordinates the move,
  and has the source open, commit, abort and clear the record over the
  internal listener
  ([internal routes](http-api.md#internal-listener-cluster-mode-experimental)).
  The source opens a record only for a pending move request it recorded
  as the graph's owner that names that destination, and a request
  withdrawn before then never starts. If the source cannot be reached, a
  move that has not committed stays open until the source is back: the
  source aborts it when it restarts, or, during the cutover, once its
  cutover bound passes.
- Adopting a lost owner's graph needs the operator's assignment first
  ([ADR 0047](architecture/0047-operator-records-by-epoch.md)). Assign it
  to the node started on the lost owner's data with
  `knotrel-server cluster assign-adoption <graph_id> <node> --yes`
  ([cluster operations](cluster-operations.md#a-lost-node-exclusion-then-adoption)), which first
  excludes the lost owner and waits out its lease plus the drift margin,
  then send `POST /v1/cluster/graphs/{graph_id}/adopt` to that node. Without the
  assignment the route answers 409 `adoption_not_assigned` and changes
  nothing.

## Sizing

- **Nodes.** Size each node as a single 1.4 server for the graphs it may own
  ([memory sizing](deployment.md#assumptions),
  [memory budgets](http-api.md#memory-budgets-and-residency-experimental-new-in-14)),
  with `KNOTREL_MAX_GRAPHS` and `KNOTREL_MEMORY_BUDGET` set. New persisted
  graphs go to the receiving node when it has room, otherwise to the node
  that advertises the most room; a node's room for a tenant also stops at
  its `KNOTREL_TENANT_MAX_GRAPHS` (default 16), which counts each node's
  graphs of that tenant, so set it high enough for the graphs a drain moves
  in. With no room anywhere, the receiving node's own limits answer as in
  1.4.
- **Room for moves.** A move needs room on the destination for the whole
  graph, its data directory included, while the source still serves it.
  Keep enough free capacity on the other nodes to move one node's graphs
  away before you take that node out.
  With a memory budget, the source loads a `bounded` graph to move it and
  keeps it in memory until the move ends.
- **Replicas.** Each replica takes about as much memory and disk on its node as
  the graph takes on its owner ([replicated graphs](#replicated-graphs)).
- **Failure domains.** A lost node makes the graphs it owns unavailable, and
  only those with a replica can go on elsewhere. `KNOTREL_CLUSTER_ANTI_AFFINITY=tenant` spreads each tenant's
  graphs so that one node holds as few of them as possible.
- **etcd.** Load is small: each node renews its lease every 3 seconds and
  writes to etcd when graphs are created, deleted, claimed or moved, and on
  record updates. A graph's catalog entry is bounded by the 64 KiB limit on
  its record (name, description, metadata): the default 2 GiB etcd quota
  holds about 30,000 graphs whose records are at that maximum, far more with
  small records, plus the older revisions that compaction removes.
- **Node count on layout 2.** On [layout 2](#control-plane-layout-2) some
  etcd transactions grow with the number of nodes, so etcd's `--max-txn-ops`
  limits the cluster: 41 nodes at the default of 128. Raising it on every etcd
  member raises the limit, at a cost not yet measured
  ([node limit](#node-limit)). Layout 1 has no such limit.
- **Cutover bound.** During a move, writes to the graph get 503
  `graph_moving` for at most `KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS` (default
  5 s) while the source finishes the writes it already admitted. Keep it
  above your longest write batch and below what clients tolerate; only an
  unreachable etcd extends the suspension.

## Rolling restarts and upgrades

Restart one node at a time:

1. Stop the node with the usual graceful shutdown. Its created graphs answer
   503 `graph_owner_unavailable` on every node from then on; other nodes'
   graphs are not affected. Once the node has finished its requests, it
   leaves the cluster and gives up its lease and its claims.
2. Start it again with the same `KNOTREL_CLUSTER_NODE_ID` and data directory.
   It joins the cluster with a new lease, completes or aborts any move it
   took part in, and claims its graphs again under new epochs.
   - After a graceful stop, the node joins and claims its graphs right away.
     The time this takes grows with the number of graphs on the node: a few
     seconds for about 1,000 graphs.
   - After a crash, a forced stop, or a graceful stop that did not finish
     within `KNOTREL_SHUTDOWN_TIMEOUT_MS`, the node could not give up its
     lease. The restarted node joins only once that lease has expired, up to
     10 seconds after the stop, and then claims its graphs.
3. Wait until the node serves its graphs again before restarting the next
   one: `GET /ready/cluster` on the node answers 200
   ([cluster readiness](http-api.md#cluster-readiness-cluster-mode-experimental)).
   While it answers 503, its `reasons` say what the node is waiting for:
   `no_lease` until it has joined (after a crash, until the old lease has
   expired), `claiming` while it completes its moves and claims its graphs,
   `etcd_unreachable` while it cannot reach etcd, `cutover_stuck` while a
   move from it is stuck in its write cutover, `excluded` once the
   operator excluded it from [layout 2](#control-plane-layout-2), and
   `internal_listener` while it cannot open its internal listener.

   ```sh
   until curl -fsS http://n1.example:8080/ready/cluster; do sleep 1; done
   ```

   `/ready` still describes the node and its default graph as in 1.4 and
   does not wait for the cluster (it answers 503 only while etcd
   authentication is
   [unexpectedly off](#when-authentication-is-turned-off-unexpectedly)). If the node stays at 503 for long, look at
   its `reasons` and its log before you go on.

A restart of a node that owns `standalone` graphs removes them, as in 1.4: their
content does not survive a restart, and their catalog entries go with them.
A `source_managed` graph without persistence comes back uninitialized, and
its feeder rebuilds it.

To keep graphs available during maintenance of a node, move them to other
nodes first. Graphs that cannot move are unavailable while their node is down.

**Upgrades.** Read the release notes of the target version for cluster
changes before a rolling upgrade. During a rolling upgrade nodes of two
versions share the catalog, so upgrade one node at a time and complete the
upgrade promptly. Wait for each upgraded node as in step 3: it answers
`GET /ready/cluster` once it runs 1.8 or later. To upgrade from a version
before 1.8, wait for each node still on the old version, as those versions
require, until an owner-only read of one of its graphs (for example
`GET /v1/graphs/{graph_id}/stats` on the node) answers 200 rather than 503.

**Orchestrators.** In cluster mode, point the readiness probe at
`/ready/cluster`, and keep the liveness probe on `/health`. A node then
receives traffic only while it serves its graphs, and a rolling update waits
for each node as step 3 does. A loss of etcd makes every node not ready at
once, which only stops routing to them: their graphs answer 503 then anyway.
Use `/ready` instead where a probe must not depend on etcd.

## What clients see

Every answer below is Experimental and only given for created graphs in
cluster mode, after authentication, the role check and the lookup in the
tenant's scope. A graph outside the caller's tenant answers the same 404
`graph_not_found` on every node, so a hint reveals where a graph lives only
to a principal allowed to see that it exists. The full table, with headers and
bodies, is in [Cluster mode](http-api.md#cluster-mode-experimental-new-in-15).

| Answer | Meaning | Applied? | What a client does |
| --- | --- | --- | --- |
| 421 `graph_not_owned` with an `owner` object | Another node owns the graph | No, for this attempt | Send the same request to `owner.url`, within the [hint rules](#following-owner-hints) |
| 503 `graph_moving` with `Retry-After` | The graph is in the write cutover of a move, or its new owner has not taken over yet | No, for this attempt | Retry after `Retry-After`; the next answer may be a 421 naming the new owner |
| 503 `graph_owner_unavailable` | This node cannot answer for the graph: the owner is lost, or this node lost its lease or etcd | No, not by this node | Retry later, on this node or another |
| 503 `commit_unconfirmed` | The owner lost its lease after applying the change and before answering | **Unknown** | As after a timeout: for a durable graph, retry with the same `Idempotency-Key`, on the current owner |

"No, for this attempt" means that this request changed nothing. An earlier
attempt of the same operation, sent elsewhere or answered by a timeout, may
still have applied. Only a durable graph with an `Idempotency-Key` makes a
retry of a write safe: the idempotency window moves with the graph, so the
retry returns the original outcome on the new owner, and the write applies
at most once. Without a key, treat a write whose outcome is unknown as in 1.4.

### Following owner hints

A 421 body adds the owner to the usual error body:

```json
{"result":"error","code":"graph_not_owned","message":"...",
 "owner":{"node":"n2","url":"https://n2.graphs.example.com","epoch":"7"}}
```

A client or gateway that follows hints:

- sends the **same request**, method, path, query, body, `Idempotency-Key`
  and its own credentials, to `owner.url` with the original path and query;
- follows **at most three** hints for one request;
- **stops**, and retries later, when a hint names the node that gave it
  (`owner.url` is the origin the request was sent to), or names the same node
  as the previous hint with an `epoch` not higher than that hint's (compare
  epochs as integers: they are decimal strings and may exceed 2^53);
- follows only URLs it expects: a hint is the owner node's configured client
  URL, never a value taken from a request, but a client sends its
  credentials there. Accept only the cluster's known node origins (for
  example an allowlist, or the same scheme and parent domain as the first
  node), and never follow an `https://` origin to `http://`;
- may remember the owner for later requests to the same graph, and drops that
  memory on the next 421 or 404.

```text
target = first node; previous = none
for attempt in 0..=3:
    answer = send(request, target)
    if answer is not 421 graph_not_owned: return answer
    hint = answer.owner
    if attempt == 3: stop                          # three hints followed
    if origin(hint.url) == origin(target): stop    # the node names itself
    if previous and hint.node == previous.node
       and int(hint.epoch) <= int(previous.epoch): stop
    if not allowed(hint.url): stop
    previous = hint; target = hint.url
stop means: return the last answer; retry later, on any node
```

The Rust client, `knotrel-client`, follows these rules, with the trusted
origins you configure: see
[Using Knotrel from Rust](rust-client.md#cluster-mode).

A feeder whose graph moved gets 421 from the old owner, then 409
`stale_instance_id` from the new one: it opens a new session there, resumes
after `applied_source_position` and sends a barrier, as after a restart.

## Observing the cluster

Any node answers the read-only administration routes, for every node and
every tenant
([cluster administration](http-api.md#cluster-administration-cluster-mode-experimental)):

- `GET /v1/cluster/nodes` lists the nodes whose lease is alive, with the
  capacity each advertises for placement. A stopped or cut-off node drops out
  of the list until it joins again. The copies a node keeps without serving
  them are counted apart, as `kept_copies`, not as graphs; each still takes
  one of its `KNOTREL_MAX_GRAPHS` places until you remove it.
- `GET /v1/cluster/graphs` lists every tenant's graphs, in pages, with their
  owner, epoch and state.
- `GET /v1/cluster/graphs/{graph_id}` shows one graph with its ownership claim
  and its planned move, if any. `owner_registered: false` or `claim: null`
  tells you that the owner is lost or restarting.

With authentication these routes need the `cluster-admin` role, which sees
across tenants: give it only to the cluster's operators. The `changes` audit
level records them. Without authentication they are open, like every other
route, to whoever reaches the client listener. When the cluster catalog
cannot be read they answer 503 `cluster_unavailable`. During rolling
restarts, `GET /ready/cluster` on each node tells you whether it serves its
graphs; these routes show which graphs have no claim.

New in 1.9, each node's metrics also tell you how much room it has left for
graphs, which copies it keeps, where new graphs were placed and why not, and how
the moves to it ended
([observability contract](observability-contract.md#27-cluster-metrics-experimental-new-in-18)).
[Suggested alerts](alerting.md#cluster-mode) use them.

## Backups in a cluster

A backup is taken by the graph's owner into the owner's `KNOTREL_BACKUP_DIR`,
and a move does not take it along. So that a graph's backups can be restored,
or used for a replace, wherever the graph is, either share the directory or
copy the sets. The routes are in
[http-api.md](http-api.md#backups-in-a-cluster).

### Sharing the backup directory

Optional, experimental, new in 1.9
([ADR 0054](architecture/0054-shared-backup-directory.md)). Mount the same
directory on every node, name it in each node's `KNOTREL_BACKUP_DIR`, and give
the nodes the same user ID, so that each can read the others' files.

**What it is not.** Sharing makes backups reachable from every node. It does
not make them highly available, and it is not a second copy: there is one copy
of each backup, as safe as the storage that holds it. While that storage is
away no node can take or restore a backup, and if it is lost all the backups
are. Keep copies of finished sets elsewhere, out of the cluster's reach.

**What the file system needs.** Atomic directory creation and rename seen by
every node, durable syncs, and files that are read whole by other nodes once
closed. Use NFS 4.1 or later with a `hard` mount. NFS 4.2 on Linux is what is
tested, on one machine; run a backup, a move and a restore on your own storage
before you rely on it. Object stores mounted as directories do not qualify.

```text
# /etc/fstab on every node
nas.internal:/knotrel-backups  /srv/knotrel/backups  nfs4  vers=4.2,hard,_netdev  0 0
```

Make the empty mount point unwritable for the server (`chmod 000` before you
mount). Otherwise, if the mount is missing, backups go to the node's own disk
without a warning.

**Who can read and change the backups.** Every node can read, change and
delete every backup in the shared directory, of every tenant and of every
other node. So can anyone else with access to the storage or its network.
Knotrel checks tenants and roles on its own routes; the storage does not.
Therefore:

- let only the cluster's nodes reach the export, over a network you trust or
  with the storage's own encryption and authentication (for NFS, Kerberos with
  `sec=krb5p`, or a private network);
- encrypt the storage at rest if the graphs need it: Knotrel does not encrypt
  backups;
- keep copies that the nodes cannot change. The digests in a set detect
  damage, not a deliberate change by someone who can write there.

**When the storage fails.** Backups, restores, replaces and listings answer
503, and graphs go on being served, moved and deleted:

- one file operation is waited for at most `KNOTREL_BACKUP_STALL_TIMEOUT_MS`
  (30 seconds by default). Until then a running backup keeps its graph from
  being unloaded or deleted, and a replace keeps it from moving;
- a node starts without the directory, and logs an error;
- when the storage is back, backups work again without a restart;
- alert on `knotrel_backup_operations_total{outcome="failure"}` and on an old
  `knotrel_backup_last_success_timestamp_seconds`.

A backup that answered 503 may still have been published. Read it with
`GET /v1/backups/{backup_id}` before you take another. A directory without a
`MANIFEST` that no backup is writing is what a failed one left: it is never
listed or restored, and you can delete it.

A new backup can be read by name from every node at once. NFS clients cache
directory contents, so it may take up to a minute to appear in another node's
listing with the default mount options.

A backup name is used once in the shared directory, whichever node takes it:
the second answers 409 `backup_exists`. The default name contains the graph's
identifier and the time.

### Restoring a backup on another node

Without a shared directory, copy the set to the node that will restore it.
Copy it under a temporary name in that node's backup directory, then rename
it: a set is offered only under its own name and once it is complete.

```sh
# From the node that holds the backup:
rsync -a /srv/knotrel/backups/<backup_id>/ \
  n2:/srv/knotrel/backups/<backup_id>.partial/
ssh n2 mv /srv/knotrel/backups/<backup_id>.partial /srv/knotrel/backups/<backup_id>
```

The server's user must be able to read the files. Then send
`POST /v1/backups/<backup_id>/restore` to that node for a new graph, or, on
the graph's owner, `POST /v1/graphs/<graph_id>/replace`. Every file is verified
before anything is written, so a copy that went wrong is refused.

Copies are yours to keep or delete: Knotrel never deletes a backup.

## Replicated graphs

New in 1.9, experimental, and off for every graph until you turn it on. A
replicated graph has a copy on one or two other nodes, which follow its owner.
When the owner is lost, you can make a replica the owner instead of waiting for
the lost node or restoring a backup.

### What replicas give and what they cost

- **They keep a graph through the loss of a node.** With `ack` `in_sync`, the
  default, a write is answered once every replica in sync has it on disk, and
  making one of those replicas the owner loses no acknowledged write. With `ack`
  `leader`, writes do not wait for the replicas, and losing the owner can lose
  the newest acknowledged ones.
- **You decide when a replica takes over.** Nothing does it automatically: the
  graph is unavailable from the loss of its owner until you act, and at least
  until the lost node's lease expires, about ten seconds.
- **They take memory and disk.** Each replica keeps the whole graph in memory
  and its log and checkpoints on disk, on its own node. With one replica a graph
  costs about twice as much in the cluster, with two about three times.
- **They do not make a graph faster or larger.** One node still takes all the
  writes and answers all the reads of a graph, and the graph still has to fit in
  that node's memory. At `in_sync` every write also waits for the network and
  for the disks of the replicas.
- **They are not backups.** A mistaken `cut` or a deleted graph is gone on every
  copy within moments. Keep [backing up](#backups-in-a-cluster).

### Before you turn it on

- Run the cluster on [control-plane layout 2](#control-plane-layout-2), with
  [etcd authentication](#etcd-authentication) and
  [internal mutual TLS](#internal-mutual-tls), and every node on 1.9.
- Have a node more than each graph has copies. With three nodes and one replica
  for each graph, you can stop any node and still have two copies of each graph
  soon after.
- Set `KNOTREL_CLUSTER_ZONE` on each node if your nodes are in different
  zones: the copies of a graph then go to different ones where possible, and
  always with `KNOTREL_CLUSTER_REPLICA_ZONES=required`.
- Leave room on every node for the replicas it may take, and limit their number
  with `KNOTREL_CLUSTER_MAX_REPLICAS`.

Then set `replication` on the graph, on its owner:

```bash
curl -X PATCH http://n1.example:8080/v1/graphs/<graph_id> \
  -H 'content-type: application/json' -d '{"replication":{"replicas":1}}'
```

An empty graph can also be created with its replicas: put the same `replication`
in the body of `POST /v1/graphs`, with `"mode":"durable"`. The graph is then
created with them or not at all. A graph that you import in bulk is loaded first
and replicated afterwards. The members of `replication`, and what the graph
answers while its replicas are away, are in
[Replicating a graph](http-api.md#replicating-a-graph-cluster-mode-experimental-new-in-19).

| `replicas` | `ack` | A replica is lost | The owner is lost |
| --- | --- | --- | --- |
| 1 | `in_sync` | writes stop until a replica is in sync again, or until you turn replication off | no acknowledged write is lost; writes wait for a second copy |
| 2 | `in_sync` | writes go on with the other one | no acknowledged write is lost; writes go on |
| 1 or 2 | `leader` | writes stop only once no replica keeps up | the newest acknowledged writes may be lost |

### Maintenance of a node

[Drain](http-api.md#cluster-administration-cluster-mode-experimental) the node
before you stop it for long. The graphs it owns move to nodes that have their
replicas, and the replicas it holds for others are replaced on other nodes. For
a short restart this is not needed: a replica that comes back fetches only what
it lacks.

### The owner of a replicated graph is lost

1. If the node comes back soon with its data directory, let it: it takes its
   graphs again and nothing is lost.
2. Otherwise read the graph on any node with
   `GET /v1/cluster/graphs/{graph_id}` and choose a replica that is in sync.
3. Assign the promotion, then ask that node for it:

   ```bash
   knotrel-server cluster assign-promotion <graph_id> <node> --yes
   ```

   ```bash
   curl -X POST http://n2.example:8080/v1/cluster/graphs/<graph_id>/promote \
     -H 'content-type: application/json' -d '{"node":"n2","expected_epoch":"<epoch>"}'
   ```

4. When the lost node returns, it becomes a replica by itself. If it does not,
   turn replication off and on again to choose other nodes.

With no replica in sync, a promotion can lose acknowledged writes and needs your
explicit consent. Prefer the lost node's disk if you still have it
([when a node is lost](#when-a-node-is-lost)). What a promotion refuses, and what
happens to writes that only the old owner had, is in
[Making a replica the owner](http-api.md#making-a-replica-the-owner).

**One case waits for the lost node.** If the owner is lost during the few moments
in which a planned move has stopped the graph's writes, no replica can be made
the owner: the graph waits for that node, or for the
[adoption of its disk](#when-a-node-is-lost).

### What to watch

`knotrel_cluster_replicated_graphs`, `knotrel_cluster_graph_replicas`,
`knotrel_cluster_replica_lag_records`, `knotrel_cluster_replica_lag_seconds`,
`knotrel_cluster_blocked_commits` and
`knotrel_cluster_lost_acknowledged_writes_total`
([observability contract](observability-contract.md#27-cluster-metrics-experimental-new-in-18)),
with their [suggested alerts](alerting.md#cluster-mode).
`GET /v1/cluster/graphs/{graph_id}` shows how far each replica of one graph is.

## When a node is lost

Nothing moves a graph on its own. While its owner is down, a graph answers
503 `graph_owner_unavailable` on every node. To recover:

- **Make a replica the owner**, if the graph has one
  ([replicated graphs](#replicated-graphs)).
- **Bring the node back** with its data directory: it claims its graphs again.
- **Move its data to another node** only once the old process is confirmed
  stopped or its volume detached: Knotrel cannot fence another host, so that
  check is the operator's. The adopting node keeps the graph's identity only
  with the lost owner's final data
  ([ADR 0031](architecture/0031-owner-loss-and-catalog-cleanup.md)).
- **Restore a backup** under a new identity, as in 1.4: writes after the
  backup are not in it. A move does not take a graph's backups along, unless
  the nodes [share a backup directory](#sharing-the-backup-directory). To find
  them, send
  `GET /v1/backups?graph_id=<id>` to each node, then send the restore to the
  node that holds the backup
  ([backups in a cluster](http-api.md#backups-in-a-cluster)). Listing every
  node's backups from one node (`scope=cluster`) needs
  [internal mutual TLS](#internal-mutual-tls) between nodes: with `off` it
  answers 409 `cluster_discovery_disabled`. The backups in a lost node's own
  directory are listed only once the node is back, or after you
  [copy them to another node](#restoring-a-backup-on-another-node). Those in a
  shared directory are still there.
- **Delete** the graph from any node, with `graph-admin` on its tenant. If
  the lost node comes back, it quarantines its copy of the deleted graph.

On [control-plane layout 2](#control-plane-layout-2), moving a lost node's
data to another node needs the operator first: `knotrel-server cluster
assign-adoption <graph_id> <node> --yes` excludes the lost node, waits until
it can no longer write, and names the adopting node; only then does the
adoption route accept the graph
([a lost node](cluster-operations.md#a-lost-node-exclusion-then-adoption)).

A node lost **during a move** of one of its graphs leaves the graph's
migration open. On layout 2:

- **Copying:** the steps above. The destination finds the graph adopted
  and drops its copy, its token file and its reserved place.
- **Cutover:** writes were suspended at the lost node, and only it can end
  the move. The adoption is refused (409 `adoption_refused`, "a move of
  the graph is in cutover") until
  `assign-adoption` has completed the node's exclusion. After that, the
  adoption goes ahead and the move is abandoned
  ([ADR 0051](architecture/0051-adoption-over-an-excluded-holders-cutover.md)). The
  destination drops its copy, as above. A node that is only unreachable
  still blocks the adoption: if it comes back, it settles the move itself.

  Do not shorten or skip the exclusion's wait (TTL × (1 + ρ), 10.1 s with
  the defaults), for example by writing the adoption record by hand: it is
  what guarantees that the lost node has stopped serving the graph, reads
  included, before another node serves it. `assign-adoption` enforces it:
  it writes the adoption record only once the role and lease revocations
  have applied and the wait has passed (`excluded` in
  `crates/knotrel-cluster/src/etcd/layout2/cli.rs`). If the command is
  interrupted, run it again; it repeats the exclusion and the wait.
- **Committed:** the destination takes the graph over as usual; nothing to
  adopt.

On layout 1 an open cutover still blocks the adoption until the lost node
returns.

A copy that a node finds the catalog has given to another node, recorded
under an older epoch, or no longer listed at all is **quarantined**: kept on
disk for the operator, never served and never adopted. Remove it once you
have confirmed that the data is no longer needed or that the current owner
has it: send `GET /v1/cluster/copies` to that node to list the copies it
keeps, then `DELETE /v1/cluster/copies/{graph_id}` to remove one. The
deletion cannot be undone. If you need the copy's data, first make a new graph
from it with `POST /v1/cluster/copies/{graph_id}/release` (new in 1.9)
([cluster administration](http-api.md#cluster-administration-cluster-mode-experimental)).
