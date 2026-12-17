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
- **No replication and no automatic failover.** A graph exists on its owner
  only. While the owner is down, the graph is unavailable on every node until
  the owner returns or the operator acts
  ([owner loss](#when-a-node-is-lost)). Plan backups as for a single node.
- **The default graph stays local.** Each node keeps its own default graph,
  outside the cluster, served by the single-graph routes as in 1.4.
- **What can move:** `durable` graphs and `source_managed` graphs with
  persistence `snapshot`. `standalone` graphs and `source_managed` graphs
  without persistence stay on the node that created them.

## Conditions of a supported deployment

Knotrel has no TLS of its own, and the node-to-node channel has no
authentication of its own. A cluster deployment is supported only when its
infrastructure guarantees all of the following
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
   any Knotrel key ([etcd](#etcd)).
5. **Bounded clock rate.** Node clocks may show different times, but their
   rates stay within 10 % of etcd's. Any machine that keeps its clock with NTP
   or a similar service meets this; a paused or migrated virtual machine is
   covered by the lease checks below.

Native mutual TLS between nodes, which would replace conditions 2 and 3, is
planned ([#223](https://github.com/knotrel/knotrel/issues/223)). Until then the
internal advertise URL must be plain `http://`: startup fails with an
`https://` value.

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
         (KNOTREL_CLUSTER_INTERNAL_LISTEN, plain HTTP, nodes only)

 n1, n2 ──TLS + client certificate──> etcd (3 or 5 members, dedicated)
```

Each node has three connections, each with its own trust condition:

| Connection | Who connects | Protection |
| --- | --- | --- |
| Client listener (`KNOTREL_ADDR`) | Clients, the gateway, the console | As for a single node: loopback, a trusted network, or a gateway |
| Internal listener (`KNOTREL_CLUSTER_INTERNAL_LISTEN`) | Other cluster nodes only, for the data of planned moves | Conditions 1 to 3; Knotrel also checks a per-move transfer token |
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
`KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL`; by default that is `http://` and
the listen address, or, when the listener binds every interface, the host of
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
| `KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL` | `http://` and the address other nodes use for this node's internal listener | no |
| `KNOTREL_CLUSTER_ETCD_ENDPOINTS` | The etcd members' client URLs, `https://host:port`, comma-separated (1 to 16) | yes |
| `KNOTREL_CLUSTER_ETCD_CA_FILE` | The PEM file of the certificate authorities that sign etcd's server certificates | yes |
| `KNOTREL_CLUSTER_ETCD_CERT_FILE` | This node's client certificate chain (PEM) | no |
| `KNOTREL_CLUSTER_ETCD_KEY_FILE` | This node's private key (PEM: PKCS #8, PKCS #1 or SEC 1) | no |
| `KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS` | How long writes to a moving graph may stay suspended before the move may be aborted: 1 to 60000 | recommended (default `5000`) |
| `KNOTREL_CLUSTER_TENANT_MAX_GRAPHS` | The most created graphs a tenant may have in the whole cluster | yes (default: no limit) |
| `KNOTREL_CLUSTER_ANTI_AFFINITY` | `none`, or `tenant` to spread each tenant's new persisted graphs over the nodes | yes (default `none`) |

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
- **TLS with client certificates.** Start every member with
  `--client-cert-auth` and `--trusted-ca-file`, and with HTTPS client URLs
  only. Give each Knotrel node its own client certificate (extended key usage
  `clientAuth`), so a single node's certificate can be revoked.
- **A client CA for Knotrel nodes only.** The CA in etcd's
  `--trusted-ca-file` must sign only Knotrel node certificates; etcd's peer
  connections use their own CA (`--peer-trusted-ca-file`). Any node holding
  an accepted certificate can read and write every Knotrel key, the claims
  and transfer tokens of other nodes' graphs included: etcd does not isolate
  one node's keys from another's. Do not turn on etcd's user authentication
  (`etcdctl auth enable`): Knotrel 1.5 does not support it, and etcd then
  refuses every request from Knotrel nodes. Per-node key isolation is planned
  in [#333](https://github.com/knotrel/knotrel/issues/333), together with native mutual TLS
  ([#223](https://github.com/knotrel/knotrel/issues/223)).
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
  `DELETE /v1/cluster/copies/{graph_id}` removes one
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
too. If etcd must be restored, stop every Knotrel node first, take a backup of
each node's data directory (and its graphs' backups), and plan the recovery
before starting any node again.

Replacing etcd with a new cluster on purpose cannot be done in place yet: a
node whose data directory recorded the old cluster never joins the new one.
The only way today is to start the node with a new data directory and restore
its graphs from backups.

**What happens when etcd is unavailable.** Each node holds a 10 second lease in
etcd, renewed every 3 seconds. A node that cannot renew stops serving its
created graphs about 9 seconds after its last successful renewal (the lease
minus a 1 second drift margin), and answers 503 `graph_owner_unavailable` for
them; the resource routes answer the same while the catalog cannot be read.
Every node's default graph keeps serving. When etcd returns, each node claims
its graphs again and serves them.

**Monitoring.** With `KNOTREL_METRICS_ENABLED=true`, each node also exposes
its requests to etcd, its claims and its lease
([observability contract, section 27](observability-contract.md#27-cluster-metrics-experimental-new-in-18)).
Suggested alerts for them are in [alerting](alerting.md#cluster-mode).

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
- **Failure domains.** Without replication, a lost node makes its graphs
  unavailable. `KNOTREL_CLUSTER_ANTI_AFFINITY=tenant` spreads each tenant's
  graphs so that one node holds as few of them as possible.
- **etcd.** Load is small: each node renews its lease every 3 seconds and
  writes to etcd when graphs are created, deleted, claimed or moved, and on
  record updates. A graph's catalog entry is bounded by the 64 KiB limit on
  its record (name, description, metadata): the default 2 GiB etcd quota
  holds about 30,000 graphs whose records are at that maximum, far more with
  small records, plus the older revisions that compaction removes.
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
   `etcd_unreachable` while it cannot reach etcd, and `cutover_stuck` while a
   move from it is stuck in its write cutover.

   ```sh
   until curl -fsS http://n1.example:8080/ready/cluster; do sleep 1; done
   ```

   `/ready` still describes the node and its default graph as in 1.4 and
   does not wait for the cluster. If the node stays at 503 for long, look at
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

## When a node is lost

Nothing moves a graph on its own. While its owner is down, a graph answers
503 `graph_owner_unavailable` on every node. To recover:

- **Bring the node back** with its data directory: it claims its graphs again.
- **Move its data to another node** only once the old process is confirmed
  stopped or its volume detached: Knotrel cannot fence another host, so that
  check is the operator's. The adopting node keeps the graph's identity only
  with the lost owner's final data
  ([ADR 0031](architecture/0031-owner-loss-and-catalog-cleanup.md)).
- **Restore a backup** under a new identity, as in 1.4: writes after the
  backup are not in it. Backup directories are per node, and a move does not
  take a graph's backups along. To find them, send
  `GET /v1/backups?scope=cluster&graph_id=<id>` to any node (new in 1.8): it
  lists the graph's backups on every node, with the node that holds each,
  and marks the answer `partial` when a node did not answer. Send the
  restore to the node that holds the backup
  ([backups in a cluster](http-api.md#backups-in-a-cluster)). A lost node's
  backups are listed only once the node is back, or after you copy its
  backup directory's sets to another node's backup directory.
- **Delete** the graph from any node, with `graph-admin` on its tenant. If
  the lost node comes back, it quarantines its copy of the deleted graph.

A copy that a node finds the catalog has given to another node, recorded
under an older epoch, or no longer listed at all is **quarantined**: kept on
disk for the operator, never served and never adopted. Remove it once you
have confirmed that the data is no longer needed or that the current owner
has it: send `GET /v1/cluster/copies` to that node to list the copies it
keeps, then `DELETE /v1/cluster/copies/{graph_id}` to remove one. The
deletion cannot be undone
([cluster administration](http-api.md#cluster-administration-cluster-mode-experimental)).
