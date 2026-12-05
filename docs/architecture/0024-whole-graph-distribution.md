# ADR 0024: whole-graph distribution with fenced ownership

Status: Accepted on 2026-12-05 (knotrel/knotrel#292). Issue:
[#161](https://github.com/knotrel/knotrel/issues/161) (parent
[#153](https://github.com/knotrel/knotrel/issues/153)). Target v1.5.0, a
minor release. The maintainer set the compatibility constraints of
decision 2 on 2026-12-05. The same day the maintainer approved the
recommended answers to Q1–Q7, with clarifications that the decisions below
include. The section "Decided questions" records them.

Related: [ADR 0015](0015-graph-runtime-and-registry.md) (runtime and
registry), [ADR 0016](0016-authority-snapshots-and-restore.md) (authority,
snapshots and restore), [ADR 0017](0017-authentication-and-trust-boundary.md)
(trust boundary), [ADR 0019](0019-durable-writes.md) (durable writes),
[ADR 0020](0020-memory-budgets-and-whole-graph-residency.md) (memory budgets
and residency), [ADR 0021](0021-backup-restore-and-format-upgrade.md) (backup
and format upgrade), [ADR 0022](0022-persistent-catalog-and-idempotent-creation.md)
(persistent catalog), [compatibility policy](../compatibility.md).

## Context

In 1.4 a server process holds a default graph and the graphs created through
`/v1/graphs`. Durable graphs survive restarts and memory budgets bound what a
process keeps resident. The total size of the graphs is still bounded by one
machine.

v1.5.0 lets an operator add nodes and move complete graphs between them
([#161](https://github.com/knotrel/knotrel/issues/161)). One graph always
lives on exactly one node. There is no vertex-level sharding, no cross-graph
transaction and no replication. Replication and automatic failover are
[#162](https://github.com/knotrel/knotrel/issues/162) (v1.6.0).

Two things make this safe to add in a minor release:

- the default graph, which the stable single-graph routes serve, is local to
  each process and does not need to move;
- the routes of created graphs are Experimental since 1.3 and 1.4.

The risk lies elsewhere. Two nodes must never both serve the same graph, and
a client must always know whether a write that hit the wrong node, or a
moving graph, was applied.

## Decision

### 1. Scope

1. **Cluster mode is opt-in.** It is off unless `KNOTREL_CLUSTER` is set,
   and without it a 1.5 server behaves as a 1.4 server. It needs
   `KNOTREL_DATA_DIR`.
2. **Only created graphs are distributed.** Each node keeps its own default
   graph. That graph is not in the cluster catalog and never moves, and the
   single-graph routes (`/v1/operations`, `/v1/batch`, `/v1/stats`,
   inspection, `/v1/feeder/*`, `/v1/snapshots`, the probes) keep serving it
   as in 1.4. It is not listed by `GET /v1/graphs`, as today.
3. **A graph lives on one node, its owner.** Only the owner reads or changes
   it.

### 2. Compatibility constraints (maintainer decision, 2026-12-05)

1. **With the default configuration, every stable 1.4 contract holds**:
   - graph IDs;
   - feeder cursors (`generation`, `state_version`,
     `applied_source_position`, delivery sequences);
   - the meaning of every `/v1/info` field;
   - HTTP statuses and error codes for every existing condition.

   Compiling the cluster code into the binary changes none of this.
2. **Every route, setting, field, metric and response that only cluster mode
   has starts Experimental.** That includes the error codes of decision 6.
   Each one is listed in `docs/stability.md`, marked
   `x-knotrel-stability: experimental` in `docs/openapi.yaml` and described in
   the release notes. Section 6 below documents the non-owner condition: when
   it occurs, what the client receives, and how it can proceed safely,
   writes included.
3. **Backup, restore, WAL and memory budgets: decide per surface.** For each
   surface this work changes, the class in `docs/stability.md` decides what
   is allowed. A surface classified Experimental (today, for example, the
   `backup`, `wal`, `checkpoint`, `catalog` and `formats` modules of
   `knotrel-storage`, `ServerConfig::with_backup_dir` and the memory budget
   settings) may change in this minor release. In that case:
   - every observable change is described in the release notes;
   - every HTTP change is reflected in `docs/openapi.yaml`.

   A Stable surface keeps the rules of section 3 of the compatibility policy.
   A storage format follows section 7.1: a new version is listed there, and
   rolling back means restoring a backup taken before the upgrade.
4. **A design need that breaks a stable contract is not implemented
   directly.** The concrete case goes to the maintainer first, together with
   an additive alternative or a deprecation path towards 2.0 (deprecated in a
   1.x minor release, removed in 2.0, section 4 of the policy).
5. **Contract tests cover both cases.** They test the single-node 1.4
   behavior and the new cluster conditions (decision 13). The CI checks
   (`public API`, `API compatibility` with `cargo-semver-checks` and the
   OpenAPI diff) go alongside them. They do not replace a semantic check of
   graph IDs, cursors and retries, because the tools cannot see meaning.

### 3. Control plane (Q1)

The cluster state lives in an external control plane. That state is:

- the catalog of graphs;
- their owners and ownership epochs;
- node membership;
- capacity reservations;
- the progress of each migration.

The control plane must offer:

- linearizable reads and compare-and-set transactions;
- leases with a time-to-live;
- watches.

**etcd v3.** It is widely operated, notably by Kubernetes, and
offers exactly these primitives (transactions on key revisions, leases,
watches). Knotrel implements no consensus algorithm.

A new crate, `knotrel-cluster`, holds:

- a `ControlPlane` trait that states the primitives above;
- an etcd implementation;
- a deterministic in-memory implementation with a controllable clock, for
  the fault-injection tests.

The server depends on it. `knotrel-core` and `knotrel-runtime` do not depend
on the etcd client: the runtime receives ownership decisions through a small
interface, as it receives budgets today.

### 4. Catalog and ownership epochs

1. **One catalog entry per created graph.** It holds the `GraphId`, the
   tenant, the resource record, the owner node, the **ownership epoch**, the
   state (`active`, `moving`, `owner_lost`, `deleting`) and the placement
   constraints. In cluster mode, the creation idempotency entries of
   ADR 0022 also move to the control plane, with the same window and the
   same limit. A retry on another node therefore returns the same graph.
2. **The epoch is a 64-bit counter that only grows.** It starts at 1 when
   the graph is created or adopted. Each change of owner increments it, in
   the same transaction that changes the owner and only if the previous
   epoch still matches. Every message between nodes about a graph carries
   the epoch, and a message with an older epoch is refused.
3. **Local data is stamped with its epoch.** A node stamps the epoch under
   which it holds a graph in its local catalog: the node-local catalog of
   ADR 0022 gains this field, which needs a new catalog format version
   (section 7.1).
4. **Node membership.** Each node registers its ID, its advertised URL
   (`KNOTREL_CLUSTER_ADVERTISE_URL`, set by the operator, never taken from a
   request), its capacity and its state (`active`, `draining`). The
   registration is tied to the node's lease.

### 5. Leases and fencing

A node serves a graph, for reads and writes alike, only while it holds the
ownership lease for that graph's current epoch.

**Handover invariant.** Every change of owner creates a new epoch
(decision 4.2). The new owner accepts writes only when both of these hold:

- the previous owner can no longer produce a valid commit, because it
  released its lease or its lease expired (point 3) and every commit check
  fails without the lease (point 2);
- the state the new owner starts from contains every commit the previous
  owner confirmed. In a planned move this is the final commit position P of
  decision 7. When an owner is lost, it is the lost owner's own data
  (decision 10).

The rules below exclude the previous owner. The fault-injection tests of
decision 13 check the invariant.

1. **Local deadline.** The owner computes its lease deadline from its own
   monotonic clock: the time it **sent** the last successful renewal, plus
   the time-to-live, minus a margin for clock rate drift. Clocks need not be
   synchronized, only bounded in rate.
2. **When the lease is checked.** The check happens:
   - at admission;
   - under the graph's write lock, before a batch is applied;
   - for a durable graph, after the log sync and before the success response.

   A batch is never applied without a valid lease. A success response is
   sent only if the lease was still valid when the commit completed. When
   the lease expired during the sync, the write may be committed. The answer
   is then 503 `graph_owner_unavailable` with an unknown outcome, the 1.4
   semantics of `durability_failed`, and never a "no effect" answer. The
   write is in the owner's log. Point 3 and decision 10 make every later
   owner of the same identity start from that log, so a committed write is
   never lost by a handover. Its idempotency key is in the window that
   moves with the graph, so a retry with the same key on the new owner
   returns the original outcome.
3. **A new owner waits for the old lease.** A node starts serving under epoch
   e + 1 only after one of two events:
   - the previous owner released its lease for epoch e (planned handover);
   - the control plane expired that lease, and the drift margin has also
     passed.
4. **A paused owner never resumes alone.** An owner that stopped serving a
   graph for a handover resumes only after reading from the control plane
   that the epoch is still its own and that the migration was aborted.
   Losing contact with the control plane is not an abort.
5. **Restart.** Before serving any created graph, a restarted node reads its
   assignments:
   - a graph whose catalog epoch equals the local stamp, with this node as
     owner, is served;
   - a graph with a higher catalog epoch or another owner is quarantined:
     its files are kept for the operator, the graph is never served, and it
     is reported in the node status.
6. **The default graph is not fenced.** It is local and keeps its 1.4
   behavior.

### 6. Requests on a node that is not the owner (Q2, Q4)

**Routing: the node answers with a hint and does not forward.**
Clients, SDKs or a gateway follow the hint. A node never proxies another
node's graph: forwarding would add a hop whose failures turn more writes
into an unknown outcome.

The checks run in the 1.4 order:

1. authentication;
2. role on the resolved tenant (403);
3. lookup in that tenant's scope, which answers the same 404
   `graph_not_found` for another tenant's graph, a deleted, an unknown and a
   malformed ID;
4. only then, ownership.

The answers below therefore reveal where a graph lives only to principals
allowed to see that the graph exists. An `owner` hint is returned only after
authentication, authorization and the lookup in the tenant's scope have all
succeeded.

**Answers that guarantee "no effect".** 421 `graph_not_owned` and 503
`graph_moving` are returned only when the server can guarantee that the
request was not applied: it was refused before admission, or under the
write lock before the batch was applied. Whenever a commit may have
happened, the answer keeps the 1.4 semantics of an unknown outcome
(row "Commit not confirmed").

These codes apply only to the routes of created graphs, which are
Experimental. The default graph's routes never return them.

**What the hint may point to.** `owner.url` is the client endpoint that the
owner registered in the control plane under its own authenticated identity.
The control plane's access rules let each node write only its own
registration. The URL is never taken from a request header such as `Host`,
and it is never the internal migration listener (decision 11). A client
endpoint is authorized when the operator configured it on that node
(`KNOTREL_CLUSTER_ADVERTISE_URL`) and the node registered it. A hint can
therefore only name an endpoint the cluster's operator authorized.

| Condition | When it occurs | Response | Applied? | How the client proceeds |
| --- | --- | --- | --- | --- |
| **Not the owner** | The node's catalog view names another owner, or the node lost the lease before applying the request | 421 `graph_not_owned` (Q4). The error body adds an `owner` object with `node`, `url` and `epoch`, or `owner: null` while the graph has no owner | **Never.** The refusal comes before admission or before the batch is applied | Send the same request, writes included, to `owner.url`. Follow at most 3 hints, each with a higher `epoch`; otherwise read the graph's status again later |
| **Handover in progress** | The owner is in the write cutover of a planned move (decision 7) | 503 `graph_moving` with `Retry-After`. Reads keep being served until the owner releases its lease | **Never** | Retry after `Retry-After`. The answer may then be 421 with the new owner |
| **Owner lost** | The owner's lease expired and no new owner was assigned (no automatic failover, decision 10) | 503 `graph_owner_unavailable` | Not by this node | Retry later. A write sent earlier to the lost owner keeps an unknown outcome |
| **Commit not confirmed** | The owner's lease expired between the sync and the response (decision 5.2) | 503 `graph_owner_unavailable` | **Unknown**: the write may be committed | As for any unknown outcome, row below. A committed write survives the handover, and a retry with the same key returns its outcome |
| **Timeout or lost connection** | As in 1.4 | None | **Unknown** | Durable graph: retry on the current owner with the same `Idempotency-Key`. The idempotency window moves with the graph (decision 7), so the write applies at most once. `source_managed` graph: follow the feeder recovery rules (decision 8) |

**Writes in short.** 421 and 503 `graph_moving` guarantee that nothing was
applied, so resending is safe even without a key. Every other failure of a
write keeps the 1.4 rule: the outcome is unknown, and only a durable graph
with an `Idempotency-Key` makes a retry safe.

Behind a gateway, the operator sets the advertised URL to the gateway's
route to that node. The error codes, the `owner` field and its members are
Experimental (decision 2.2). They enter `docs/openapi.yaml` with their
implementation.

### 7. Planned migration

A migration moves one graph from its owner (the source) to another node (the
destination). Its progress is recorded in the control plane, so after a
crash it resumes or aborts, and never ends half-done.

**Which graphs can move in v1.5.0.** Only created graphs: the default graph
stays local to its node (decision 1.2).

| `mode` | `authority` / `persistence` | Movable | Why |
| --- | --- | --- | --- |
| `durable` | `knotrel` / `wal` | yes | Checkpoint plus log carry every commit and the idempotency window |
| `source_managed` | `external` / `snapshot` | yes | The snapshot carries `generation`, `applied_source_position` and the delivery state, and the feeder catches up from there |
| `source_managed` | `external` / `none` | no | Nothing carries its cursors: on another node it would restart uninitialized, as after a 1.4 restart, and its cursors would not be preserved |
| `standalone` | `direct` / `none` | no (Q3) | No log for catch-up and no idempotency for retries |

A move of a graph that cannot move is refused with a reason, and nothing
changes.

**Durable graphs** (`knotrel/wal`):

1. **Reserve.** Reserve capacity on the destination (decision 9). The
   source keeps its own reservation until the end.
2. **Copy.** Copy the newest published checkpoint, then stream the log
   records after it. The source keeps serving reads and writes meanwhile.
   The checkpoint carries the idempotency window (ADR 0019 decision 7), and
   the log carries the later keys.
3. **Cutover.** Once the destination is close enough to the source's commit
   position, the source:
   - stops admitting writes (503 `graph_moving`);
   - lets admitted writes finish;
   - records its final commit position P.

   The destination replays up to P. The control plane then, in one
   transaction, sets the owner to the destination and the epoch to e + 1,
   provided the epoch is still e. The source releases its lease and from
   then on answers 421. The destination serves once decision 5.3 allows it.
4. **Bounded cutover (Q7).** The bound defaults to 5 s and is configurable.
   It runs from the moment the source stops admitting writes. Until the
   cutover ends, a write receives 503 `graph_moving` with `Retry-After`,
   and nothing is applied. Reads keep being served while the source holds
   its lease. When the bound expires, the coordinator tries to abort with a
   transaction that records the abort only if the epoch is still e and the
   owner change was not written. What happens next depends on that
   transaction:
   - **The abort is recorded.** The source, which is the confirmed owner,
     resumes writes under epoch e (decision 5.4), and the destination
     discards its copy. Clients retrying after `Retry-After` are served by
     the source.
   - **The owner change was already recorded.** The move completes as in
     step 3.
   - **Ownership is uncertain**, for example because the control plane is
     unreachable or the transaction's outcome is unknown. Writes stay
     suspended, and clients keep receiving 503 `graph_moving`, until a
     reconciliation reads the control plane and finds one of the two
     outcomes above.

   The expiry of the timer never assigns the graph to another node by
   itself.
5. **Crashes.** A source crash before the epoch change aborts the migration,
   and the source recovers from its own log. A destination crash also
   aborts. A crash after the epoch change leaves the destination as the
   owner, and it recovers from its own log. The source's copy is
   quarantined, then removed once the operator confirms.

**`source_managed` graphs with persistence `snapshot`.** The source of truth
stays external. The
destination restores the graph's newest snapshot, or one the source takes at
the start of the move, and the epoch changes as above. It becomes `ready`
only after a feeder barrier (ADR 0016). The feeder sees the same situation as
after a restart in 1.4:

- its next request to the old node gets 421;
- on the new owner it gets 409 `stale_instance_id`, because the instance ID
  belongs to the process;
- it opens a session on the new owner, resumes after
  `applied_source_position` and sends a barrier.

**Graphs that cannot move** (`standalone`, and `source_managed` without
persistence). A drain reports them and waits until they are deleted, unless
the operator forces the drain and accepts their loss.

**What a move preserves.**

- **Preserved:** `GraphId`, the resource record and its `revision` and
  `ETag`, `generation`, `state_version` (the commit position of a durable
  graph), `applied_source_position`, the delivery sequence and deduplication
  state of `source_managed` graphs, and the mutation idempotency window of
  durable graphs.
- **Changes:** `instance_id`, which identifies a process, as on a restart.

A move is not a restore: ADR 0021 decision 5 gives a restore a new identity
by default, while a move keeps the identity.

### 8. Bootstrap, join and drain

1. **Bootstrap.** The first node creates the cluster's root keys if they are
   absent. The others register.
2. **Join.** A node that already has created graphs in its data directory
   adopts them into the catalog at epoch 1. If an ID already exists in the
   catalog, the join is refused, nothing is changed, and the error names the
   graph.
3. **Drain.** A draining node receives no new placements. Its movable graphs
   are migrated one at a time by default. The operator sees the progress and
   can stop the drain.
4. **Administration routes.** Drain, migrate, node status and graph
   placement are new routes under `/v1/cluster/`, with a new role
   `cluster-admin`. They are Experimental, specified in OpenAPI before they
   are implemented, and marked planned in `docs/http-api.md` until then.

### 9. Placement, quotas, anti-affinity and reservations

1. **Placement.** A new graph is placed on a node chosen from the advertised
   capacities: memory budget, current reservations, number of graphs and
   disk. The node that received the request comes first when it has room.
   Creation writes the catalog entry and the reservation in one transaction.
   The owner then materializes the empty graph, and the resource reports
   `status: loading` until it does, which is an existing value.
2. **Quotas.** A cluster-wide tenant quota on graphs is a new Experimental
   cluster setting, checked in the creation transaction. On each node,
   `KNOTREL_TENANT_MAX_GRAPHS` keeps its 1.4 meaning, a per-process limit.
3. **Anti-affinity.** An operator can give graphs an anti-affinity group:
   two graphs of one group are not placed, or moved, on the same node
   unless the operator forces it. Groups are a cluster setting, not graph
   metadata, because metadata confers nothing (#155).
4. **Reservations.** A migration reserves the graph's accounted bytes and
   its growth bound on the destination before the copy, as ADR 0020 and
   ADR 0023 reserve memory for a load. The source keeps its reservation
   until it releases the graph.

### 10. Losing an owner

There is no automatic failover in v1.5.0. While its owner's lease is
expired, a graph is in state `owner_lost`, and every node answers 503
`graph_owner_unavailable` for it. When the node comes back with its data,
it renews its lease and serves the graph again under the same epoch.

A graph keeps its identity on another node only with every commit its owner
confirmed (the handover invariant of decision 5). The operator therefore has
two ways out:

- **Attach the lost owner's data to another node.** That means the volume
  holding its data directory, or the graph's files copied from it. The
  adopting node takes over only after the old lease expired and the drift
  margin passed. It does so in a transaction that increments the epoch, and
  only if the graph is still `owner_lost` under the old epoch. It then
  recovers from that log as after a restart. If the old node comes back, it
  quarantines its copy (decision 5.5).
- **Restore a backup into a new identity**, the default restore of
  ADR 0021. Writes after the backup are not in it, so it gets a new
  `GraphId` that clients must adopt explicitly. In cluster mode, a restore
  into the identity of a graph that is `owner_lost` is refused. This changes
  the Experimental backup surface, and the release notes list the change.

Nothing reassigns a graph on its own, and no graph keeps its identity on
data that may lack a confirmed commit.

### 11. Security (Q5)

- **Control plane.** Knotrel connects to etcd over TLS with client
  certificates. The credentials are files given by path, never inline.
- **Migration traffic.** Checkpoints and log records travel between nodes on
  a separate internal listener (`KNOTREL_CLUSTER_INTERNAL_LISTEN`). It serves
  only migration traffic, never client routes. Knotrel has no native TLS
  (#223, Q5), so in v1.5.0 the deployment protects this traffic.

  **What Knotrel does:**
  - a destination accepts a transfer only for a migration recorded in the
    control plane, for that graph, epoch and destination;
  - each migration has a random transfer token, stored in the control plane
    where only cluster nodes can read it;
  - the token is presented on every transfer request, and a request with
    another graph, epoch or token is refused;
  - the checksums of the snapshot, checkpoint and log formats detect
    corruption in transit, and the destination verifies the final commit
    position before the owner change.

  The token travels on the channel, so it is a second check, not a
  substitute for the channel's protection.

  **What the infrastructure must guarantee**, as a supported deployment
  condition like the gateway of ADR 0017:
  1. *Reachability.* Only cluster nodes can reach the internal listener, for
     example through a network policy, a private network with no other
     tenants, or binding to an interface only the nodes share.
  2. *Peer authentication.* Each end of a connection to the internal
     listener is an authorized cluster node, for example through the mTLS
     identities of a service mesh.
  3. *Confidentiality and integrity in transit.* Graph data is encrypted and
     protected against modification between nodes, for example by mesh mTLS
     or an encrypted overlay such as WireGuard or IPsec.
  4. *A protected control plane.* etcd is reachable only with client
     certificates, and its access rules let nodes write only their own keys
     (decision 6) and read the transfer tokens.
  5. *Bounded clock rate.* Node clocks may differ, but their rates stay
     within the drift margin the leases assume (decision 5.1).

  A deployment that does not meet these conditions is unsupported, like
  exposure E4 of ADR 0017. The deployment guide states them, and the threat
  model gains the corresponding entries.
- **Tenant isolation.** It holds across nodes: decision 6 keeps the 1.4 check
  order, and placement or migration never exposes another tenant's graphs.

### 12. Build (Q6)

The cluster code is in the published binary and does nothing unless
`KNOTREL_CLUSTER` is set. Without it, the binary starts and serves the
single-node configuration with no etcd anywhere: it opens no connection,
reads no cluster setting and waits for no control plane. A test starts the
published binary with no etcd and serves requests. The etcd client and its
dependencies must pass `deny.toml`, and the dependency cost is reported in
the PR that adds them.

### 13. Tests and evidence

**Single-node contract, 1.4 behavior.** These tests run on a binary that
contains the cluster code with cluster mode off:

- the existing server test suite;
- golden checks of `GET /v1/info`, of the error status and code table, and
  of the absence of every cluster field and header;
- semantic checks that the CI tools cannot make:
  - the format and opacity of graph IDs;
  - the progression of `generation`, `state_version` and
    `applied_source_position`;
  - `Idempotency-Key` retries on durable graphs, which apply at most once;
  - `stale_instance_id` after a restart and resuming the feeder from its
    position.

**Cluster contract.** These tests run on several in-process nodes over the
in-memory control plane:

- 421 `graph_not_owned`, 503 `graph_moving` and 503
  `graph_owner_unavailable`. For each, the graph's `state_version`, contents
  and idempotency window are unchanged on every node;
- following a hint, for reads and for writes;
- a retry with the same `Idempotency-Key` across a completed move, which
  applies once;
- a move of a `source_managed` graph, after which the generation and
  position are preserved, the feeder gets `stale_instance_id`, opens a new
  session and reaches `ready` after its barrier;
- preserved IDs and cursors after every kind of move.

**Fault injection.** These tests are deterministic, with a controllable
clock:

- a partitioned control plane;
- an expired lease while a commit is in flight (decision 5.2);
- delayed messages with an older epoch;
- a crash of the source or of the destination at every step of decision 7;
- an aborted migration;
- membership churn;
- a restart with a stale epoch, which quarantines the copy;
- a cutover bound that expires while the control plane is unreachable:
  writes stay suspended and no node takes the graph;
- **a lost lease after the sync.** The old owner syncs a write to its log
  and loses its lease before the response. The graph then gets a new owner,
  by attaching the old owner's data (decision 10), and the client retries
  with the same `Idempotency-Key` on the new owner. The test checks that:
  - a write that was confirmed (a success response sent) survives;
  - the same key never produces two effects, whether the first attempt was
    committed or not;
  - every 421 or 503 `graph_moving` answer during the scenario was
    truthful: the request it refused left no effect on any node.

  Variants: the same scenario during a planned move, with the loss before
  and after the final commit position P.

A smaller set runs against a real etcd in CI.

**Performance.** Migration overhead, the length of the write cutover and the
maximum number of safely resident graphs per node are cells of the v1.5.0
qualification [#189](https://github.com/knotrel/knotrel/issues/189). Their
criteria are declared before collection. The single-graph cells check that
cluster mode off costs nothing measurable against v1.4.0. No performance
claim is made beyond that qualification.

## Decided questions

The maintainer approved each recommended answer on 2026-12-05. The other
options considered are kept for the record.

- **Q1. Control plane: etcd v3.** Each change of owner creates a new epoch,
  and decision 5 states how the previous owner is excluded. The new owner
  accepts writes only once the previous owner can no longer produce a valid
  commit and the transferred state holds every confirmed commit (the
  handover invariant). Not chosen:
  - an embedded Raft library: Knotrel would own consensus code and its
    failure testing;
  - the Kubernetes API (Lease objects): it ties deployment to Kubernetes, is
    backed by etcd anyway, and can come with
    [#163](https://github.com/knotrel/knotrel/issues/163);
  - ZooKeeper, which adds a JVM service;
  - Consul, whose licence changed in 2023.
- **Q2. Routing: an owner hint, no forwarding.** The hint is returned only
  after authentication, authorization and the lookup in the tenant's scope.
  Its URL is a client endpoint the cluster's operator authorized
  (decision 6). Not chosen: forwarding by every node (an extra hop and more
  unknown outcomes), and a separate router service (deferred to #163).
- **Q3. `standalone` graphs: not movable in v1.5.0.** The default graph
  stays local. The movable modes of created graphs are listed in
  decision 7. Not chosen: moving them by refusing writes for the whole copy.
- **Q4. Wrong node: 421 `graph_not_owned`**, on the Experimental routes of
  created graphs only. 421 `graph_not_owned` and 503 `graph_moving` are
  reserved for cases where the server can guarantee that the request was
  not applied. When a commit may have happened, the 1.4 unknown outcome
  holds, and for a durable graph a retry with the same `Idempotency-Key`
  returns the outcome on the new owner too (decisions 5.2 and 6). Not
  chosen: 409.
- **Q5. Migration transport: a private network or a service mesh.** Native
  mTLS is left to #223. Decision 11 states what Knotrel checks and what the
  infrastructure must guarantee. Not chosen: making #223 a prerequisite of
  v1.5.0.
- **Q6. Build: in the published binary, off by default.** The binary starts
  and serves the single-node configuration with no etcd (decision 12). The
  compatibility tests with 1.4 on IDs, cursors, retries and HTTP responses
  stay (decision 13). Not chosen: a Cargo feature that the published binary
  leaves out.
- **Q7. Cutover: 5 s by default, configurable.** It bounds the suspension of
  writes. Decision 7.4 defines when it starts, what clients observe and
  what happens at expiry. The expiry alone never assigns the graph to
  another node. The value is checked in #189 against criteria declared
  beforehand.

## Alternatives considered

- **Distribute the default graph too.** It would change where the stable
  single-graph routes are served and what `/ready` describes. Rejected:
  decision 2.1.
- **Vertex-level sharding or cross-graph transactions.** Out of scope by
  #161. Connectivity across shards would need a distributed algorithm.
- **Failover to the last copy when the owner is lost.** It would serve stale
  data before a replication contract exists. Rejected for v1.5.0: #162.
- **Ownership checked only at admission.** A request admitted just before a
  handover could be applied after the new owner started. Rejected: decision
  5.2 checks again at commit time.
- **Moving a graph by backup and restore.** A restore takes a new identity by
  default (ADR 0021), and its write stop lasts for the whole backup.
  Rejected in favor of checkpoint plus log catch-up.

## Consequences

- With the default configuration, users see no change in behavior or
  configuration.
- Cluster mode needs an etcd cluster (Q1) and a private network for
  migration traffic (Q5).
- Clients of created graphs in cluster mode handle 421 and the two new 503
  codes. SDK and console support for following hints is part of the work,
  and the console keeps forwarding only the routes listed in `AGENTS.md`.
- The node-local catalog format gets a new version for the epoch stamp
  (section 7.1). A 1.5 data directory used in cluster mode does not open
  with 1.4.
- An owner that is lost makes its graphs unavailable until it comes back or
  the operator reassigns them. This is documented as such, with no
  availability promise.
- Delivery follows the pattern of v1.3 and v1.4:
  - the control-plane interface and the in-memory implementation first;
  - then fencing in the runtime, routing and its error contract, migration,
    and placement;
  - the qualification in #189 last.

  The packages are tracked on #161.
