# HTTP API v1

This document is the current HTTP API contract (v0.5.0; first published as the
v0.1.0 preview). Every statement here is backed by
an automated test (`crates/knotrel-server/tests/`) or is explicitly labeled a
non-guarantee. A machine-readable standard definition is available in the
[OpenAPI specification](openapi.yaml). Default address: `127.0.0.1:8080`.

## State and lifetime

- One server process owns one in-memory undirected simple graph. Routers created
  by `router(Graph)` or `router_with_config(ServerConfig)` own exactly one graph;
  clones of a router share it and independent routers never do.
- The standalone executable starts with an empty graph using the engine chosen
  by `KNOTREL_ENGINE`. `router(Graph)` starts from the supplied graph.
- A successful mutation is visible to every request that acquires the graph
  after it completes. In standalone mode graph state changes only through
  `/v1/operations` and `/v1/batch`. In source-managed mode it changes only
  through the feeder endpoints (`/v1/feeder/import`, `/v1/feeder/events`);
  direct client mutations are rejected (see [Mode rules](#mode-rules)).
- **Restart loses the whole graph.** Nothing is written to disk and nothing is
  recovered. A clean shutdown (SIGINT/SIGTERM) discards the graph too: the next
  process always starts empty. The one exception is opt-in: in source-managed
  mode with `KNOTREL_SNAPSHOT_DIR`, `POST /v1/snapshots` writes the graph to
  disk on demand and the next process restores the newest valid snapshot,
  which still waits for the feeder's barrier ([Snapshots](#snapshots-opt-in)).

## Non-guarantees

The server does not provide any of the following:

- persistence, write-ahead logging or recovery after a restart or crash, beyond
  the opt-in, on-demand [snapshots](#snapshots-opt-in) of a source-managed graph;
- high availability or automatic failover. In cluster mode a durable graph can
  have [replicas](#replicating-a-graph-cluster-mode-experimental-new-in-19), off
  by default, and an operator decides when one of them becomes the owner;
- rollback of earlier operations in a batch, or any transaction spanning
  several requests;
- request deduplication or exactly-once delivery;
- authentication, authorization or TLS by default, or protection against
  untrusted clients.
  Exposing the service beyond a trusted local boundary is unsupported (see
  [Trust model](#trust-model));
- cancellation of graph work: a request that times out, or whose client
  disconnects, can still have its mutation applied (see
  [Lifecycle, health and shutdown](#lifecycle-health-and-shutdown));
- a graph-operation deadline, write timeouts or slow-reader protection;
- capacity signalling from `/health` or `/ready`.

## Resource bounds

| Resource | Bound |
| --- | --- |
| Request body | 1 MiB, fixed; larger bodies get 413. `POST /v1/feeder/import` is bounded instead by `KNOTREL_MAX_IMPORT_BODY_BYTES` (default 64 MiB), and the [bulk import](#bulk-import-experimental-new-in-18) by the graph limits only: a declared `Content-Length` above it gets 413 before any body byte is read, and a body (chunked included) that grows past it while received gets 413 too. Only the limit answers 413: a body that cannot be read to its end for another reason (client abort, malformed chunked encoding, receive error) gets 400 `invalid_request` (`request body could not be read`), on every route |
| Batch length | 1–1024 operations, fixed |
| Queued plus running graph jobs | `KNOTREL_MAX_PENDING_JOBS`, default 32; excess gets 503 `busy`. In source-managed mode, plus `KNOTREL_FEEDER_RESERVED_JOBS` (default 4) for feeder events, barriers and gaps and 2 for feeder sessions and heartbeats; excess on either feeder lane also gets 503 `busy`. `503 import_in_progress` means only that another import holds the single import permit |
| Graph nodes / edges | `KNOTREL_MAX_NODES` / `KNOTREL_MAX_EDGES`; default 100 000 nodes and 500 000 edges, `unlimited` is an explicit opt-out |
| Header read and keep-alive idle time | `KNOTREL_HEADER_READ_TIMEOUT_MS`, default 5000 ms |
| Request time (body receipt plus handling) | `KNOTREL_REQUEST_TIMEOUT_MS`, default 30000 ms. Not applied to the [bulk import](#bulk-import-experimental-new-in-18), whose body may pause for at most `KNOTREL_IMPORT_STALL_TIMEOUT_MS`, default 30000 ms |
| Concurrent connections | `KNOTREL_MAX_CONNECTIONS`, default 1024; excess gets 503 `too_many_connections` |
| Feeder source positions | event `source_position` and `prev_source_position`, import `source_position`, `barrier_source_position` (when present): 1 to 256 **bytes** of UTF-8; otherwise 422 `invalid_request`, after the earlier checks of the request (see `applied_source_position` under "Graph identity") |
| Feeder `event_id` | at most 64 **bytes** of UTF-8; otherwise 422 `invalid_request` |
| Shutdown drain | `KNOTREL_SHUTDOWN_TIMEOUT_MS`, default 10000 ms |
| Request rate per identity | Experimental, new in 1.4, only with an identity (`KNOTREL_AUTH` other than `none`): `KNOTREL_RATE_LIMIT` (off by default) and `KNOTREL_RATE_LIMIT_BURST` per authenticated `(tenant, subject)`, at most 10 000 identities tracked; excess gets 429 `rate_limited` with `Retry-After` ([rate limits](#rate-limits)). Probes, metrics and feeder routes are not limited |
| Graphs and jobs per tenant | `KNOTREL_TENANT_MAX_GRAPHS`, `KNOTREL_TENANT_MAX_PENDING_JOBS`, `KNOTREL_TENANT_MAX_EXECUTING_JOBS` ([graph resources](#graph-resources-experimental-new-in-13)) |
| Write timeouts, per-request memory, CPU and graph-lock time | **not bounded** beyond the limits above |

The body and batch limits are enforced before the request is parsed or
admitted to the graph worker. Graph limits are cardinalities, not memory, CPU or
RSS ceilings. Connection and time bounds limit idle and stalled clients, but a
client can still consume CPU and graph-lock time within them (a batch of 1024
operations or an import holds the graph lock while it runs), and a slow
reader is not detected. This is why direct untrusted exposure is unsupported,
and why the [supported deployment for untrusted clients](deployment.md#supported-deployment-for-untrusted-clients)
puts a gateway, a rate limit and these bounds in front of every request: the
rate limit bounds how many requests an identity sends, not what each one
costs.
Embedders that call `router(Graph)` keep the supplied graph's own (unlimited)
limits; only `router_with_config` and the standalone executable apply the
defaults above.

## Trust model

By default Knotrel has **no TLS, authentication or authorization**. TLS on
the listener is optional ([below](#tls-on-the-client-listener-experimental-new-in-19))
and does not identify clients. The optional [gateway-verified identity](#authentication-opt-in)
(experimental, new in 1.3) is off unless `KNOTREL_AUTH` is
set. Without it, anyone who can
open a TCP connection to the listener can read and mutate the graph and, in
source-managed mode, take over the feeder session. Every client that can reach
the listener is therefore trusted. The supported exposures for 1.0 are
([threat model §1](threat-model.md#1-scope-and-supported-exposure)):

- **Loopback** (the default): every process and user on the host that can
  open a loopback connection is trusted.
- **Trusted network**: a non-loopback bind with
  `KNOTREL_ALLOW_NON_LOOPBACK=true`, reachable only from a network whose every
  host is trusted with full read/write access.
- **Behind a gateway**: Knotrel reachable only by the gateway (on loopback in
  the gateway's network namespace, or on a network only the gateway reaches);
  the gateway terminates TLS and authenticates and authorizes every request,
  with feeder routes on a separate credential
  ([deployment guide](deployment.md#gateway-with-tls-and-authentication)).

Exposing the listener directly to any client that is not trusted, including
the public internet or a shared network, is unsupported, with or without the
authentication extension. A private network is sufficient only when every
host on it is trusted. Since 1.4 (experimental), clients that are not trusted
may use Knotrel **only through a gateway** that meets the conditions listed in
the [deployment guide](deployment.md#supported-deployment-for-untrusted-clients):
gateway-verified identity with its two trust conditions, a rate limit per
identity and audit output, with the residual limits stated there.

**Web pages are not trusted clients, and Knotrel does not check `Host`.** A
page opened in a browser that can reach the listener (for example a browser on
the same host as a loopback listener) can use DNS rebinding to read and mutate
the graph and take over the feeder session. The console container and the
gateway example check `Host` only for requests that pass through them: using
them does not protect a listener the browser can still reach directly. The
protection is that the listener is **not reachable from any context where
untrusted web content runs**: no browser on the listener's host (loopback) or
network (trusted network), or a listener reachable only through the gateway or
the console, as in the gateway example, where Knotrel is reachable from neither
the host nor other containers. Knotrel 1.0 has no `Host` validation of its own
(an optional allowlist is a 1.x proposal, [threat model](threat-model.md) N1).

### TLS on the client listener (experimental, new in 1.9)

With `KNOTREL_TLS=server` the client listener accepts only TLS, for
deployments that have no gateway and whose network is not fully trusted
([ADR 0036](architecture/0036-client-listener-tls.md),
[how to set it up](deployment.md#tls-on-the-client-listener)).

- **Everything on the listener uses TLS**, probes and `/metrics` included.
  There is no plain listener next to it, and a plain HTTP request gets no
  HTTP answer.
- **Protocol:** TLS 1.2 and 1.3 with ECDHE and AES-GCM or ChaCha20-Poly1305,
  HTTP/1.1, no early data.
- **Clients are not identified by default.** Everyone who can connect is still
  trusted with full read and write access.
  [`KNOTREL_AUTH=client-certificate`](#client-certificates) identifies them.
  `KNOTREL_AUTH=gateway-identity` fails startup together with TLS: on a
  listener open to any client, the identity headers could be forged.
- **Limits:** a client must complete the handshake within
  `KNOTREL_HEADER_READ_TIMEOUT_MS`, and its connection counts toward
  `KNOTREL_MAX_CONNECTIONS` meanwhile. A connection beyond that limit is
  closed without the 503 `too_many_connections` that a plain listener sends.

### Rules for the listener

- The listener defaults to `127.0.0.1:8080`. A non-loopback `KNOTREL_ADDR`
  (including `0.0.0.0` and `[::]`) fails startup unless
  `KNOTREL_ALLOW_NON_LOOPBACK=true` is also set. When it is set the executable
  logs a warning at startup.
- Opting in is an operator acknowledgement, not a hardening step. Exposure to
  untrusted clients, including the public internet, stays unsupported.
- If clients on other hosts are not all trusted, use the gateway exposure:
  a reverse proxy or gateway that provides TLS, authentication, authorization,
  rate limiting and write timeouts, with the network path restricted so that
  only the gateway reaches Knotrel.
- The [threat model](threat-model.md) lists the threats per trust boundary
  and the test that validates each mitigation.
- Logs contain the method, route template (for an unregistered path, the
  sanitized path), status and latency of each request and the startup
  settings. They never contain request bodies, node IDs, query strings or
  parser messages. Since 1.4, a request to a route with path parameters, such
  as `/v1/nodes/{node}`, is logged with its template, not its path.
- Client error messages are **not** free of client data; what they exclude
  is precise. They never quote a string taken from the current request:
  identifiers (instance, session, source, graph and event IDs), source
  positions, epochs, `If-Match` values, or operation, field and query
  parameter names. They never contain parser positions or internal paths.
  They may contain numbers from the request (node IDs, delivery sequences,
  generations, byte lengths) and the server's own state, which includes
  values a feeder supplied earlier (for example the applied source position,
  the server's `source_id` or `source_epoch`, or a retained `event_id`).

## Request validation order

For `POST /v1/operations` and `POST /v1/batch`, the first failing step decides
the response, and nothing is executed unless every step passes:

| Step | Check | Failure |
| --- | --- | --- |
| 1 | Route and method | 404 / 405 (Axum default, empty body) |
| 1a | Only with `KNOTREL_AUTH` other than `none`: a valid identity (checked before routing, so it precedes 404/405) with the `read` role | 401 `unauthenticated` / 403 `forbidden` |
| 1b | Only with `KNOTREL_RATE_LIMIT`: a token in the identity's bucket (also before the body is read) | 429 `rate_limited` |
| 2 | `Content-Type` is a JSON media type | 415 `invalid_request` |
| 3 | Body is at most 1 MiB | 413 `invalid_request` |
| 3a | Body is read to its end (no client abort, malformed chunked encoding or receive error) | 400 `invalid_request` |
| 4 | Body is syntactically valid JSON | 400 `invalid_request` |
| 5 | Shape: known `op`, required fields, no unknown or duplicate fields, valid node IDs (the whole batch). The five [lifecycle operations](#node-and-edge-lifecycle-opt-in) always parse, whatever the setting; `active` or `enabled` on a legacy operation is an unknown field | 422 `invalid_request` |
| 5' | Only with `KNOTREL_AUTH` other than `none`: if any operation is not a query, the `mutate` role | 403 `forbidden` |
| 5a | Lifecycle support off (`KNOTREL_TOPOLOGY_LIFECYCLE=false`): no operation is `set_node_active`, `set_edge_enabled`, `remove_node`, `node_state` or `edge_state` | 409 `topology_lifecycle_disabled` |
| 6 | Source-managed mode only: no operation is a mutation (`add_node`, `link`, `cut`, `set_node_active`, `set_edge_enabled`, `remove_node`) | 409 `direct_mutation_disabled` |
| 7 | Batch length is 1–1024 | 422 `invalid_batch_size` |
| 8 | A graph job slot is available | 503 `busy` / `unavailable` |
| 9 | Operations run in order under the graph lock | per-operation outcome |

Steps 1a–7 never touch the graph, so a rejected request changes nothing; in
particular a mixed batch from a principal without `mutate` is refused whole,
before any operation is applied. Step 8
happens after parsing; `busy` means no operation was admitted. Because the mode
check precedes the size check, a source-managed batch that contains a mutation
returns 409 even when it exceeds 1024 operations, while an empty or oversized
query-only batch returns 422 `invalid_batch_size`. Step 5a rejects the whole
request, including any legacy operations in the same batch; a malformed
operation anywhere in the batch still returns 422 first.

## Single operations

Send JSON to `POST /v1/operations` with `Content-Type: application/json`.
Both operation endpoints also accept valid `application/*+json` media types and
parameters such as `charset=utf-8`. Media type names are case-insensitive.
Missing, malformed or unsupported types (including `application/jsonp` and
`text/*+json`) return 415 before graph execution. A `+json` string in a parameter
does not make another media type JSON.

| Operation | Request | Success response |
| --- | --- | --- |
| Add isolated vertex | `{"op":"add_node","node":"1"}` | `{"result":"changed","changed":true}` |
| Insert undirected edge | `{"op":"link","source":"1","target":"2"}` | `{"result":"changed","changed":true}` |
| Remove undirected edge | `{"op":"cut","source":"1","target":"2"}` | `{"result":"changed","changed":true}` |
| Query connectivity | `{"op":"connected","source":"1","target":"2"}` | `{"result":"connected","connected":true}` |
| Set node flag (lifecycle) | `{"op":"set_node_active","node":"2","active":false}` | `{"result":"changed","changed":true}` |
| Set edge flag (lifecycle) | `{"op":"set_edge_enabled","source":"1","target":"2","enabled":false}` | `{"result":"changed","changed":true}` |
| Remove node and incident edges (lifecycle) | `{"op":"remove_node","node":"2"}` | `{"result":"changed","changed":true}` |
| Query node state (lifecycle) | `{"op":"node_state","node":"2"}` | `{"result":"node_state","registered":true,"active":false}` |
| Query edge state (lifecycle) | `{"op":"edge_state","source":"1","target":"2"}` | `{"result":"edge_state","registered":true,"enabled":false,"effective":false}` |

The five lifecycle operations require `KNOTREL_TOPOLOGY_LIFECYCLE=true`; see
[Node and edge lifecycle](#node-and-edge-lifecycle-opt-in).

Node IDs are strings of ASCII decimal digits representing `0` through
`18446744073709551615`. Leading zeroes are accepted and normalized numerically.
JSON numbers, signs, spaces and overflow are rejected. Unknown fields and
operations are rejected to make client typos visible.

`link` creates absent endpoints. `changed` is false for repeated inserts or cuts
of missing edges, including unknown cut endpoints. `cut` never removes vertices.
Self-loops are invalid for both link and cut and cannot create vertices. An
existing vertex connects to itself; unknown query endpoints are errors.

Successful operations return 200. A graph error has this shape:

```json
{"result":"error","code":"unknown_node","message":"unknown node: 3"}
```

| Status | Meaning / error code |
| --- | --- |
| 400 | Malformed JSON, or a body that could not be read before its end (`invalid_request`) |
| 404 | Unknown query vertex, or unknown node of `set_node_active` / `set_edge_enabled` (`unknown_node`); unregistered edge of `set_edge_enabled` (`unknown_edge`) |
| 409 | Mutation sent in source-managed mode (`direct_mutation_disabled`); lifecycle operation while lifecycle support is off (`topology_lifecycle_disabled`) |
| 413 | Body exceeds 1 MiB (`invalid_request`) |
| 415 | Missing/unsupported JSON content type (`invalid_request`) |
| 422 | Invalid fields/IDs (`invalid_request`), self-loop (`self_loop`, also for `set_edge_enabled` and `edge_state`), batch size (`invalid_batch_size`), or graph capacity (`node_limit_exceeded`, `edge_limit_exceeded`) |
| 503 | Graph job capacity exhausted (`busy`), worker unavailable (`unavailable`), draining (`shutting_down`) or request timed out (`request_timeout`); in source-managed mode also `uninitialized` (no baseline yet), `loading` (baseline import running) or `desynchronized` (rebuild required), for queries |

**Version headers.** Every response of an executed operation carries the
version headers (`ETag`, `X-Knotrel-Instance-Id`, `-Graph-Id`, `-Generation`,
`-State-Version`, `-Source-Position`, `-Sync-Status`), captured under the same
lock acquisition: 200, the domain errors (404, 422 `self_loop`,
`node_limit_exceeded`, `edge_limit_exceeded`) and the source-managed 503
`uninitialized`, `loading` and `desynchronized`. Refusals before execution
(400, 409, 413, 415, 422 shape errors and 503 `busy`, `unavailable`,
`shutting_down`, `request_timeout`) carry none.

Clients should branch on `code`, not human-readable message text. The message of
a 400 response is fixed (`request body is not valid JSON`) and never contains
parser internals, byte offsets or echoed input. A 422 shape error carries a
short description such as "missing field `op`" or "request body does not match
the expected shape". Unregistered paths use Axum's default 404 and wrong methods
a 405 with an `Allow` header; both have an empty body.

## Batches

`POST /v1/batch` accepts 1–1024 operations:

```json
{"operations":[
  {"op":"link","source":"1","target":"2"},
  {"op":"connected","source":"1","target":"2"},
  {"op":"cut","source":"1","target":"2"}
]}
```

```json
{"results":[
  {"result":"changed","changed":true},
  {"result":"connected","connected":true},
  {"result":"changed","changed":true}
]}
```

Results correspond one-to-one with operations. A batch returns 200 even when an
individual operation returns an error result. Processing continues after graph
errors. Earlier successes remain applied: **batches do not provide rollback**.
An invalid envelope, malformed operation or invalid batch size rejects the whole
request before any graph operation executes.

In source-managed mode, while the graph is uninitialized, loading or
desynchronized, an all-query batch is answered 200 with one error result per
operation (`uninitialized`, `loading` or `desynchronized`, the codes that
`/v1/operations` answers with 503) and the version headers; nothing executed.

One lock acquisition spans the entire batch, so other graph requests cannot
interleave with it: a batch with a mutation holds the graph lock exclusively,
and a query-only batch holds it shared, which excludes every mutation. (On a
durable graph a batch of mutations only takes the lock exclusively just to
become visible, all at once: see
[Concurrency and order](#concurrency-and-order).) Separate requests execute in lock-acquisition order, not necessarily arrival
order. A connectivity result reflects all earlier operations in that order.

Batch response headers (`ETag`, `X-Knotrel-State-Version`, `X-Knotrel-Generation`,
`X-Knotrel-Instance-Id`, etc.) are captured under the same lock acquisition and
reflect the graph's **final** coherent state after all operations in the batch
have completed. Earlier operations in the batch are not labeled individually with
intermediate revisions: continue-on-error applies each mutation in order, and only
effective mutations (`changed: true`) advance the revision.

### Revision progression arithmetic

Clients observing final revision $V_{\text{final}}$ in `X-Knotrel-State-Version`
can compute the exact revision progression directly from the `results` array:
- Total revision advance: $\Delta V = \sum_{i=0}^{N-1} [\text{results}[i].\text{result} == \text{"changed"} \land \text{results}[i].\text{changed} == \text{true}]$
- Pre-batch baseline revision: $V_{\text{start}} = V_{\text{final}} - \Delta V$
- Intermediate revision after operation $k$: $V_k = V_{\text{start}} + \sum_{i=0}^{k} [\text{results}[i].\text{result} == \text{"changed"} \land \text{results}[i].\text{changed} == \text{true}]$

Operations resulting in `changed: false` (idempotent duplicates or missing cuts),
connectivity queries (`connected`), and domain errors never advance the revision.
Lifecycle commands follow the same rule: one `changed: true` is one increment,
whatever the number of incident edges a `set_node_active` or `remove_node`
affects; `node_state` and `edge_state` never advance it.

### Mode rules

In standalone mode (`KNOTREL_MODE=standalone`), `/v1/batch` accepts arbitrary
combinations of mutations and queries. In source-managed mode
(`KNOTREL_MODE=source_managed`), direct client mutations are rejected with HTTP 409
`direct_mutation_disabled`; `/v1/batch` is permitted only if every operation is a
query (`connected`, and with lifecycle support `node_state` and `edge_state`,
which follow the same readiness rules as `connected`). This check runs before
the batch size check (see [Request validation order](#request-validation-order)).

## Node and edge lifecycle (opt-in)

Lifecycle support is available with `KNOTREL_ENGINE=compact-bfs` and, from 1.1,
with the experimental `cluster-forest`; with `ett` or `hdt` the
server refuses to start (their lifecycle support is deferred), and no engine is
substituted.

With `KNOTREL_TOPOLOGY_LIFECYCLE=true` the server keeps **registered
topology** with one flag per node (`active`) and per edge (`enabled`), and
answers connectivity over the **effective graph**: the active nodes and the
edges that are enabled and whose two endpoints are both active. Flags describe
intended state supplied by the client or source, not measured availability.
The frozen contract is [topology-lifecycle.md](topology-lifecycle.md). With the
default `false`, the server holds the plain graph as before, every response
keeps its previous shape, and the five operations below are rejected with 409
`topology_lifecycle_disabled` (validation step 5a).

| Operation | Effect | `changed: false` when | Errors, in precedence order |
| --- | --- | --- | --- |
| `set_node_active` | Sets the node flag. Incident edges and their `enabled` flags are kept. | Flag already has that value | `unknown_node` (404) |
| `set_edge_enabled` | Sets the edge flag, also while an endpoint is inactive. | Flag already has that value | `self_loop` (422); `unknown_node` (404, `source` before `target`); `unknown_edge` (404) |
| `remove_node` | Removes the node and every incident registered edge, including disabled edges and edges to inactive neighbors. | Node not registered | none |
| `node_state` | Query: `registered`, `active`. | — | none |
| `edge_state` | Query: `registered`, `enabled`, `effective`. | — | `self_loop` (422) when `source == target` |

All fields shown in the request examples above are required and no others are
allowed. An absent node or edge in `node_state` or `edge_state` is not an
error: it reports `registered: false` with `false` flags. Errors use the usual
error envelope; in a batch they are per-item results and processing
continues.

Legacy operations keep their behavior on registered topology: `add_node` of a
registered node is a no-op and does not reactivate it; `link` of a registered
edge is a no-op and does not re-enable it; `link` registers missing endpoints
active and the new edge enabled; `cut` removes the registered edge, effective
or not. Reactivating a node restores exactly its incident edges that are
enabled and whose other endpoint is active. After `remove_node`, a new
`add_node` or `link` of the same ID creates a fresh active node with no edges;
removed edges never return implicitly.

**`connected`.** Both endpoints are first checked for registration (`source`,
then `target`): an unregistered endpoint is 404 `unknown_node`, before any
flag check. Only then is the answer `true` iff a path exists in the effective
graph. An inactive endpoint gives `false`, including `connected(n, n)`; an
active registered `n` gives `connected(n, n) = true`.

**Counts and limits.** `node_count` and `edge_count` are registered counts,
whatever the flags. `GET /v1/stats` and the import response add
`active_node_count` (registered nodes whose flag is active),
`enabled_edge_count` (registered edges whose flag is enabled, effective or
not) and `effective_edge_count` (edges in the effective graph). These three
fields are present only with lifecycle support. `max_nodes`, `max_edges` and
`remaining_*` use registered counts: deactivating or disabling never frees
capacity; only `remove_node` and `cut` do.

**Revisions.** Each lifecycle command is one indivisible step under the graph
lock; no query observes a partly deactivated or partly removed node. A command
returning `changed: true` advances `state_version` by exactly one, also when
connectivity does not change (for example disabling an edge whose endpoint is
inactive). No-ops, queries and errors do not advance it. `generation` changes
only on import publication.

**Cost.** Deactivating or removing a node costs work proportional to its
registered degree, and a removal can trigger a whole-graph engine rebuild
while holding the graph lock (amortized; see
[topology-lifecycle.md, section 5](topology-lifecycle.md#5-engines-complexity-and-storage)).
None of these operations is logarithmic in general.

### Import with lifecycle flags

`POST /v1/feeder/import` accepts flags only with lifecycle support:

```json
{
  "nodes": ["201", {"node": "202", "active": false}, "900"],
  "edges": [
    {"source": "201", "target": "202"},
    {"source": "202", "target": "203", "enabled": false}
  ]
}
```

(other import fields omitted). A `nodes` entry is a node ID string (active) or
an object `{"node", "active"}` with both members required. An `edges` entry
accepts an optional `enabled` (default `true`). Edge endpoints missing from
`nodes` are registered active. The import must carry the complete registered
topology: every node and edge with its flags, including isolated nodes,
inactive nodes and disabled edges. Repeated entries must agree; a node or edge
repeated with a different flag is 422 `invalid_node` or `invalid_edge` (edges
compare as unordered pairs). Legacy payloads are unchanged and mean all
active, all enabled.

With lifecycle support off, any node object or any `enabled` member rejects
the import with 409 `topology_lifecycle_disabled`, even when the value is the
default. The check runs in the payload phase, after JSON parsing and the
`instance_id` and `graph_id` checks, before the candidate is built and before
the graph lock is requested; `knotrel_imports_total` classifies it as
`payload_rejected`.

## Concurrency and order

Every graph request, including queries and `GET /v1/stats`, takes the same
graph lock (since v0.7.0: a read-write lock). A request whose operations
are all queries (`connected`, `node_state`, `edge_state`) and `GET /v1/stats`
take it shared and can run in parallel with each other; any request with a
mutation, and every feeder and import request, takes it exclusively. The
outcome still equals some sequential order of whole requests (a batch is one
indivisible unit in that order): a query request sees no part of a concurrent
mutation, and parallel query requests do not change state. While a mutation
waits for the lock, new query requests wait behind it, so queries cannot
starve the feeder.

From 1.9, queries of a [durable graph](#durable-graphs-experimental-new-in-14)
do not wait while a write is being synced to disk. A request with only
`add_node`, `link` and `cut` operations is synced first, without holding the
lock, and takes the lock exclusively only to change the graph in memory.
Until then queries answer from the state before it, which is the last one
acknowledged as durable. Other writes of the same graph wait for their turn. A
request that mixes these operations with queries, or that uses lifecycle
commands, still holds the lock during its sync.

The order is the order of lock acquisition and is not
otherwise specified, so clients must not infer ordering between requests that
overlap in time. A request that is admitted but whose client disconnects can
still complete.

## Admission and cancellation

Each request body is limited to 1 MiB. By default, at most 32 graph jobs can be
queued or running; `KNOTREL_MAX_PENDING_JOBS` sets this limit at startup.

In source-managed mode, feeder requests are admitted on their own lanes, so
query load can never refuse them:

| Lane | Requests | Permits |
| --- | --- | --- |
| Shared | queries, stats, inspection (and every graph job in standalone mode) | `KNOTREL_MAX_PENDING_JOBS` (32) |
| Feeder data | `/v1/feeder/events`, `/v1/feeder/barrier`, `/v1/feeder/gap` | `KNOTREL_FEEDER_RESERVED_JOBS` (4) |
| Feeder control | `/v1/feeder/session`, `/v1/feeder/heartbeat` | 2 |
| Import | `/v1/feeder/import`, and in every mode the [bulk import](#bulk-import-experimental-new-in-18) | 1 |

A full lane refuses only its own requests, always with `503 busy`: a full
shared lane answers `busy` to queries while heartbeats and events are still
admitted, a full feeder data lane answers `busy` to events, barriers and gaps,
and a full feeder control lane answers `busy` to sessions and heartbeats. Only
the import lane differs: a second import while one holds the permit gets `503
import_in_progress`, before its body is read. (Before v1.0.0 the two feeder
lanes also answered `import_in_progress`; see
[compatibility](compatibility.md#3-what-compatible-means).) The total
bound on queued plus running graph jobs is the sum of the lanes. Lanes only
gate admission; admitted jobs share the same workers and graph lock. Design
and measurement: [feeder admission](integrations/feeder-admission-design.md).
Admission occurs after JSON parsing; this limit bounds graph work, not buffered
HTTP bodies (those are bounded by the connection limit times 1 MiB). Workers
run outside Tokio's async executor. `busy` means no graph operation was admitted.

### Bounded query concurrency (experimental, new in 1.2)

Lanes only decide admission. Once admitted, query batches and feeder jobs
compete for the same CPUs and the same graph lock, so a source-managed feeder
that drains a backlog while many clients query can fall behind.

**Recommended configuration.** Leave `KNOTREL_MAX_CONCURRENT_QUERIES` unset.
In v1.7.0 the feeder keeps 82.4 % of its no-load rate with 16 query clients
and 67.6 % with 64 without it, measured in 12 pairs side by side with v1.6.0
([v1.7.0 qualification](releases/v1.7.0-release-notes.md#performance-qualification));
the bound was not measured on 1.7.0. Earlier qualifications are below. The bound can reduce query throughput and add latency; if you set
it, evaluate it on your own deployment first.

`KNOTREL_MAX_CONCURRENT_QUERIES` (unset by default) bounds how many all-query
requests run at once. These are `/v1/batch` and `/v1/operations` requests whose
operations are all queries.
- Further admitted query requests keep their admission permit and wait for a
  free slot, within `KNOTREL_REQUEST_TIMEOUT_MS`. The wait is part of the
  client's latency.
- Writers, feeder jobs, stats and inspection never wait on the bound.
- Admission, the lanes and `503 busy` are unchanged.
- With metrics enabled, `knotrel_query_limiter_wait_seconds` and
  `knotrel_query_limiter_waiting` report the wait
  ([observability contract](observability-contract.md)).

**Status: experimental.** Feeder catch-up under query load (criterion Q3:
the feeder keeps at least 50 % of its no-load rate with 16 query clients and
25 % with 64), measured on Apple M3, 8 CPUs, `compact-bfs`, 100,000 nodes,
with the frozen block-Q procedure, one observation per configuration and no
interval:

| Qualification | Unset, 16 / 64 clients | `K=4`, 16 / 64 clients |
|---|---|---|
| v1.4.0 | 61.4 % / 45.9 %: Q3 PASS | 66.1 % / 44.4 %: Q3 PASS |
| v1.3.0 | 47.9 % / 43.9 %: **Q3 FAIL** at 16 clients, accepted | 53.9 % / 51.8 %: **Q3 PASS** |
| v1.2.0 | 60.2 % / 47.7 %: Q3 PASS | 48.9 % / 52.4 %: **Q3 FAIL** at 16 clients |

Both configurations sit within a few points of the 50 % line, and the
v1.3.0 report does not establish whether the change from v1.2.0 comes from the
code (the feeder path moved to `knotrel-runtime`) or from run-to-run spread.
In v1.3.0, Q1, Q2, Q4 and Q5 pass in both configurations; Q5 compares each
with v1.2.0 in the same configuration, not the two configurations with each
other. The limit is tracked in
[#87](https://github.com/knotrel/knotrel/issues/87).

The bound trades query throughput and latency for CPU and lock time left to
the feeder, and it has no effect in standalone mode or with fewer concurrent
query clients than the bound. No value other than 4 was measured; start from
about half the CPUs and measure on the target host.

Qualification results, with every class as measured:
[v1.3.0 campaign](https://knotrel.github.io/knotrel-benchmarks/campaigns/v1.3.0-qualification.html)
and [release notes](releases/v1.3.0-release-notes.md#performance-qualification);
[v1.2.0 campaign](https://knotrel.github.io/knotrel-benchmarks/campaigns/v1.2.0-qualification.html)
and [release notes](releases/v1.2.0-release-notes.md#performance-qualification).

Once admitted, a job may complete after a client disconnects. A lost response or
`unavailable` error leaves the mutation outcome uncertain. Mutations can be
retried idempotently, although `changed` may differ on retry. A retry of a batch
containing queries can observe newer state. There is no request deduplication or
exactly-once delivery guarantee.

## Lifecycle, health and shutdown

### Probes

| Route | Status | Body | Meaning |
| --- | --- | --- | --- |
| `GET /health` | 200 | `{"status":"ok"}` | Process liveness. Never takes the graph lock; stays 200 while draining. |
| `GET /ready` | 200 | `{"status":"ready"}` | Initialized and accepting graph work. In source-managed mode, requires verified synchronization barrier and active feeder lease. |
| `GET /ready` | 503 | `{"status":"starting"}` | Router built, listener not yet serving. |
| `GET /ready` | 503 | `{"status":"draining"}` | Shutdown has begun. |
| `GET /ready` | 503 | `{"status":"unavailable"}` | The graph worker failed (panic or lost task). Work is rejected with `unavailable`; restart the process. In cluster mode also while the node is stopped because etcd authentication was turned off without the rollback record (`KNOTREL_CLUSTER_ETCD_AUTH`); it becomes ready again by itself once authentication is on. |
| `GET /ready` | 503 | `{"status":"uninitialized"}` | Source-managed mode: server started, awaiting initial baseline import. |
| `GET /ready` | 503 | `{"status":"loading"}` | Source-managed mode: initial baseline candidate is being parsed/constructed off-lock. |
| `GET /ready` | 503 | `{"status":"catching_up"}` | Source-managed mode: baseline or replacement image published; streaming updates toward barrier. |
| `GET /ready` | 503 | `{"status":"stale"}` | Source-managed mode: feeder lease expired against host monotonic clock without heartbeat. |
| `GET /ready` | 503 | `{"status":"desynchronized"}` | Source-managed mode: unrepairable source gap, conflicting duplicate, predecessor mismatch, or source epoch reset. |
| `GET /ready/cluster` | 200 or 503 | `{"status":"ready","reasons":[]}` | Experimental, new in 1.8: whether this node serves its graphs. In cluster mode it adds the cluster's conditions to `/ready`; otherwise it answers as `/ready`. See [cluster readiness](#cluster-readiness-cluster-mode-experimental). |

#### Readiness evaluation precedence

Readiness enforces a strict evaluation precedence (seven not-ready levels, then ready):
1. **Permanent worker failure:** `503 unavailable` (worker panic or aborted task); in cluster mode also while etcd authentication is unexpectedly off, until it is on again.
2. **Draining:** `503 draining` (SIGINT/SIGTERM received, shutdown in progress).
3. **Starting:** `503 starting` (router constructed, listener not yet serving).
4. **Uninitialized / Loading:** `503 uninitialized` or `503 loading` (no published graph image).
5. **Desynchronized:** `503 desynchronized` (irrecoverable stream divergence; requires full rebuild).
6. **Expired lease / Stale:** `503 stale` (feeder lease expired; evaluated lock-free against monotonic clock).
7. **Catching up:** `503 catching_up` (graph image published; awaiting verification barrier $B$).
8. **Ready:** `200 ready` (feeder lease active, barrier verified, no gaps or worker failures).

`/ready` carries `Cache-Control: no-store`, does not take the graph lock or an admission permit,
and is not a capacity check (a full job queue still reports ready; clients see `busy`). In source-managed
mode, `/ready` inspects the monotonic lease deadline lock-free; if the deadline has elapsed, it lazily
records `Stale` and reports 503 without blocking on slow graph workers. In the standalone executable
`starting` lasts only until the listener is serving, so external probes normally see connection refused
rather than `starting` before readiness. Embedded routers created with `router(...)` or
`router_with_config(...)` in standalone mode are initially ready; however, they can transition to 503
`unavailable` if a graph worker fails or panics. `router_with_lifecycle(config, lifecycle)` exposes all
lifecycle phases, and `serve(...)` drives them: `starting` before `serve` marks the lifecycle ready,
then the states above, and `503 draining` from the moment the drain begins, whatever the
synchronization status, while `GET`/`HEAD` on `/health`, `/ready` and `/ready/cluster` (and on
`/metrics` when enabled) stay answerable and every other request, including another method on those paths, gets
`503 shutting_down` with `Connection: close`. This behavior is stable
([stability.md](stability.md)).

### Metrics (opt-in)

`GET /metrics` exists only when `KNOTREL_METRICS_ENABLED=true` (embedded:
`ServerConfig::with_metrics_enabled(true)`); otherwise the route is not
registered and returns 404 like any unknown path. It is served on the same
listener and has the same trust model as every other route: **no
authentication**. It returns 200 with
`Content-Type: text/plain; version=0.0.4; charset=utf-8` and
`Cache-Control: no-store`.

**Measured cost.** In the v1.0.0 qualification (B4 `metrics-ops`,
compact-bfs, sparse graph of 10,000 nodes), in the measured configuration,
enabling metrics increased the time of batch operations by 5.4%; the
confidence interval, [+1.5%, +6.6%] (a 96.14% order-statistic interval of 12
paired runs), crosses the 6% budget, with upper bound +6.6%. Outcome
INCONCLUSIVE. This is a measurement on one host, not a guaranteed bound.

Like the probes, a scrape takes no graph lock and no admission or import
permit; it does use synchronization internal to the metrics registry and
reads each admission lane's available permits (one atomic load per lane). It is answered during saturation, after a worker failure and while
draining (with `Connection: close`). It exposes HTTP request counts and
server-side durations by route template, held admission permits and the
permit limit per admission lane (`lane` label: `shared`, and in
source-managed mode `feeder_data`, `feeder_control` and `import`), the
unavailable flag, the state `/ready` would report, and build
information. Names, labels, exact semantics and the series bound are
specified in the [observability contract](observability-contract.md#7-first-m62-slice-released-in-v040).
An HTTP `503 request_timeout` or a cancelled request in these metrics never
means the graph job finished or did not run; see
[admission and cancellation](#admission-and-cancellation).

Two further counters are recorded where the decision is made, not derived
from response codes ([contract section 8](observability-contract.md#8-second-m62-increment-rejection-and-uncertain-outcomes-released-in-v040)):

- `knotrel_requests_rejected_total{reason,lane}`: requests refused before any
  graph job or import ran for them: `busy` (admission permits of the
  request's lane exhausted, all answered `503 busy`, including feeder session,
  heartbeat, events, gap and barrier calls; `lane` names the lane),
  `import_capacity` (`503 import_in_progress`, `lane="import"`), `shutting_down` (every
  non-probe request refused while draining, including `/v1/info` and
  unmatched routes that would not create a graph job) or `unavailable`
  (both `lane="none"`), or `tenant_quota` (new in 1.4, `lane="none"`: a job
  on a [per-graph route](#per-graph-data-routes-experimental-new-in-14)
  refused because its tenant has its `KNOTREL_TENANT_MAX_PENDING_JOBS` of
  pending jobs, answered `503 busy`; no graph or tenant label). Validation,
  domain, feeder-protocol and partial batch or event failures are not
  counted.
- `knotrel_requests_outcome_uncertain_total{cause}`: observations that
  an admitted state-changing job may have taken effect without its caller
  learning the result: `request_timeout`, `cancelled` or `worker_panic`.
  The unit is an observation, not a request. A request that times out and
  whose worker later panics adds two. Read-only requests (`/v1/stats`,
  `connected`-only lists) are not counted.

`knotrel_graph_nodes` and `knotrel_graph_edges` report the live graph's
size without taking the graph lock or an admission permit, unlike
`/v1/stats` ([contract section 10](observability-contract.md#10-third-m62-increment-graph-node-and-edge-gauges-released-in-v040)).
With lifecycle support they are registered counts, and
`knotrel_graph_active_nodes`, `knotrel_graph_enabled_edges` and
`knotrel_graph_effective_edges` are published with them at the same
boundaries; these three gauges exist only with lifecycle support
([contract section 19](observability-contract.md#19-m10-node-and-edge-lifecycle-metrics)).
The worker publishes them under the graph lock when a state-changing job's
graph work returns or an import is published, so they keep the previous
values while a batch, event request or import is in flight. They always hold
the last published values: a worker panic before publication leaves the
previous counts, and a panic after it does not roll them back, so after a
worker failure they do not guarantee the service's current graph state.
They are two independent samples, not a coherent pair.

`knotrel_graph_job_queue_seconds`, `knotrel_graph_lock_wait_seconds` and
`knotrel_graph_job_execution_seconds` split worker time by `kind`
(`operation`, `batch`, `stats`, `feeder_session`, `feeder_heartbeat`,
`feeder_events`, `feeder_gap`, `feeder_barrier`, `import_publish`; only the
first three in standalone mode)
([contract section 11](observability-contract.md#11-fourth-m62-increment-graph-job-queue-lock-wait-and-execution-histograms-released-in-v040)).
They cover:
- **queue:** submission to the blocking pool until the worker starts;
- **lock wait:** the worker's wait for the graph lock (for a write on a
  durable graph, from 1.8, also its wait for the group that commits it, and
  from 1.9 also the sync to disk when that runs without the lock);
- **execution:** the time it holds the lock.

Workers record them even after the caller timed out or was cancelled.
Requests rejected before admission produce no timing observations. An
admitted worker records each phase it reaches, including when it later
rejects an import or other work.
They exclude HTTP parsing and serialization and, for imports, the body read,
parsing and candidate construction, so they do not add up to HTTP latency.

`knotrel_graph_operations_total{op,outcome}` counts each operation from
`/v1/operations` and each `/v1/batch` entry once, when the worker has
applied it. `op` is `add_node`, `link`, `cut` or `connected`, and with
lifecycle support also `set_node_active`, `set_edge_enabled`, `remove_node`,
`node_state` and `edge_state`. `outcome` is `changed`, `unchanged` or `error`
for mutations, `true`, `false` or `error` for `connected`, and `registered`,
`unregistered` or `error` for `node_state` and `edge_state`. Series exist only
for operations the mode can execute (no mutations in source-managed mode). A
batch counts every entry, including entries after a domain error.
`knotrel_feeder_events_total{result}` (source-managed mode only) counts each
event the event loop evaluates:
- `changed`: applied and changed the graph;
- `unchanged`: an applied no-op mutation or `progress` event;
- `duplicate`: an exact retained duplicate;
- `rejected`: the event at which the request stopped.

Events after a rejected event are not counted.

Both counters count nothing for:
- requests refused before evaluation, such as a malformed or empty body,
  admission rejection, `direct_mutation_disabled`, the source-managed
  `uninitialized`, `loading` and `desynchronized` gate for operations, and
  event-request checks such as `stale_generation` that run before any event;
- gap, barrier and import calls.

Feeder events never count as operations. Workers count outcomes even after
the caller timed out or was cancelled. A worker panic keeps the outcomes
already counted and adds none for the interrupted item
([contract section 12](observability-contract.md#12-fifth-m62-increment-graph-operation-and-feeder-event-outcome-counters-released-in-v040)).

`knotrel_feeder_rejections_total{code}` (source-managed mode only) counts
each session, heartbeat, events, gap or barrier request the service rejects,
once, under the underlying error code. A partial event failure counts its
underlying code, not `partial_failure`, and any graph-domain event error
counts as `event_failed`. A lifecycle event refused because lifecycle
support is off counts as `topology_lifecycle_disabled`. The counter unit is a
request, unlike
`knotrel_feeder_events_total{result="rejected"}`, which counts events. It
does not count admission refusals (including the `503 busy` returned when a
feeder lane is exhausted), timeouts, cancellations,
panics, refusals by the HTTP layer before the service is called (mode,
instance ID, graph ID, malformed JSON) or imports.

`knotrel_desynchronizations_total{cause}` (source-managed mode only) counts
each transition into `desynchronized`: `gap_declared`,
`source_epoch_mismatch`, `source_predecessor_mismatch` or
`conflicting_duplicate`. Requests on an already desynchronized graph,
including a repeated gap, add none. Out-of-order sequences and unverifiable
duplicates are rejected without a transition. Neither counter resets on
graph replacement, and workers count even after the caller timed out or was
cancelled
([contract section 13](observability-contract.md#13-sixth-m62-increment-feeder-rejection-and-desynchronization-counters-released-in-v040)).

`knotrel_feeder_lease_remaining_seconds` (source-managed mode only) is the
current feeder lease deadline minus the server's monotonic clock, computed at
scrape in whole milliseconds. It is positive while the lease is valid, `0`
throughout the deadline millisecond (feeder calls may already fail with
`lease_expired`, while `/ready` still reports the lease as live) and negative
from the next millisecond, when every check, including `/ready`, reports it
expired. Scraping never renews the lease. The series is absent until
the first successful session registration; heartbeats and takeovers move the
deadline, imports do not.

`knotrel_feeder_last_applied_age_seconds` (source-managed mode only) is the
monotonic time since the last applied non-duplicate event (including no-op
mutations and `progress`) or published import. Duplicates, rejected events
and imports, gaps, barriers, sessions, heartbeats and queries do not reset
it; a partial failure keeps the time of its last applied prefix event. It is
absent before the first application. It measures inactivity, **not source
lag**: an idle source legitimately makes it large, and only `/ready` reports
synchronization. Both gauges are sampled independently of each other and of
the other gauges
([contract section 14](observability-contract.md#14-seventh-m62-increment-feeder-lease-remaining-and-last-applied-age-released-in-v040)).

`knotrel_import_in_progress` (source-managed mode only) is `1` while an import
holds the single import permit (body read, worker queue, preparation and
publication, also after its caller has gone) and `0` otherwise.
`knotrel_imports_total{result}` counts each import that obtained the permit
once, by the phase it reached: `published`; `payload_rejected` (failed body
read, malformed or invalid payload, request identity, graph limits);
`publication_rejected` (anything after the graph-lock request: unavailable,
session or lease fencing, import mode, `If-Match`, generation exhaustion); or
`worker_failed` (a panic before publication); or `abandoned` (ownership ended
before the worker started: the caller abandoned the body read, or the worker
closure was dropped without running). An import that publishes after its
caller timed out counts as `published`, never `abandoned`. Imports refused
before the permit, including
`503 import_in_progress`, are not imports.
`knotrel_import_duration_seconds{phase}` times the disjoint `receive` (permit
acquired to body read returned), `prepare` (worker parse and candidate build)
and `publish` (graph-lock request to the end of the worker) phases
([contract section 15](observability-contract.md#15-eighth-m62-increment-import-gauge-results-and-phase-durations-released-in-v040)).
`knotrel_catchup_duration_seconds{kind}` (`initial` for `create_only`,
`replacement` for `replace`) times completed catch-up intervals from import
publication to the first `synchronized` barrier in that generation
([contract section 16](observability-contract.md#16-ninth-m62-increment-catch-up-duration-released-in-v040)).

### Graceful shutdown

On the first SIGINT or SIGTERM (Unix; Ctrl-C elsewhere) the server:

1. switches `/ready` to 503 `draining`;
2. keeps accepting connections only so it can answer them: any request other
   than a `GET` or `HEAD` on `/health`, `/ready` or (when enabled) `/metrics`
   is rejected with 503 and
   `{"result":"error","code":"shutting_down",...}`, and every response carries
   `Connection: close`;
3. closes idle keep-alive connections and connections still reading request
   headers, and lets requests that were already admitted (being received or
   running) finish and answer normally, with `Connection: close`;
4. exits once every connection and every outstanding graph worker job has
   finished, or after `KNOTREL_SHUTDOWN_TIMEOUT_MS`, whichever comes first.
   `serve()` aborts open network connection tasks at the deadline, but cannot
   forcibly terminate running `spawn_blocking` graph workers. In the standalone
   executable, the process exits with status 2 (terminating the process and any
   lingering workers). Embedded callers of `serve()` receive
   `ShutdownOutcome::DeadlineExceeded` and must handle outstanding worker
   tasks explicitly.

A rejection with `shutting_down` means the request was not admitted and no graph
change occurred, so it is safe to retry elsewhere. A second signal forces
immediate exit.

| Exit status | Meaning |
| --- | --- |
| 0 | Drained completely |
| 1 | Invalid configuration or the listener could not be bound |
| 2 | Drain deadline exceeded. The standalone process terminates with status 2; embedded callers receive `DeadlineExceeded` and must account for lingering background workers |
| 130 | Second signal received during the drain |

### Timeouts and connection bound

- **Header read / idle.** `KNOTREL_HEADER_READ_TIMEOUT_MS` bounds the time
  allowed to receive a complete request head, including the wait for the next
  request on a keep-alive connection. A silent, slow-header or idle connection
  is closed. There is no separate idle setting.
- **Request.** `KNOTREL_REQUEST_TIMEOUT_MS` bounds body receipt plus handling,
  on every route except the [bulk import](#bulk-import-experimental-new-in-18).
  When exceeded the client gets 503 `request_timeout` with `Connection: close`.
  Cancelling the handler does not cancel a graph job that was already handed to
  a worker, so **the outcome of a timed-out mutation is unknown**. Reading the
  graph afterwards or retrying does not immediately resolve it if the mutation
  worker is still queued or active: a subsequent read can race with the still-running
  mutation.
- **Connections.** At most `KNOTREL_MAX_CONNECTIONS` are served concurrently. An
  extra connection receives a static 503 `too_many_connections` and is closed;
  this write is best effort and a client may instead see a reset. Capacity is
  reclaimed as connections close.
- **Not provided.** Write timeouts and slow-reader protection, per-request CPU or
  memory limits, and a deadline on an admitted graph traversal. A drain whose
  graph job outlasts the shutdown timeout ends with exit status 2.

## Error codes

Every error body is `{"result":"error","code":...,"message":...}` (a feeder
partial failure adds the frontier fields). Clients branch on `code`, never on
`message`, and treat an unknown code as an error of its status class. Every
code, its status and where it comes from (the same table is in the
`ErrorCode` schema of [openapi.yaml](openapi.yaml)):

| Code | Status | Where |
| --- | --- | --- |
| `authority_mismatch` | 409 | session, heartbeat, import, events, gap, barrier: the graph is a `knotrel/wal` graph, which takes no feeder (new in 1.4) |
| `backup_corrupt` | 422 | backups: a backup file is missing, truncated, altered or undecodable; nothing was written (experimental, new in 1.4) |
| `backup_exists` | 409 | `POST /v1/graphs/{graph_id}/backups`: a set with this `backup_id` exists (experimental, new in 1.4) |
| `backup_in_progress` | 409 | `POST /v1/graphs/{graph_id}/backups`: another backup of this graph runs (experimental, new in 1.4); bulk import: a backup, replace or import of this graph runs (new in 1.8) |
| `backup_incomplete` | 409 | backups: the set has no manifest and is not a backup (experimental, new in 1.4) |
| `backup_not_found` | 404 | backups: no backup with this ID visible to the caller's tenant (experimental, new in 1.4) |
| `backup_unsupported` | 409 | backups: a graph kind that cannot be backed up or restored, or a set over a server limit (experimental, new in 1.4) |
| `backup_unsupported_version` | 409 | backups: a backup written by a newer Knotrel release, or holding a file of a format version this server does not read (experimental, new in 1.4) |
| `backups_disabled` | 409 | backup routes: no `KNOTREL_BACKUP_DIR` (experimental, new in 1.4) |
| `barrier_not_reached` | 409 | barrier: `barrier_delivery_sequence` ahead of the applied sequence |
| `barrier_position_mismatch` | 409 | barrier: equal sequence, different `barrier_source_position` (when supplied) |
| `busy` | 503 | the request's admission lane is exhausted: operations, batch, stats, inspection (shared lane); session, heartbeat (feeder control lane); events, barrier, gap (feeder data lane); on the [per-graph routes](#per-graph-data-routes-experimental-new-in-14) also the tenant's `KNOTREL_TENANT_MAX_PENDING_JOBS` quota |
| `conflicting_duplicate` | 409 | events: retained sequence with a different `event_id` or payload, or a retained `event_id` reused; desynchronizes |
| `desynchronized` | 503 | operations in source-managed mode while the graph is desynchronized; in a batch, every item of a 200 |
| `direct_mutation_disabled` | 409 | operations, batch: a mutation in source-managed mode (per-graph routes: in a `source_managed` graph) |
| `durability_failed` | 503 | operations, batch on a `knotrel/wal` graph: the log could not be synced; the write is not acknowledged and the graph fails (new in 1.4); bulk import: the disk failed while the files were being exchanged, the outcome is unknown and the graph fails (new in 1.8) |
| `edge_limit_exceeded` | 422 | operations, batch items, events, import, bulk import |
| `event_failed` | 422 | events: top-level `code` of a multi-event partial failure caused by a graph-domain error; the domain code is in `error.code` |
| `fenced_feeder_session` | 409 | session (older epoch), heartbeat, import, events, gap, barrier |
| `forbidden` | 403 | every route, only with `KNOTREL_AUTH` other than `none`: the principal lacks the route's role ([authentication](#authentication-opt-in)) |
| `generation_exhausted` | 409 | import: the generation counter cannot advance |
| `graph_already_initialized` | 409 | import: `create_only` on an initialized graph; bulk import: the graph was written before (new in 1.8) |
| `graph_desynchronized` | 409 | events, barrier, snapshots: the graph is desynchronized |
| `graph_id_taken` | 409 | restore with `keep_graph_id`: a catalogued graph holds the backup's `GraphId` (experimental, new in 1.4) |
| `graph_load_failed` | 503 | per-graph routes, only with `KNOTREL_MEMORY_BUDGET` and `KNOTREL_DATA_DIR`: loading the unloaded `bounded` graph from its files failed; it stays unloaded, the next request tries again, other graphs are unaffected (experimental, new in 1.4) |
| `graph_not_found` | 404 | [graph resources](#graph-resources-experimental-new-in-13) and per-graph routes: no graph with this ID visible to the caller's tenant (another tenant's, deleting, unknown or malformed; experimental) |
| `graph_quota_exceeded` | 409 | `POST /v1/graphs`: the tenant's `KNOTREL_TENANT_MAX_GRAPHS`, or for a persisted graph the server's `KNOTREL_MAX_GRAPHS`, is reached (experimental); in cluster mode also the tenant's `KNOTREL_CLUSTER_TENANT_MAX_GRAPHS` in the whole cluster (new in 1.5) |
| `graph_too_large` | 409 | `POST /v1/graphs`, import, bulk import, only with `KNOTREL_MEMORY_BUDGET`: the new graph's bytes alone exceed its graph, tenant or global [memory budget](#memory-budgets-and-residency-experimental-new-in-14); nothing is changed (experimental, new in 1.4) |
| `graph_unavailable` | 409 | [per-graph routes](#per-graph-data-routes-experimental-new-in-14): the created graph has failed and refuses all work until deleted (experimental, new in 1.4) |
| `graph_uninitialized` | 409 | events, gap, barrier, snapshots: no baseline imported |
| `idempotency_key_reused` | 422 | `POST /v1/graphs`: the `Idempotency-Key` was used with a different body (experimental); operations, batch on a `durable` graph: the key was committed with a different request (experimental, new in 1.4) |
| `idempotency_window_full` | 409 | `POST /v1/graphs` of a persisted graph: the tenant already has 256 creation keys within their 24 hours (experimental, new in 1.4) |
| `import_in_progress` | 503 | import, bulk import: another import of either kind holds the import permit (before the body is read) |
| `import_stalled` | 408 | bulk import: no part of the body arrived for `KNOTREL_IMPORT_STALL_TIMEOUT_MS`; nothing changed (experimental, new in 1.8) |
| `inspection_disabled` | 409 | inspection routes, inspection off (experimental) |
| `inspection_unsupported` | 409 | `GET /v1/nodes/{node}/edges`, `GET /v1/edges` on an engine without adjacency (experimental) |
| `invalid_batch_size` | 422 | batch: not 1–1024 operations |
| `invalid_cursor` | 422 | inspection: the cursor names an unregistered node; `GET /v1/graphs`: a malformed `after` (experimental) |
| `invalid_edge` | 422 | events, import: an edge the graph refuses for a reason other than a self-loop or a limit; with lifecycle support, a conflicting duplicate edge in an import |
| `invalid_graph_id` | 400 | import, events, gap, barrier: `graph_id` other than `default` |
| `invalid_instance_id` | 400 | every feeder route: `X-Knotrel-Instance-Id` missing or not a valid header value |
| `invalid_lease_duration` | 400 | session: `lease_duration_ms` outside 1000–60000 |
| `invalid_node` | 422 | events, import: a node the graph refuses for a reason other than a limit; with lifecycle support, a conflicting duplicate node in an import |
| `invalid_request` | 400, 413, 415, 422 | every JSON route: malformed JSON or a body that could not be read before its end, such as a client abort or malformed chunked encoding (400), body over 1 MiB on routes other than import (413), wrong `Content-Type` (415), shape, ID or bound violations (422); inspection and graph resource query errors (422); bulk import: an unreadable body (400), wrong `Content-Type` (415), a malformed or inconsistent line (422) |
| `lease_expired` | 409 | import, events, gap, barrier: the feeder lease expired |
| `loading` | 503 | operations in source-managed mode while a baseline loads; in a batch, every item of a 200 |
| `memory_budget_exceeded` | 409 | operations, batch, events, `POST /v1/graphs`, import, bulk import, only with `KNOTREL_MEMORY_BUDGET`: the graph's or the tenant's [memory budget](#memory-budgets-and-residency-experimental-new-in-14) has no room for the growth, or is already exceeded; nothing is applied, reads are still served (experimental, new in 1.4) |
| `memory_busy` | 503 | operations, batch, events, `POST /v1/graphs`, import, bulk import, only with `KNOTREL_MEMORY_BUDGET`: only the global [memory budget](#memory-budgets-and-residency-experimental-new-in-14) has no room now; nothing is applied; sent with `Retry-After` (experimental, new in 1.4) |
| `mode_conflict` | 409 | every feeder route in standalone mode; bulk import: the graph is not durable (new in 1.8); `PATCH /v1/graphs/{graph_id}` and `POST /v1/graphs` with `replication`: the graph is not durable (new in 1.9) |
| `node_limit_exceeded` | 422 | operations, batch items, events, import, bulk import |
| `nothing_to_back_up` | 409 | `POST /v1/graphs/{graph_id}/backups`: the graph has no published snapshot (experimental, new in 1.4) |
| `out_of_order_sequence` | 409 | events: delivery sequence gap; carries `expected_sequence` |
| `payload_too_large` | 413 | import: body over `KNOTREL_MAX_IMPORT_BODY_BYTES`, declared by `Content-Length` or received; never another body read failure |
| `persistence_unavailable` | 409 | `POST /v1/graphs`: persistence `snapshot`, or `mode: durable`, without `KNOTREL_DATA_DIR` (experimental, new in 1.4) |
| `precondition_failed` | 412 | import `replace`: missing or mismatching `If-Match`, or no initialized graph; `PATCH`/`DELETE /v1/graphs/{graph_id}`: mismatching `If-Match` |
| `rate_limited` | 429 | every route except probes, metrics and feeder routes, only with `KNOTREL_RATE_LIMIT`: the identity's budget is spent, or the identity table is full; sent with `Retry-After` ([rate limits](#rate-limits)) |
| `replication_unsupported` | 409 | `PATCH /v1/graphs/{graph_id}` and `POST /v1/graphs` with `replication`: the server is not in cluster mode, or its cluster cannot replicate a graph; nothing was changed (experimental, new in 1.9) |
| `request_timeout` | 503 | any route except the bulk import: `KNOTREL_REQUEST_TIMEOUT_MS` exceeded; a state-changing outcome is unknown |
| `self_loop` | 422 | operations, batch items, events, import, bulk import |
| `sequence_exhausted` | 409 | events: the delivery sequence cannot advance |
| `session_required` | 409 | heartbeat, import, events, gap, barrier: no registered session |
| `shutting_down` | 503 | every request except `GET`/`HEAD` on `/health`, `/ready` and `/metrics`, while draining (also unknown routes and other methods on those paths) |
| `snapshot_failed` | 503 | snapshots: encoding or the snapshot store failed (disk full, permissions); earlier snapshots and the graph are unchanged (experimental) |
| `snapshot_in_progress` | 409 | snapshots: another snapshot is being taken (experimental); bulk import: a checkpoint of this graph is being published (new in 1.8) |
| `snapshots_disabled` | 409 | snapshots: no `KNOTREL_SNAPSHOT_DIR` or `KNOTREL_DATA_DIR`, or a created graph whose persistence is not `snapshot` (experimental) |
| `source_epoch_mismatch` | 409 | events: different `source_epoch`; desynchronizes |
| `source_mismatch` | 409 | events: different `source_id` |
| `source_predecessor_mismatch` | 409 | events: `prev_delivery_sequence` or `prev_source_position` does not match; desynchronizes |
| `stale_generation` | 409 | events, gap, barrier: `generation` is not the current one |
| `stale_instance_id` | 409 | every feeder route: header or body `instance_id` of another process instance |
| `superseded_barrier` | 409 | barrier: `barrier_delivery_sequence` behind the applied sequence |
| `too_many_connections` | 503 | no route: written by the accept loop to a connection beyond `KNOTREL_MAX_CONNECTIONS`, before any request is read |
| `topology_lifecycle_disabled` | 409 | operations, batch, events, import: a lifecycle operation, event or flag without lifecycle support |
| `unauthenticated` | 401 | every route, only with `KNOTREL_AUTH` other than `none`: missing or invalid identity, or a peer outside `KNOTREL_AUTH_TRUSTED_PEERS`; sent with `WWW-Authenticate: KnotrelGateway realm="knotrel"` |
| `unavailable` | 503 | every default-graph route: the graph worker failed (restart required); `POST /v1/graphs`: no identifier could be generated |
| `uninitialized` | 503 | operations in source-managed mode before a baseline; in a batch, every item of a 200 |
| `unknown_edge` | 404, 422 | operations: `set_edge_enabled` on an unregistered edge (404); the same as a batch item; lifecycle events (422) |
| `unknown_node` | 404, 422 | operations: unknown query vertex or lifecycle node (404); the same as a batch item; inspection `GET /v1/nodes/{node}` and `/edges` (404); lifecycle events (422) |
| `unverifiable_duplicate` | 409 | events: a retry of a sequence older than the deduplication window |

Codes produced only in [cluster mode](#cluster-mode-experimental-new-in-15) (experimental, new in 1.5; the same list follows the table in the `ErrorCode` schema). A node without cluster mode never sends them:

- `adoption_not_assigned` (409): new in 1.8, only on control-plane layout 2: `POST /v1/cluster/graphs/{graph_id}/adopt`: the operator has not assigned the adoption to the receiving node yet ([ADR 0047](architecture/0047-operator-records-by-epoch.md)); assign it with the operator tool, then send the request again; nothing was changed
- `adoption_refused` (409): `POST /v1/cluster/graphs/{graph_id}/adopt`: the receiving node's copy cannot be adopted; the message says why ([cluster administration](#cluster-administration-cluster-mode-experimental))
- `cluster_node_not_found` (404): `POST` and `DELETE /v1/cluster/nodes/{node}/drain`: no such node is registered, or the identifier is malformed
- `cluster_unavailable` (503): the routes under `/v1/cluster/`: the cluster catalog cannot be read or written now; nothing was changed ([cluster administration](#cluster-administration-cluster-mode-experimental))
- `commit_unconfirmed` (503): routes of a created graph that write: the owner lost its lease after applying the change and before the answer; the outcome is unknown
- `copy_corrupt` (422): new in 1.9: `POST /v1/cluster/copies/{graph_id}/release`: the copy does not verify; nothing was created
- `graph_moving` (503): routes of a created graph: the graph is in the write cutover of a planned move (writes, imports, events, gaps, `replace`, `DELETE`); sent with `Retry-After`; nothing applied
- `graph_not_owned` (421): `POST /v1/graphs` and the owner-only routes of a created graph, and on [control-plane layout 2](cluster-deployment.md#control-plane-layout-2) (new in 1.8) also `PATCH` and `DELETE /v1/graphs/{graph_id}`: another node owns the graph; the body adds `owner`; nothing applied
- `graph_owner_unavailable` (503): graph resource routes and routes of a created graph: no node can serve the graph now, or this node has lost its lease or cannot read the cluster catalog; nothing applied by this node
- `graph_replicated` (409): new in 1.9: `import` and `replace` of a graph with replicas; nothing was changed ([replicating a graph](#replicating-a-graph-cluster-mode-experimental-new-in-19))
- `move_refused` (409): `POST` and `DELETE /v1/cluster/graphs/{graph_id}/move`: the move or its withdrawal is refused; the message says why ([cluster administration](#cluster-administration-cluster-mode-experimental))
- `promotion_not_assigned` (409): new in 1.9: `POST /v1/cluster/graphs/{graph_id}/promote`: the operator has not assigned the promotion to the receiving node; assign it with the operator tool, then send the request again; nothing was changed
- `promotion_refused` (409): new in 1.9: `POST /v1/cluster/graphs/{graph_id}/promote`: the replica cannot be made the owner; the message says why, and nothing was changed ([making a replica the owner](#making-a-replica-the-owner))
- `release_refused` (409): new in 1.9: `POST /v1/cluster/copies/{graph_id}/release`: the copy is `foreign`, or this server's settings cannot open it; the message says why, and nothing was created
- `replication_lagging` (503): new in 1.9: writes of a graph replicated at level `leader`: its replicas are too far behind; sent with `Retry-After`; nothing applied.
- `replication_no_placement` (409): new in 1.9: `PATCH /v1/graphs/{graph_id}` and `POST /v1/graphs` with `replication`: the replicas have no place: too few other nodes have room, or their zones are not different when they must be; nothing was changed
- `replication_requires_mutual_tls` (409): new in 1.9: `PATCH /v1/graphs/{graph_id}` and `POST /v1/graphs` with `replication`: the graph's owner runs without `KNOTREL_CLUSTER_INTERNAL_TLS=mutual`; nothing was changed
- `replication_unavailable` (503): new in 1.9: too few nodes of a replicated graph are in sync; nothing applied.
- `wrong_node` (421): new in 1.8, only on [control-plane layout 2](cluster-deployment.md#control-plane-layout-2): `POST` and `DELETE /v1/cluster/nodes/{node}/drain` sent to another node than `{node}`, `POST /v1/cluster/graphs/{graph_id}/move` sent to another node than the graph's owner, and `DELETE /v1/cluster/graphs/{graph_id}/move` sent to another node than the move's destination: only that node may make the change, which the message names; nothing applied

In a batch, per-operation errors appear in the `results` of a 200, without a
status of their own. Besides the codes above, unregistered paths get 404 and
wrong methods 405 with an `Allow` header, both with an empty body (503
`shutting_down` instead while draining), and a `/metrics` encoding failure
gets an empty 500. Request and response schemas of every route, including the
feeder session, heartbeat and import, are in [openapi.yaml](openapi.yaml);
their protocol semantics are in the
[integration contract](integration-contract.md).

## Startup configuration and engine selection

The standalone executable reads a single configuration snapshot before opening
its listener. There is no file loader or runtime reload in this version.

| Variable | Accepted value | Default |
| --- | --- | --- |
| `KNOTREL_ADDR` | IP socket address, such as `127.0.0.1:8080` or `[::1]:8080`; non-loopback requires `KNOTREL_ALLOW_NON_LOOPBACK=true` | `127.0.0.1:8080` |
| `KNOTREL_ALLOW_NON_LOOPBACK` | Exactly `true` or `false` | `false` |
| `KNOTREL_ENGINE` | Exactly `compact-bfs`, `ett`, `hdt` or `cluster-forest` (new in 1.1) | `compact-bfs` |
| `KNOTREL_MODE` | Exactly `standalone`, `source_managed`, `source-managed` or `durable`; `source-managed` is an accepted, stable alternative spelling of `source_managed`. `durable` (experimental, new in 1.4, [ADR 0019](architecture/0019-durable-writes.md)) makes the default graph a [durable graph](#durable-graphs-experimental-new-in-14) in `graphs/default/` of `KNOTREL_DATA_DIR`, which it requires; the server otherwise runs as in standalone mode (`/v1/info` reports no `mode`, and created graphs default to `standalone`) | `standalone` |
| `KNOTREL_MAX_IMPORT_BODY_BYTES` | ASCII decimal integer from 1 through 536870912 (512 MiB) | `67108864` (64 MiB) |
| `KNOTREL_DEDUP_WINDOW_SIZE` | ASCII decimal integer from 1 through 1000000 | `10000` |
| `KNOTREL_METRICS_ENABLED` | Exactly `true` or `false`; `true` serves [`GET /metrics`](#metrics-opt-in) | `false` |
| `KNOTREL_TOPOLOGY_LIFECYCLE` | Exactly `true` or `false`; `true` enables [node and edge lifecycle](#node-and-edge-lifecycle-opt-in) support and requires `KNOTREL_ENGINE=compact-bfs` or `cluster-forest` (with `ett` or `hdt` startup fails before binding; their lifecycle support is deferred) | `false` |
| `KNOTREL_INSPECTION` | Exactly `true` or `false`; `true` enables the read-only [inspection routes](#inspection-opt-in) and keeps an ordered node index | `false` |
| `KNOTREL_MAX_PENDING_JOBS` | ASCII decimal integer from 1 through Tokio's `Semaphore::MAX_PERMITS` | `32` |
| `KNOTREL_FEEDER_RESERVED_JOBS` | ASCII decimal integer from 1 through 64; admission permits for feeder events, barriers and gaps, used in source-managed mode only | `4` |
| `KNOTREL_MAX_CONCURRENT_QUERIES` | Experimental (B2, new in 1.2). ASCII decimal integer from 1 through `KNOTREL_MAX_PENDING_JOBS`. When set, at most that many all-query requests (`/v1/batch` or `/v1/operations` whose operations are all queries) run at once; further admitted query requests wait, keeping their admission permit, until one ends, within `KNOTREL_REQUEST_TIMEOUT_MS`. Writers, feeder jobs, stats and inspection never wait on it. Admission and `503 busy` are unchanged. It trades query throughput and latency for CPU and lock time left to the feeder. Unset is recommended: in the v1.4.0 qualification, on 8 CPUs, feeder catch-up under query load (Q3) passed unset. Status, use case and costs: [bounded query concurrency](#bounded-query-concurrency-experimental-new-in-12); [design](design/b2-bounded-query-concurrency.md) | unset (no bound) |
| `KNOTREL_AUTH` | Experimental (new in 1.3). Exactly `none`, `gateway-identity` or `client-certificate`. `gateway-identity` authenticates every request from gateway-set identity headers ([authentication](#authentication-opt-in)); `client-certificate` (new in 1.9) from the [certificate of the client](#client-certificates). It does not relax the loopback rule of `KNOTREL_ADDR` | `none` |
| `KNOTREL_AUTH_TRUSTED_PEERS` | Experimental (new in 1.3). Comma-separated IP addresses or CIDR ranges (such as `10.0.0.5,10.0.1.0/24,fd00::/8`); accepted only with `KNOTREL_AUTH=gateway-identity`. Requests from a connection whose peer address is not listed answer 401 | unset (no allowlist) |
| `KNOTREL_RATE_LIMIT` | Experimental (new in 1.4). `off`, `<n>/s` or `<n>/min` with `n` from 1 to 1 000 000: requests per authenticated identity `(tenant, subject)`, refilled continuously ([rate limits](#rate-limits)). Requires `KNOTREL_AUTH=gateway-identity` or `client-certificate` (startup fails otherwise) | `off` |
| `KNOTREL_RATE_LIMIT_BURST` | Experimental (new in 1.4). Bucket size from 1 to 1 000 000: requests an idle identity may send at once. Requires `KNOTREL_RATE_LIMIT` | `n` of `KNOTREL_RATE_LIMIT` |
| `KNOTREL_AUDIT` | Experimental (new in 1.4). `off`, `changes` or `all`: which requests write an [audit event](#audit-output). A level other than `off` requires `KNOTREL_AUTH=gateway-identity` or `client-certificate` | `off` |
| `KNOTREL_DATA_DIR` | Experimental (new in 1.4, [ADR 0022](architecture/0022-persistent-catalog-and-idempotent-creation.md); [persisted graphs](#persisted-graphs-experimental-new-in-14)). Path of the data directory: the catalog of persisted graphs and one directory per graph, `graphs/<graph_id>/`. Created if missing and locked at startup, after every other setting is validated; startup fails if another process holds the lock, the directory cannot be created, read or locked, it needs a storage format upgrade that `KNOTREL_STORAGE_FORMAT_UPGRADE` does not allow, the catalog is corrupt, of an unknown format version or holds more than `KNOTREL_MAX_GRAPHS` graphs, or a catalogued graph cannot be reopened with the current settings (an engine without topology lifecycle support while `KNOTREL_TOPOLOGY_LIFECYCLE=true`, or more graphs for a tenant than `KNOTREL_TENANT_MAX_GRAPHS`). In source-managed mode the default graph's snapshots are in `graphs/default/snapshots/`, as with `KNOTREL_SNAPSHOT_DIR`. The logs and checkpoints of [durable graphs](#durable-graphs-experimental-new-in-14) are in `graphs/<graph_id>/wal/` and `graphs/<graph_id>/snapshots/`; startup also fails if a durable graph's log is missing, locked or corrupt, has a gap, or replays differently. With `KNOTREL_MODE=durable` the default graph's log is created on first start in `graphs/default/wal/`, or the graph is recovered from it; startup fails if `graphs/default/` holds checkpoints or snapshots but no log. Mutually exclusive with `KNOTREL_SNAPSHOT_DIR` | unset (nothing persisted) |
| `KNOTREL_WAL_CHECKPOINT_BYTES` | Experimental (new in 1.4, [ADR 0019](architecture/0019-durable-writes.md); [durable graphs](#durable-graphs-experimental-new-in-14)). Log bytes written since the newest checkpoint of a durable graph after which an automatic checkpoint is taken in the background; `0` or 1 048 576 (1 MiB) to 1 099 511 627 776 (1 TiB). `0` takes none: checkpoints are then only taken on demand, and the log grows until one is. It also sets the size of the log's segment files, a quarter of it from 256 KiB to 64 MiB, which bounds how much log is kept ([log space](#durable-graphs-experimental-new-in-14)) | `67108864` (64 MiB) |
| `KNOTREL_STORAGE_FORMAT_UPGRADE` | Experimental (new in 1.5, [ADR 0021](architecture/0021-backup-restore-and-format-upgrade.md) decision 7). Exactly `true` or `false`; `true` requires `KNOTREL_DATA_DIR`. `true` allows the server to rewrite a data directory whose files hold an older format version, which this release reads but no longer writes, into the newest version, before it opens the directory. With `false`, such a directory fails startup with the format, the version found and the version required, and nothing is written. After an upgrade the previous release can no longer open the directory: take backups first, since restoring one with the previous release is the only way back. An upgrade interrupted by a crash is finished at the next start, with or without the opt-in. Outside cluster mode no format of this release needs an upgrade: a 1.4 data directory opens unchanged either way. Cluster mode upgrades the catalog to version 2 at its first start ([storage format versions](compatibility.md#71-storage-format-versions)) | `false` |
| `KNOTREL_CLUSTER` | Experimental (new in 1.5, [cluster mode](#cluster-mode-experimental-new-in-15)). Exactly `true` or `false`. `true` turns cluster mode on and requires `KNOTREL_DATA_DIR`, `KNOTREL_STORAGE_FORMAT_UPGRADE=true` (cluster mode records ownership epochs in a newer catalog format), and every `KNOTREL_CLUSTER_*` setting below except the cutover bound, the tenant quota, anti-affinity and etcd authentication. With `false`, every `KNOTREL_CLUSTER_*` variable fails startup, and the server opens no connection to etcd | `false` |
| `KNOTREL_CLUSTER_NODE_ID` | Experimental (new in 1.5). This node's identifier, unique in the cluster: 1 to 64 ASCII letters, digits, `.`, `_` and `-` | none (required in cluster mode) |
| `KNOTREL_CLUSTER_ADVERTISE_URL` | Experimental (new in 1.5). The `http://` or `https://` origin where clients reach this node, such as `https://n1.example:8080`, returned in owner hints and in `GET /v1/info`: a host (name, IPv4 address or bracketed IPv6 address) and an optional port, with no user information, path, query or fragment; one trailing `/` is removed. At most 2048 bytes | none (required in cluster mode) |
| `KNOTREL_CLUSTER_INTERNAL_LISTEN` | Experimental (new in 1.5). IP socket address of the internal listener for migration traffic, on a network that only cluster nodes reach ([ADR 0029](architecture/0029-migration-transport-trust-boundary.md)); it must differ from `KNOTREL_ADDR` and is never shown to clients | none (required in cluster mode) |
| `KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL` | Experimental (new in 1.5). The origin other cluster nodes use to reach this node's internal listener, such as `http://10.0.0.1:7000`, with the same rules as `KNOTREL_CLUSTER_ADVERTISE_URL`. With `KNOTREL_CLUSTER_INTERNAL_TLS=off` it must be `http://` (the transfer runs over plain HTTP on a private network or mesh, [ADR 0029](architecture/0029-migration-transport-trust-boundary.md)); with `mutual` it must be `https://`, and its host must be a name of this node's internal certificate ([internal mutual TLS](cluster-deployment.md#internal-mutual-tls)). Set it when the internal listener binds every interface and the other nodes reach it at another address than the client URL's host, or through a proxy. Never shown to clients | `http://` (`https://` with `mutual`) and `KNOTREL_CLUSTER_INTERNAL_LISTEN`; when that binds every interface, the host of `KNOTREL_CLUSTER_ADVERTISE_URL` with the internal listener's port |
| `KNOTREL_CLUSTER_INTERNAL_TLS` | Experimental (new in 1.8, [ADR 0034](architecture/0034-internal-listener-mutual-tls.md)). Exactly `off` or `mutual`. `off` keeps the internal listener and its client on plain HTTP, as in 1.7. `mutual` serves and connects with TLS 1.3 only, both ends presenting a certificate that must identify the node at that end ([ADR 0033](architecture/0033-node-identity-and-certificate-binding.md)), with no plain-HTTP fallback; it requires the three file settings below, an `https://` internal advertise URL and `KNOTREL_CLUSTER_ETCD_AUTH=password`, and startup fails if this node's own certificate is not valid for the host of that URL, has a wildcard name or lacks the `serverAuth` or `clientAuth` key usage. A move between nodes with different values is refused | `off` |
| `KNOTREL_CLUSTER_INTERNAL_CA_FILE`, `KNOTREL_CLUSTER_INTERNAL_CERT_FILE`, `KNOTREL_CLUSTER_INTERNAL_KEY_FILE` | Experimental (new in 1.8). Nonempty paths of PEM files: the CA certificates that sign node internal certificates, this node's internal certificate chain, and its private key (PKCS #8, PKCS #1 or SEC 1; ECDSA P-256 or P-384, Ed25519, or RSA of at least 2048 bits). Required by `KNOTREL_CLUSTER_INTERNAL_TLS=mutual` and refused with `off`. Re-read every 30 seconds: files that load apply to new connections, files that do not keep the previous ones | none |
| `KNOTREL_CLUSTER_ETCD_ENDPOINTS` | Experimental (new in 1.5). Comma-separated etcd client origins, each `https://host:port` (1 to 16, distinct). etcd 3.5 or later, reached with TLS and a client certificate. The first start that reaches etcd records its cluster ID in the data directory; afterwards startup fails, and the node never joins, when the endpoints reach another etcd cluster (a wrong endpoint, or a rebuilt or restored etcd). An etcd that cannot be reached at startup is checked before the node joins | none (required in cluster mode) |
| `KNOTREL_CLUSTER_ETCD_CA_FILE`, `KNOTREL_CLUSTER_ETCD_CERT_FILE`, `KNOTREL_CLUSTER_ETCD_KEY_FILE` | Experimental (new in 1.5). Nonempty paths of PEM files: the certificate authorities that sign etcd's server certificates, this node's client certificate chain, and its private key (PKCS #8, PKCS #1 or SEC 1) | none (required in cluster mode) |
| `KNOTREL_CLUSTER_ETCD_AUTH` | Experimental (new in 1.8). `none`, `password` or `transition`: how this node authenticates to etcd ([etcd authentication](cluster-deployment.md#etcd-authentication)). `none` sends no credentials; startup fails when etcd has authentication on (etcd answers "user name is empty"), and a node that could not reach etcd at startup and finds it on later keeps running without joining and logs why once a minute. `password` authenticates as the etcd user named `KNOTREL_CLUSTER_NODE_ID` with the password in `KNOTREL_CLUSTER_ETCD_PASSWORD_FILE`; startup fails when etcd has authentication off, and a node that finds it turned off while running stops serving within 10 seconds and reports `/ready` 503 `unavailable` until it is on again, unless root wrote the rollback record first. `transition` is for turning authentication on in a running cluster: it works without credentials while etcd has authentication off and behaves as `password` once it has seen it on, also after a restart (it keeps a record of that in the data directory, which `none` deletes) | `none` |
| `KNOTREL_CLUSTER_ETCD_PASSWORD_FILE` | Experimental (new in 1.8). Path of a file holding this node's etcd password; one trailing line break is ignored. Required by `password` and `transition`, refused with `none`. Startup fails when the file cannot be read or is empty. While the node runs, a password that etcd refuses is retried with the last password etcd accepted, so writing the new password to the file before changing it in etcd never locks the node out | none (required by `password` and `transition`) |
| `KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS` | Experimental (new in 1.8, [control-plane layout 2](cluster-deployment.md#control-plane-layout-2)). ASCII decimal integer, at least 8: the `--max-txn-ops` every etcd member runs with. Used only when etcd holds layout 2: at startup the node checks that every member accepts transactions of that many operations, and refuses to start when one does not or when the node list has more nodes than that limit allows (`3n + 4` operations at most, so 41 nodes at 128). The node warns from 80 % of the limit | `128` |
| `KNOTREL_CLUSTER_SIGNING_KEY_FILE` | Experimental (new in 1.8, [ADR 0045](architecture/0045-signed-handover-receipts.md)). Nonempty path of this node's Ed25519 signing key, PKCS #8 in PEM or DER; startup fails when the file cannot be read or holds no such key. Required when etcd holds [control-plane layout 2](cluster-deployment.md#control-plane-layout-2), where the operator must have registered its public key as `active` for this node; unused on layout 1 | none (required on layout 2) |
| `KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS` | Experimental (new in 1.5, [ADR 0028](architecture/0028-planned-migration-and-bounded-cutover.md)). ASCII decimal integer from 1 through 60000: how long writes to a graph may stay suspended in the cutover of a planned move before the move may be aborted | `5000` |
| `KNOTREL_CLUSTER_TENANT_MAX_GRAPHS` | Experimental (new in 1.5). ASCII decimal integer, at least 1: the most created graphs a tenant may have in the whole cluster, graphs being deleted included. A creation over it answers 409 `graph_quota_exceeded` on any node. Set the same value on every node: each node applies its own value to the creations it receives. `KNOTREL_TENANT_MAX_GRAPHS` keeps counting each node's graphs | unset (no cluster-wide limit) |
| `KNOTREL_CLUSTER_ANTI_AFFINITY` | Experimental (new in 1.5). `none` or `tenant`: how [placement](#cluster-mode-experimental-new-in-15) spreads new persisted graphs. `none` keeps a graph on the node that receives the creation when it has room. `tenant` sends it to the node with room that holds the fewest of the tenant's graphs (the receiving node on a tie), so losing one node takes as few of a tenant's graphs as possible; it reads up to 4000 of the tenant's catalog entries per creation. Set the same value on every node | `none` |
| `KNOTREL_CLUSTER_REPLICA_LAG_TIMEOUT_MS` | Experimental (new in 1.9, [ADR 0041](architecture/0041-replica-lifecycle-and-placement.md)). ASCII decimal integer, from 2000 through 60000: how long an in-sync replica may go without the leader's whole log before it is removed from the in-sync set | `5000` |
| `KNOTREL_CLUSTER_REPLICA_MAX_LAG_RECORDS` | Experimental (new in 1.9, [ADR 0041](architecture/0041-replica-lifecycle-and-placement.md)). ASCII decimal integer, at least 1: for a graph replicated at level `leader`, how many log records may be on no replica before its writes get 503 `replication_lagging` | `10000` |
| `KNOTREL_CLUSTER_REPLICA_MAX_LAG_BYTES` | Experimental (new in 1.9, [ADR 0041](architecture/0041-replica-lifecycle-and-placement.md)). ASCII decimal integer, at least 1: the same for the bytes of those records | `67108864` (64 MiB) |
| `KNOTREL_CLUSTER_REPLICA_MAX_LAG_MS` | Experimental (new in 1.9, [ADR 0041](architecture/0041-replica-lifecycle-and-placement.md)). ASCII decimal integer, from 1 through 3600000: the same for the time since the oldest of those records was written | `5000` |
| `KNOTREL_CLUSTER_REPLICA_MAX_RETAINED_BYTES` | Experimental (new in 1.9, [ADR 0041](architecture/0041-replica-lifecycle-and-placement.md)). ASCII decimal integer, at least 1048576: how much of a graph's log its leader keeps for a replica that is behind; past it, the replica may have to copy the graph again | `1073741824` (1 GiB) |
| `KNOTREL_CLUSTER_ZONE` | Experimental (new in 1.9, [ADR 0041](architecture/0041-replica-lifecycle-and-placement.md)). 1 to 63 ASCII letters, digits, `.`, `_` or `-`: the zone this node is in. Nodes that one failure can take down together share a zone; the copies of a graph go to different ones | unset |
| `KNOTREL_CLUSTER_REPLICA_ZONES` | Experimental (new in 1.9, [ADR 0041](architecture/0041-replica-lifecycle-and-placement.md)). `preferred`, or `required` to replicate a graph only with every copy in a zone of its own | `preferred` |
| `KNOTREL_CLUSTER_MAX_REPLICAS` | Experimental (new in 1.9, [ADR 0041](architecture/0041-replica-lifecycle-and-placement.md)). ASCII decimal integer, 0 for none: how many replicas of other nodes' graphs this node takes. `KNOTREL_MAX_GRAPHS` and `KNOTREL_TENANT_MAX_GRAPHS` do not count them | the value of `KNOTREL_MAX_GRAPHS` |
| `KNOTREL_MAX_GRAPHS` | Experimental (new in 1.4). Process-wide maximum number of persisted (catalogued) graphs, graphs being deleted included; it bounds the catalog. Integer from 1 to 10 000. A persisted creation beyond it answers 409 `graph_quota_exceeded`; graphs that are not persisted are bounded by the tenant quotas only | `10000` |
| `KNOTREL_MEMORY_BUDGET` | Experimental (new in 1.4, [ADR 0020](architecture/0020-memory-budgets-and-whole-graph-residency.md); [memory budgets](#memory-budgets-and-residency-experimental-new-in-14)). Global budget of accounted bytes for all graphs and reservations, in bytes, from 1 to 18 446 744 073 709 551 615; not an RSS limit. Unset turns memory accounting off. Every other memory setting requires it (startup fails otherwise) | unset (off) |
| `KNOTREL_TENANT_MEMORY_BUDGET` | Experimental (new in 1.4). Budget of accounted bytes per tenant, over all its graphs; the default graph is exempt. Bytes, at least 1 | the global budget |
| `KNOTREL_GRAPH_MEMORY_BUDGET` | Experimental (new in 1.4). Budget of accounted bytes per graph, the default graph included. Bytes, at least 1 | the tenant budget |
| `KNOTREL_MAX_CONCURRENT_LOADS` | Experimental (new in 1.4). Process-wide number of graph loads running at once, from 1 to 64. Used only with `KNOTREL_DATA_DIR`, where `bounded` graphs are unloaded and loaded on demand | `2` |
| `KNOTREL_MAX_QUEUED_LOADS` | Experimental (new in 1.4). Loads that may wait for room or for a load slot, from 0 to 4096; a further load answers 503 `memory_busy`. Used only with `KNOTREL_DATA_DIR` | `64` |
| `KNOTREL_RESIDENCY_COOLDOWN_MS` | Experimental (new in 1.4). Time after a load during which a graph is not evicted, except by a load with no other way to make room; 0 to 3 600 000. Used only with `KNOTREL_DATA_DIR` | `30000` |
| `KNOTREL_MEMORY_HIGH_WATERMARK` | Experimental (new in 1.4). Percent of the global budget from which inactive `bounded` graphs are evicted in the background, and from which `knotrel_memory_pressure` is 1; `1 <= low < high <= 100` | `90` |
| `KNOTREL_MEMORY_LOW_WATERMARK` | Experimental (new in 1.4). Percent of the global budget down to which background eviction frees memory | `80` |
| `KNOTREL_BACKUP_DIR` | Experimental (new in 1.4, [ADR 0021](architecture/0021-backup-restore-and-format-upgrade.md); [backup and restore](#backup-and-restore-experimental-new-in-14)). Directory where backups are written and from which restores read. Needs `KNOTREL_DATA_DIR`; created if missing; startup fails if it is inside the data directory or contains it, or if it cannot be created or resolved (from 1.9 a cluster node logs the latter and starts). Nodes of a cluster [may share one](#backups-in-a-cluster). Without it the backup routes answer 409 `backups_disabled` | unset (backups disabled) |
| `KNOTREL_BACKUP_STALL_TIMEOUT_MS` | Experimental (new in 1.9, [ADR 0054](architecture/0054-shared-backup-directory.md)). The longest time one file operation on the backup directory may take before the backup, restore, replace or listing fails with 503 and releases the graph. Not a limit on the whole operation. ASCII decimal milliseconds from 1 through 3600000 | `30000` |
| `KNOTREL_TENANT_MAX_GRAPHS` | Experimental (new in 1.3). Graphs a tenant may own through [`POST /v1/graphs`](#graph-resources-experimental-new-in-13), counting graphs being deleted until they are removed; the default graph is exempt. Nonnegative integer (0 refuses every creation) | `16` |
| `KNOTREL_TENANT_MAX_PENDING_JOBS` | Experimental (new in 1.3, in effect from 1.4 with the per-graph routes). Admitted jobs of one tenant over all its graph resources; a job beyond it answers 503 `busy`. The default graph is exempt. Nonnegative integer | `64` |
| `KNOTREL_TENANT_MAX_EXECUTING_JOBS` | Experimental (new in 1.3, in effect from 1.4 with the per-graph routes). Running jobs of one tenant over all its graph resources; further admitted jobs wait for a slot. The default graph is exempt. Positive integer | available parallelism |
| `KNOTREL_SNAPSHOT_DIR` | Experimental (new in 1.3, [ADR 0016](architecture/0016-authority-snapshots-and-restore.md)). Directory for the snapshots of the default graph ([Snapshots](#snapshots-opt-in)). Accepted only with `KNOTREL_MODE=source_managed`: with `standalone` startup fails, there is no fallback to persistence `none`. It is created if missing and locked at startup, after every other setting is validated; startup fails if another process holds the lock or the directory cannot be created or locked | unset (persistence `none`) |
| `KNOTREL_MAX_NODES` | Nonnegative ASCII decimal integer fitting `usize`, or exactly `unlimited` | `100000` |
| `KNOTREL_MAX_EDGES` | Nonnegative ASCII decimal integer fitting `usize`, or exactly `unlimited` | `500000` |
| `KNOTREL_MAX_CONNECTIONS` | ASCII decimal integer from 1 through 1000000 | `1024` |
| `KNOTREL_HEADER_READ_TIMEOUT_MS` | ASCII decimal milliseconds from 1 through 3600000 | `5000` |
| `KNOTREL_REQUEST_TIMEOUT_MS` | ASCII decimal milliseconds from 1 through 3600000 | `30000` |
| `KNOTREL_SHUTDOWN_TIMEOUT_MS` | ASCII decimal milliseconds from 1 through 3600000 | `10000` |
| `KNOTREL_IMPORT_STALL_TIMEOUT_MS` | Experimental (new in 1.8). The longest time a [bulk import](#bulk-import-experimental-new-in-18) waits for the next part of its body. ASCII decimal milliseconds from 1 through 3600000 | `30000` |
| `KNOTREL_TLS` | Experimental (new in 1.9, [ADR 0036](architecture/0036-client-listener-tls.md)). Exactly `off` or `server`. `server` makes the client listener accept [only TLS](#tls-on-the-client-listener-experimental-new-in-19); startup fails without the two files below, or with `KNOTREL_AUTH=gateway-identity` | `off` |
| `KNOTREL_TLS_CERT_FILE`, `KNOTREL_TLS_KEY_FILE` | Experimental (new in 1.9). Paths of PEM files: the server's certificate followed by its intermediates, and its private key (ECDSA P-256 or P-384, Ed25519, or RSA of at least 2048 bits). Required with `KNOTREL_TLS=server` and refused otherwise. Read again every 30 seconds | unset |
| `KNOTREL_TLS_CLIENT_CA_FILE` | Experimental (new in 1.9, [ADR 0055](architecture/0055-client-certificate-identity.md)). Path of a PEM file with one or more CA certificates that sign client certificates. Required with `KNOTREL_AUTH=client-certificate` and refused otherwise. Read again every 10 seconds | unset |
| `KNOTREL_AUTH_CERTIFICATE_MAP_FILE` | Experimental (new in 1.9). Path of the [certificate map](#client-certificates). Required with `KNOTREL_AUTH=client-certificate` and refused otherwise. Read again every 10 seconds | unset |

Unknown variables in the reserved `KNOTREL_` namespace, empty or non-Unicode
values, unsupported engines and invalid addresses/limits fail startup. Within
that namespace, the `KNOTREL_CONSOLE_` prefix is reserved for the
[operational console](console.md#container-configuration) container, together
with the console's two deprecated aliases `KNOTREL_UPSTREAM` and
`KNOTREL_UPSTREAM_TIMEOUT`: the server never defines a setting under these
names and ignores them silently, without failing or logging, so one
environment file can configure the server and the console. Every other
unknown `KNOTREL_*` name still fails startup. Values
are not trimmed; engine names are case-sensitive. Unrelated environment
variables are ignored by this loader. `RUST_LOG` is handled separately by the
logging subscriber (falling back to `info` if its filter is missing or invalid),
and `LOG_FORMAT=json` selects one JSON object per log line. Log fields, request
correlation and redaction are described in the
[observability contract, section 17](observability-contract.md#17-m63-structured-logs-released-in-v040).
No configuration file or implicit engine fallback is used.

The `KNOTREL_OPERATOR_*` variables belong to the operator commands
(`knotrel-server cluster`, experimental, new in 1.8.0; see the
[cluster operations guide](cluster-operations.md#reference)) and are no
server setting: a server started with one fails startup as for any unknown
name, which keeps the operator's credentials off the nodes.

`compact-bfs` uses the existing compact-adjacency `Graph`. `ett` opts into
experimental `ForestGraph`, the AVL Euler-tour forest with candidate-pruned
replacement search. It is not HDT, and it has no polylogarithmic update guarantee.
`hdt` opts into experimental `HdtGraph`, adding edge levels and promotions with
O(log² N) amortized edge updates over a history reaching N vertices. It uses more
memory, O(E + V log V), and a single cut can still be expensive.
`cluster-forest` (new in 1.1) opts into the experimental cluster
forest of [ADR 0014](architecture/0014-cluster-forest-backend.md): edge levels,
clusters stored only where an edge of their level lies inside them, queries by
walking to the roots. Its O(log² N) amortized update bound is this project's
derivation for this variant, not a published theorem; a single cut can still
be expensive, and it accepts at most 2²⁸ nodes and 2²⁸ edges (with lifecycle
support at most 2²⁷ − 512 nodes, leaving room for retired slots), whatever
`KNOTREL_MAX_NODES` and `KNOTREL_MAX_EDGES` allow; beyond them operations
fail with the usual limit errors. No performance
advantage is claimed before its 1.1 qualification. All four engines provide
the same exact graph and batch semantics. None caches query answers;
the indexed engines maintain their connectivity structures on updates.

The job limit covers admitted queued plus running graph work, including
`GET /v1/stats`, not concurrent mutation workers. All graph operations still acquire the same graph lock (see [Concurrency and order](#concurrency-and-order)). Body
size (1 MiB) and batch size (1–1024) are fixed in this version.

`GET /v1/info` returns HTTP 200 and immutable effective settings, for example:

```json
{
  "engine": "ett",
  "experimental": true,
  "max_pending_jobs": 16,
  "max_body_bytes": 1048576,
  "max_batch_operations": 1024,
  "max_nodes": null,
  "max_edges": null
}
```

The endpoint does not acquire the graph mutex or an admission permit, and
contains no graph data. It does not report the lifecycle phase; use `/ready`.
In source-managed mode it also contains `"mode": "source_managed"` and the
current `instance_id`; both are absent in standalone mode, where the instance ID
is available from the `X-Knotrel-Instance-Id` header of `/v1/stats`,
`/v1/operations` and `/v1/batch`. No endpoint reports the server software
version.
In source-managed mode it also contains `feeder_reserved_jobs`, the effective
`KNOTREL_FEEDER_RESERVED_JOBS`.
With `KNOTREL_TOPOLOGY_LIFECYCLE=true` it adds `"topology_lifecycle": true`;
the field is absent when lifecycle support is off. Engine and
limit fields describe the actual service instance, including embedded routers.
The default response has `engine: "compact-bfs"`, `experimental: false` and
`max_pending_jobs: 32`.

`experimental` reports the configured engine's qualification
([compatibility.md](compatibility.md#22-stable-interface-experimental-engine)):
`true` means the engine is qualified experimental as to performance, maturity
and usage recommendation, which carry no promise. It is not a stability class:
the engine's interfaces, including its `engine` value, are stable either way.
It is `false` for `compact-bfs` and `true` for `ett`, `hdt` and
`cluster-forest`, possibly for the whole 1.x series. It may change from `true` to `false` in a minor release
when an engine is promoted (recorded in the release notes), and never from
`false` to `true` for an existing engine. Neither change is breaking.

Operation and batch requests cannot configure the engine or the server. An
`engine` field, for example, is rejected as an unknown field before mutation.
There is no administrative engine-switch endpoint. A future migration would
need to preserve every vertex (including isolated ones) and edge, construct the
new state, and replace the old state only on success. Restarting today's
in-memory server instead loses the graph.

Embedded callers use `ServerConfig::new(address, engine, max_pending_jobs)` and
`router_with_config(config)` to create a selected empty graph. The constructor
validates admission limits; it does not read the environment. The router does
not bind the configured address: the caller owns its listener. The original
`router(Graph)` preserves its supplied, possibly populated graph and uses the
default limits. Direct core callers use `ConnectivityGraph::new(EngineConfig)`;
the core never loads server configuration or reads the environment.

## Authentication (opt-in)

Experimental, new in 1.3 ([ADR 0017](architecture/0017-authentication-and-trust-boundary.md),
issue [#185](https://github.com/knotrel/knotrel/issues/185)). **Off by
default:** with `KNOTREL_AUTH=none` (or unset) no check runs, the identity
headers below are never read, and every response is unchanged from earlier
releases. Embedded callers select the extension with
`ServerConfig::with_authentication` (module `knotrel_server::auth`), including
their own authenticator and authorizer.

### Gateway-verified identity

With `KNOTREL_AUTH=gateway-identity`, Knotrel trusts an identity that a gateway
has already verified (by any means it supports: passwords, OIDC, client
certificates…) and forwards in request headers. Knotrel performs no
authentication of its own.

| Header | Required | Value |
| --- | --- | --- |
| `X-Knotrel-Auth-Subject` | yes | 1–256 bytes of printable ASCII (space to `~`), no leading or trailing space |
| `X-Knotrel-Auth-Tenant` | no | `^[a-z0-9][a-z0-9_-]{0,62}$` |
| `X-Knotrel-Auth-Roles` | no (absent: no roles) | comma-separated role names, optional spaces, at most 16 |

Names are case-insensitive. The prefix `X-Knotrel-Auth-` is reserved: **any
other header with that prefix, any of the three headers sent more than once, a
malformed value or an unknown role answers 401 `unauthenticated`.** The
duplicate rule catches a gateway that appends its header to the client's
instead of overwriting it.

**Two conditions are requirements of this mode,** because whoever can send
these headers to Knotrel can claim any identity:

1. **The gateway overwrites (or strips) every `X-Knotrel-Auth-*` header** on
   every request it forwards, on every route, including probes. Adding the
   headers only after a successful login is not enough.
2. **Only trusted peers (the gateway) can reach the listener**: loopback in a
   network namespace shared only with the gateway, or a network policy. A
   client that connects directly can send any identity.

The executable logs both conditions as a warning at startup. See the
[deployment guide](deployment.md#gateway-verified-identity) for a gateway
configuration.

**Optional peer allowlist (defense in depth).** `KNOTREL_AUTH_TRUSTED_PEERS`
lists the IP addresses or CIDR ranges allowed to connect. The check uses the
peer address of the TCP connection, never a forwarding header
(`X-Forwarded-For`, `Forwarded`); IPv4-mapped IPv6 peers match IPv4 ranges. A
router served by an embedder's own listener has no peer address, so every
request is refused there. The allowlist adds nothing on loopback in a shared
namespace (every peer is `127.0.0.1`) and does not replace either condition.

### Client certificates

Experimental, new in 1.9 ([ADR 0055](architecture/0055-client-certificate-identity.md),
[how to set it up](deployment.md#clients-identified-by-certificate)). With
`KNOTREL_AUTH=client-certificate` and `KNOTREL_TLS=server`, no gateway is
needed: every client proves who it is with a certificate.

- **Every connection needs one,** on every route, `/health`, `/ready` and
  `/metrics` included. A client without a certificate, or whose certificate is
  expired, not for client authentication or not signed by a CA of
  `KNOTREL_TLS_CLIENT_CA_FILE`, fails the TLS handshake and gets no HTTP
  answer.
- **The certificate map says who it is.** A valid certificate that is not in
  the map, or that matches two entries, answers 401.
- **Any `X-Knotrel-Auth-*` header answers 401.** Identities are not forwarded
  over a direct TLS connection.
- Roles, tenants, rate limits and audit events work as with a gateway.

The map is a JSON file:

```json
{
  "version": 1,
  "identities": [
    {
      "uri": "spiffe://example.org/feeder/orders",
      "subject": "feeder-orders",
      "roles": ["feeder-control", "feeder-data", "import"]
    },
    {
      "dns": "reports.example.org",
      "subject": "reports",
      "tenant": "acme",
      "roles": ["read"]
    }
  ],
  "revoked_keys": []
}
```

| Field | Required | Value |
| --- | --- | --- |
| `uri` or `dns` | exactly one | A subject alternative name of the certificate, compared whole. `uri`: at most 2048 bytes; a `spiffe://` one must be a valid SPIFFE ID. `dns`: lowercase, without wildcards |
| `subject` | yes | As `X-Knotrel-Auth-Subject` above |
| `tenant` | no | As `X-Knotrel-Auth-Tenant` above; leave it out for no tenant |
| `roles` | yes | At least one [role](#roles-and-actions) |
| `revoked_keys` | no | Fingerprints of revoked certificates' keys, each 64 lowercase hexadecimal digits: the SHA-256 of the DER public key |

- The certificate's common name is not used.
- An unknown field, role or version, a malformed value, and a name or role
  listed twice make the whole file invalid. So do two entries with the same
  subject and different tenants or roles.
- A certificate with a SPIFFE ID must have no other URI.
- **Changes apply within 30 seconds, on open connections too:** removing or
  changing an entry, revoking a key, removing a CA. The expiry of a certificate
  also stops its open connections. A request already running is completed. A file that does
  not load keeps its previous content, so check that a revocation was applied.

### Roles and actions

Each role grants exactly the action of the same name; no role implies another.
If the graph belongs to a tenant, the principal's tenant must match, unless the
principal holds `tenant-admin` (see [graph resources](#tenant-scope-and-authorization));
the `default` graph belongs to no tenant.

| Role | Routes |
| --- | --- |
| `probe` | `GET /health`, `GET /ready` |
| `metrics` | `GET /metrics` |
| `read` | `GET /v1/info`, `GET /v1/stats`, `POST /v1/operations` and `POST /v1/batch` (queries) |
| `mutate` | additionally, for `POST /v1/operations` and `POST /v1/batch` containing an operation that is not a query |
| `inspect` | `GET /v1/nodes`, `/v1/nodes/{node}`, `/v1/nodes/{node}/edges`, `/v1/edges` |
| `feeder-control` | `POST /v1/feeder/session`, `/heartbeat`, `/barrier`, `/gap` |
| `feeder-data` | `POST /v1/feeder/events` |
| `import` | `POST /v1/feeder/import` |
| `read` | also `GET /v1/graphs` and `GET /v1/graphs/{graph_id}`; on a created graph, `POST /v1/graphs/{graph_id}/operations` and `/batch` (queries) and `GET /v1/graphs/{graph_id}/stats` (new in 1.4) |
| `mutate` | also for `POST /v1/graphs/{graph_id}/operations` and `/batch` containing an operation that is not a query (new in 1.4); alone, `POST /v1/import` and `POST /v1/graphs/{graph_id}/import` (new in 1.8) |
| `inspect` | also `GET /v1/graphs/{graph_id}/nodes`, `/nodes/{node}`, `/nodes/{node}/edges`, `/edges` (new in 1.4) |
| `graph-admin` | `POST /v1/graphs`, `PATCH` and `DELETE /v1/graphs/{graph_id}`; `POST /v1/snapshots` (new in 1.3); `POST /v1/graphs/{graph_id}/snapshots` (new in 1.4) |
| `tenant-admin` | the `tenant` parameter of the graph resource and per-graph routes (acting on another tenant), together with the operation's own role |
| `cluster-admin` | only in cluster mode: the [cluster administration routes](#cluster-administration-cluster-mode-experimental) under `/v1/cluster/`, which see every node and every tenant's graphs (experimental, new in 1.5). Without cluster mode the role does not exist: like any unknown role, it answers 401 `unauthenticated`, as in 1.4 |

Probes and metrics need an identity too. A mutation needs both `read` and
`mutate`; a bulk import needs `mutate` only.

### Order, errors and logs

- The identity and the route's role are checked from the headers alone,
  **before the body is read and before admission**, so a refused import never
  transfers its body and a refused request never takes a job slot. Requests to
  unregistered paths are authenticated first (401), then answer 404.
- The `mutate` check of operations and batches follows parsing (step 5' of
  the [validation order](#request-validation-order)) and precedes the mode,
  lifecycle and size checks, so a principal without `mutate` gets 403, not
  409 `direct_mutation_disabled`.
- 401 `unauthenticated` (fixed message `missing or invalid gateway identity`,
  header `WWW-Authenticate: KnotrelGateway realm="knotrel"`) and 403
  `forbidden` (fixed message `the principal is not allowed to perform this
  action`) use the standard error envelope. **Neither the response nor the log
  ever contains a header value, subject, tenant, role or peer address**; the log
  line of a refusal records only a reason category (such as `missing_subject`,
  `duplicate_identity_header`, `unknown_role`, `peer_not_trusted`,
  `missing_role`, `revoked_client_certificate`). The message and the challenge
  are the same with client certificates. Successful requests do not log the subject; only
  [audit events](#audit-output), when enabled, record the verified subject and tenant.
- `GET /v1/info` adds `"authentication": "gateway-identity"` (or
  `"client-certificate"`, or `"custom"`
  for an embedder's own authenticator) when the extension is enabled.
- The operational console works with `gateway-identity`: its container
  forwards exactly the three identity headers set by the authenticating
  gateway in front of it, and no other `X-Knotrel-Auth-*` header; both trust
  conditions then apply to the console listener too
  ([console](console.md#gateway-verified-identity),
  [#226](https://github.com/knotrel/knotrel/issues/226)).
- `GET /v1/info` adds `"rate_limit": {"requests": n, "per": "second" | "minute", "burst": b}`
  when a rate limit is configured.
- Direct untrusted exposure stays unsupported even with this mode. Clients
  that are not trusted are supported only through a gateway that meets the
  conditions of the [deployment guide](deployment.md#supported-deployment-for-untrusted-clients).

### Rate limits

Experimental, new in 1.4 (issue [#185](https://github.com/knotrel/knotrel/issues/185), M8.4).
`KNOTREL_RATE_LIMIT=<n>/s` or `<n>/min` gives every authenticated identity, the
pair `(tenant, subject)` of its verified principal, a bucket of
`KNOTREL_RATE_LIMIT_BURST` requests (default `n`) refilled continuously at `n`
per period (a token bucket, implemented as GCRA). Embedded callers use
`Authentication::with_rate_limit`.

- **A rate limit needs a verified identity**: it is refused at startup with
  `KNOTREL_AUTH=none`, and the embedded API cannot attach one to
  `Authentication::none()`. There is no shared anonymous bucket; a request that
  fails authentication answers 401 and costs no token.
- **Scope:** every route except `GET /health`, `GET /ready`, `GET /metrics` and
  the feeder routes, which are bounded by the session fence and their reserved
  admission lanes. Requests to unregistered paths are limited too.
- **Order:** after authentication and the route's role, **before the body is
  read and before admission**, so a throttled import or batch transfers no
  body and takes no job slot.
- **Refusal:** 429 `rate_limited` with the fixed message
  `request rate limit exceeded` and `Retry-After` in whole seconds (at least
  1) until a retry can succeed. The log line records the action and the reason
  (`rate_limited` or `rate_table_full`), never the identity.
- **Bounded state:** at most 10 000 identities are tracked. Identities already
  tracked are always served according to their own budget; the cap never
  evicts or throttles them. An entry can be reclaimed once it has been idle
  long enough for its bucket to be full again (`burst / rate`), which loses
  nothing because a new bucket starts full. **When the table is full and no
  entry can be reclaimed, a new identity, of any tenant, gets 429
  `rate_limited` with `Retry-After` set to the time until the first entry can
  be reclaimed**, and is admitted as soon as one is. The cap is global: a
  tenant with many active identities can delay new identities of other
  tenants by at most `burst / rate`, never the identities already tracked.
- The rate limit bounds the number of requests, not their cost: see
  [resource bounds](#resource-bounds) for what is not bounded.

### Audit output

Experimental, new in 1.4 (issue [#185](https://github.com/knotrel/knotrel/issues/185), M8.4).
`KNOTREL_AUDIT` (embedded: `Authentication::with_audit`) writes one structured
log event per selected request on the **`knotrel::audit`** target at level
INFO, when the response is produced (or when the request is dropped, then
without `status`). It needs a verified identity, so a level other than `off`
requires `KNOTREL_AUTH=gateway-identity` or `client-certificate`.

| Level | Recorded |
| --- | --- |
| `off` (default) | nothing |
| `changes` | every request whose action is `mutate`, `feeder-control`, `feeder-data`, `import`, `graph-admin`, `tenant-admin` or `cluster-admin`, **allowed or refused**; every other refusal (401, 403, 429), probes included; every failed request (4xx, 5xx or dropped) whose method is not `GET`, `HEAD` or `OPTIONS`, such as another tenant's mutation on a per-graph route, answered 404 before the mutation is parsed |
| `all` | as `changes`, plus allowed `read` and `inspect` requests |

Successful probes and metrics scrapes are never recorded.

| Field | Value |
| --- | --- |
| `identity` | `verified` (an authenticator accepted the identity) or `unauthenticated` (401) |
| `outcome` | `allowed`, `unauthenticated`, `forbidden` or `rate_limited` |
| `status` | HTTP status of the response; absent if the request was dropped first. For `allowed` it tells whether the request then succeeded |
| `method`, `route` | HTTP method and route template (`unmatched` for an unregistered path) |
| `action` | the deciding action: the one refused, or the most significant one allowed (a batch with a mutation records `mutate`) |
| `graph`, `graph_tenant` | the graph the action applied to and its owning tenant, when there is one. On a per-graph route: the graph ID in the path and the tenant the request resolved to, which is the caller's own tenant when the graph belongs to another (404) |
| `actor`, `actor_tenant` | the verified subject and its tenant; **only with `identity=verified`**. A 401 is never attributed to the subject the client claimed |
| `reason` | the reason category of a refusal (`missing_subject`, `unknown_role`, `missing_role`, `tenant_mismatch`, `rate_limited`, `rate_table_full`…) |
| `request_id` | the `request_id` of the request's log lines |
| `latency_us` | request duration |

An audit event never contains a request or response body, a node ID, an
operation, a session ID, a source position, an `If-Match` value, a query
string, a header value other than the verified subject and tenant, a role list
or a peer address. Audit events are the only log lines that contain the
subject or tenant. They are log output, not a tamper-evident store: retention,
integrity and access control belong to the log pipeline, which can route the
`knotrel::audit` target separately (for example `RUST_LOG=info,knotrel::audit=info`
keeps audit events when other targets are filtered).

## Graph capacity errors

`KNOTREL_MAX_NODES` and `KNOTREL_MAX_EDGES` optionally set per-instance ceilings
at startup. Missing values default to 100 000 nodes and 500 000 edges; the
literal `unlimited` removes a ceiling; zero is allowed. Empty, signed,
non-decimal, whitespace-padded and out-of-range values fail before binding.
`GET /v1/info` includes `max_nodes` and `max_edges`, each an integer or `null`:
the **configured** ceilings. These settings cannot be overridden in operation
requests or changed at runtime. The ceilings **enforced** are the configured
ones for every engine except the experimental `cluster-forest` (from 1.1),
which also applies its own capacity: 2²⁸ nodes and 2²⁸ edges, or
2²⁷ − 512 nodes with lifecycle support. A rejection's `message` names the
enforced ceiling, which can then differ from `/v1/info`: for example
`node limit exceeded: 134217216` on `/v1/operations` and `/v1/batch`, and
`node limit 134217216 exceeded` on feeder events and imports. `remaining_nodes`
and `remaining_edges` of `GET /v1/stats` are computed from the configured
ceilings, so with `cluster-forest` the engine's capacity can be reached first.
Message texts are not part of the stable contract.

An `add_node` or `link` that would exceed capacity returns HTTP 422 with
`result: "error"` and code `node_limit_exceeded` or `edge_limit_exceeded`.
Self-loop validation precedes capacity checks; if both ceilings would be
exceeded, the node error takes precedence. A duplicate remains a successful
no-op even at capacity. Rejection leaves graph state unchanged, including all
new endpoints of a link. Missing-edge cuts keep their existing no-op semantics.

Batches retain HTTP 200 and ordered per-operation outcomes. A capacity error
does not roll back earlier operations or prevent later operations. A later cut
can release edge capacity for a subsequent link within that batch. Cuts never
remove registered vertices. Concurrent requests check and mutate under the same
graph lock, so they cannot jointly exceed the configured ceilings.

These bounds limit cardinalities, not memory, execution time or total process
RSS. They apply independently to each router/graph instance; cloned routers
share one instance. No hierarchy or typed-node model is introduced.

## Live graph snapshot versus instance information

| Contract | `GET /v1/info` | `GET /v1/stats` |
| --- | --- | --- |
| Purpose | Effective immutable configuration | Current coherent graph state |
| Graph lock | Not acquired | Acquired shared on a blocking worker |
| Admission permit | Not required | Shares the graph job limit |
| Saturated graph workers | Still available | HTTP 503 `busy` |
| State changes | No live fields | Reflects completed effective mutations |

`GET /v1/stats` returns HTTP 200 with this shape:

```json
{
  "node_count": 42000,
  "edge_count": 68000,
  "max_nodes": 100000,
  "max_edges": 200000,
  "remaining_nodes": 58000,
  "remaining_edges": 132000,
  "state_version": "157"
}
```

In source-managed mode the object also contains `instance_id`, `generation`
(a JSON integer up to 2^64 − 1, so JavaScript clients must parse it
losslessly), `sync_status` and, once one exists, the raw `source_position`.
Once a generation exists it also contains (experimental, new in 1.3) the
generation's `source_id` and `source_epoch` and its
`applied_delivery_sequence` (`0` right after an import; the next event carries
this value plus one) and `restored_snapshot` (the snapshot the generation was
restored from at startup, `null` after an import), so a feeder can decide after
registering its session whether to resume with events or replace the graph.
The response carries the same version headers as `/v1/operations`.

With lifecycle support the object also contains `active_node_count`,
`enabled_edge_count` and `effective_edge_count`, captured under the same lock;
`node_count` and `edge_count` are then registered counts (see
[Node and edge lifecycle](#node-and-edge-lifecycle-opt-in)).

Counts are integers; each maximum and remaining capacity is an integer or
`null` (unlimited). The two limits are repeated to make this snapshot usable
without a second request. Zero capacity is reported as zero, not null.
Remaining node capacity counts isolated vertices too: cuts do not remove nodes.
The endpoint does not report RAM, allocator capacities or estimated throughput.

All fields are captured while holding the same lock as graph operations. They
represent one logical instant, even if another request changes the graph before
the response reaches the client. A snapshot sees either the state before a batch
or the state after its entire execution, including any per-operation errors;
it cannot see an intermediate batch state. JSON serialization occurs after the
lock is released. Responses carry `Cache-Control: no-store`, including errors.

`state_version` is a decimal string, not a JSON number or timestamp:

- It starts at `"0"` when the router/service instance is created. This also applies
  to the legacy `router(Graph)` with an already populated graph: earlier changes
  are not counted. Cloned routers share state and revision; distinct instances
  have independent revisions.
- Each operation returning `changed: true` increments it once. A link creating
  two endpoints still increments once, and so does a `set_node_active` or
  `remove_node` affecting many incident edges. A batch increments once per effective
  operation, not once per request. Removing and then reinserting an edge advances
  it twice even if the final topology equals the original topology.
- Duplicates, missing-edge cuts, queries, rejected operations, malformed requests
  and stats reads never increment it. An admitted mutation that finishes after
  its caller disconnects still increments it.
- The revision is instance-local and not persisted. It does not identify a
  restart, provide a global ordering across instances, or authorize a conditional
  write. Do not compare it lexicographically or parse it as a JavaScript Number;
  clients can compare for equality or parse it as an arbitrary-precision integer.
  The decimal counter neither wraps nor saturates at a machine-integer boundary.

Stats reads use the same bounded admission and blocking-worker execution as
mutations: they can wait behind a graph operation, or receive HTTP 503 `busy`
when all permits are occupied. A panic while executing a graph job permanently
marks this service instance unavailable: queued and subsequently admitted graph
jobs return HTTP 503 `unavailable`,
using the existing error envelope, even if the original caller disconnected.
A state-changing job sets the marker under the exclusive graph lock; a
read-only job that panics sets it before releasing its shared lock (since
v0.7.0). Read-only requests already running in parallel with a panicking
read-only request complete normally: it could not change the state they read.
The marker does not depend on lock poisoning.
A partial mutation is not rolled back and cannot be read through `/v1/stats`.
Recover by replacing/restarting the service; in-memory data is not persisted.
Disconnecting an admitted stats caller does not release its permit before its worker finishes. `/v1/info`
`/health` and `/ready` remain independent of this queue.

## Snapshots (opt-in)

Experimental, new in 1.3 ([ADR 0016](architecture/0016-authority-snapshots-and-restore.md),
issue [#157](https://github.com/knotrel/knotrel/issues/157)). Off by default.
With `KNOTREL_MODE=source_managed` and `KNOTREL_SNAPSHOT_DIR=<dir>`, the
default graph has persistence `snapshot` (`"persistence": "snapshot"` in
`GET /v1/info`; `none` without a directory; the path is never exposed) and
`POST /v1/snapshots` writes it to disk on demand. There is no schedule: the
operator or the feeder decides when.

`POST /v1/snapshots` (role `graph-admin`; the body is ignored):

1. Answers 409 `snapshots_disabled` without a directory and 409
   `snapshot_in_progress` while another snapshot runs, both before admission.
2. Runs a read job on the shared admission lane (503 `busy` when it is full)
   that answers 409 `graph_uninitialized` before the first import (also while
   a baseline loads) and 409 `graph_desynchronized` on a desynchronized graph.
   Otherwise, in `catching_up`, `ready` or `stale`, it copies every node and
   edge with its flag, the configuration and the progress (generation,
   `state_version`, source ID and epoch, applied source position and delivery
   sequence) under the graph read lock. Queries keep running; feeder writes
   wait only for this in-memory copy (about 16 bytes per node and 24 per
   edge), never for disk I/O. The copy is exactly the graph at its applied
   source position.
3. Off the lock, sorts the copy into the engine-neutral format and publishes
   it atomically: temporary file, `fsync`, rename, directory `fsync`. Then
   retention keeps the two newest snapshots.
4. Answers 200 with `snapshot_id` (a decimal string), `size_bytes`,
   `generation`, `state_version`, `source_position`, `delivery_sequence`,
   `node_count`, `edge_count` and `pruned` (older snapshots removed).

A failure (disk full, permissions) answers 503 `snapshot_failed`; the earlier
snapshots stay and the graph is never touched. A retention failure after a
durable publication still answers 200 and is logged. A caller that times out
or disconnects does not stop a started publication, and the next snapshot
waits for it (`snapshot_in_progress`). A process killed during a publication
leaves the earlier snapshots intact; the next start removes its temporary file.

**Restore at startup.** With a snapshot directory, the server restores the
newest valid snapshot in the background: the graph reads `loading` (`/ready`
503) while probes and `/v1/info` answer, then becomes generation 1 of the new
instance in `catching_up` (read as `stale` until a feeder lease covers it) at
the snapshot's source position, with `state_version` `"0"` and delivery
sequence 0. It is never ready until the feeder's barrier. `GET /v1/stats`
reports `restored_snapshot` (`snapshot_id`, and the snapshot's own
`generation` and `delivery_sequence` for information), `null` after an
import. A missing, corrupt, unsupported or incompatible snapshot, or a read
error, leaves the graph `uninitialized` and the feeder bootstraps as before;
no file is deleted. The engine may differ from the one that took the
snapshot. Resumption rules for feeders:
[integration contract §8.3](integration-contract.md#83-publication-from-a-snapshot-at-startup-v130-experimental).
Disk layout, locking and permissions:
[deployment](deployment.md#snapshot-directory).

## Persisted graphs (experimental, new in 1.4)

Implemented by [#155](https://github.com/knotrel/knotrel/issues/155) and
[#157](https://github.com/knotrel/knotrel/issues/157) under
[ADR 0022](architecture/0022-persistent-catalog-and-idempotent-creation.md).
With `KNOTREL_DATA_DIR`, the server keeps a **catalog** of persisted graphs:
every graph created with `mode: source_managed`, persistence `none` or
`snapshot`, and every [durable graph](#durable-graphs-experimental-new-in-14).
`standalone` graphs are never catalogued and stay ephemeral.

- **Restart.** At startup every catalogued graph is registered again under its
  `GraphId`, with its tenant and record (same revision, so `If-Match` keeps
  working). A persistence `none` graph comes back empty and `uninitialized`,
  and its feeder rebuilds it
  ([per-graph feeder routes](#per-graph-feeder-routes)).
- **Snapshots of created graphs.** `POST /v1/graphs/{graph_id}/snapshots`
  (role `graph-admin` on the graph's tenant) takes a snapshot of a persistence
  `snapshot` graph into `graphs/<graph_id>/snapshots/`, with the copy,
  publication, retention and failure rules of `POST /v1/snapshots`, one at a
  time per graph. Another persistence answers 409 `snapshots_disabled`. At
  startup such a graph with snapshots reads `status: loading` and refuses work
  (503 `unavailable`) while it is restored from its newest valid snapshot, on
  a background thread, one graph at a time. It is then `catching_up` (read as
  `stale` without a feeder lease) and becomes `ready` only at its feeder's
  barrier, as the default graph after a restore (ADR 0016). A graph whose
  snapshot cannot be used, or that has none, starts empty and
  `uninitialized`. Each graph is loaded once: requests during the load are
  refused and never start a second load.
- **Durability points.** A creation answers 201 only once the catalog holding
  the new record is published (temporary file, sync, rename, directory sync).
  A `PATCH` is published before it is applied. A `DELETE` is durable once the
  catalog marking the graph `deleting` is published: the graph never comes
  back, even after a crash. Its files are removed once it is drained, or at
  the next startup. A failed publication answers 503 `unavailable` and
  changes nothing.
- **Startup.** A graph marked `deleting` is finished and never loaded, and a
  directory under `graphs/` without a catalog entry is removed. Startup fails
  on a locked, unreadable or corrupt data directory (see `KNOTREL_DATA_DIR`).
- **Limit.** At most `KNOTREL_MAX_GRAPHS` graphs are catalogued (default
  10 000); a persisted creation beyond it answers 409 `graph_quota_exceeded`.
- **Creation idempotency.** The `Idempotency-Key` of `POST /v1/graphs` is
  stored in the catalog with the graph's record, in the same publication, for
  24 hours, at most 256 per tenant.
  - A retry of the same request returns 201 with the same `GraphId`, also
    after a crash that lost the first response.
  - The same key with a different request answers 422
    `idempotency_key_reused`.
  - After the graph's deletion, a retry answers 404 `graph_not_found` until
    the key expires.
  - A 257th new key while all 256 are still within their 24 hours answers 409
    `idempotency_window_full` before anything is written. Retries of present
    keys keep working, and no key is evicted early.
  - Expiry follows the wall clock recorded in the catalog: a clock jump forward
    can end the window early.
  - Keys of graphs that are not persisted keep the 1.3 in-memory behavior.
- **Files.** `store.lock`, `catalog-<sequence>.knrc` and
  `graphs/<graph_id>/{snapshots,wal}/`. The catalog is neither encrypted nor
  authenticated and holds tenant names and metadata: protect the directory like
  the data.

<a id="durable-graphs-planned-for-140"></a>

## Durable graphs (experimental, new in 1.4)

Implemented by [#158](https://github.com/knotrel/knotrel/issues/158) under
[ADR 0019](architecture/0019-durable-writes.md) (durable writes) and
[ADR 0022](architecture/0022-persistent-catalog-and-idempotent-creation.md)
(persistent catalog and idempotent creation). Contracts and recovery checks:
[integration specification](design/v1.4-durable-storage-integration.md).

**Modes.**

| `mode` | Authority | Persistence | Survives a restart |
| --- | --- | --- | --- |
| `standalone` | `direct` | `none` | no |
| `source_managed` | `external` | `none` or `snapshot` | record yes with a data directory; content from the source or the snapshot, then feeder catch-up |
| `durable` | `knotrel` | `wal` | yes: every acknowledged mutation |

`POST /v1/graphs` with `mode: durable` creates a durable graph. It needs
`KNOTREL_DATA_DIR` (409 `persistence_unavailable` without it); `persistence`
may be omitted or `wal`, anything else is 422 `invalid_request`. Its empty log
is created in `graphs/<graph_id>/wal/` before its catalog record is
published, and creation idempotency follows the rule of
[persisted graphs](#persisted-graphs-experimental-new-in-14). The graph takes
direct mutations on the [per-graph data routes](#per-graph-data-routes-experimental-new-in-14)
and accepts no feeder: every feeder route answers 409 `authority_mismatch`.

**Durable default graph.** `KNOTREL_MODE=durable` (with `KNOTREL_DATA_DIR`)
makes the default graph durable, in `graphs/default/`: its log is created on
first start and recovered at every later one, and startup fails rather than
serve it from memory. `POST /v1/operations` and `POST /v1/batch` then follow
the rules below (with an optional `Idempotency-Key`), `POST /v1/snapshots`
takes a checkpoint, and every feeder route answers 409 `authority_mismatch`.
The server otherwise runs as in standalone mode: `GET /v1/info` reports no
`mode`, but adds `"authority": "knotrel"` and `"persistence": "wal"` (both
absent in standalone mode, so its body is unchanged without the option), and
created graphs still default to `standalone`. In the Rust API the value maps
to `ServerMode::Standalone` plus `ServerConfig::durable_default_graph()`
returning `true`: `ServerMode` is frozen exhaustive and gains no variant.

**Acknowledgment.** A success response to a mutation of a durable graph means
the change is synced to disk; it was not visible to any reader before that.
The worker appends the record of the batch and syncs the log (sync policy
`always`) before the change becomes visible and before it answers. From 1.9,
queries keep running during the sync of `add_node`, `link` and `cut` requests
([Concurrency and order](#concurrency-and-order)). Writes already queued on the graph share one sync (group commit), each as its own
atomic batch with its own record. From 1.8, a group may wait briefly for the
writers of the previous one to return, for at most a tenth of the previous
sync's duration and never more than 1 ms; a single writer never waits, and
reads are not held up meanwhile. A request that changes nothing writes no
record. A crash after the sync and before the response can leave the mutation
applied: retry it with the same `Idempotency-Key`.
To load a large graph into an empty one, use the
[bulk import](#bulk-import-experimental-new-in-18). To add much to a graph that
has content, send its batches over 8 to 16 parallel connections, so that they
share syncs (effective from 1.8); batches on different connections are applied
in no fixed order.

**Mutation idempotency.** `POST /v1/graphs/{graph_id}/operations` and
`POST /v1/graphs/{graph_id}/batch` on a durable graph (`POST /v1/operations`
and `POST /v1/batch` on a durable default graph) accept an optional
`Idempotency-Key` (1 to 64 bytes of printable ASCII, at most once; otherwise
422 `invalid_request`) on a request containing a mutation. The last 10 000
distinct keys of each graph are kept, ordered by commit, with no time limit,
across restarts and checkpoints. Same key and same request: the original
outcome, nothing applied. The repeated request answers the state version
(`X-Knotrel-State-Version` and the `ETag`) its batch committed at, not the
graph's current version, so the revision arithmetic of a batch holds for it;
after a replace, that version is shifted like the rest of the graph's log.
(From 1.4.0 to 1.7.0, it answered the graph's current version.) Same key,
different request: 422
`idempotency_key_reused`. A key evicted from the window is no longer
deduplicated. A query-only request ignores the key.

**Sync failure.** If a log write or sync fails, the request answers 503
`durability_failed` and its outcome is unknown. The graph fails: it answers
409 `graph_unavailable` and serves nothing until a restart recovers it from
disk; then retry with the same key.

**Checkpoints.** A checkpoint is a snapshot of the graph at its commit
position (its `state_version`), in `graphs/<graph_id>/snapshots/`. One is
taken automatically, in the background, once `KNOTREL_WAL_CHECKPOINT_BYTES`
of log have been written since the newest one, and on demand with
`POST /v1/graphs/{graph_id}/snapshots` (role `graph-admin` on the graph's
tenant). The two newest checkpoints are kept.

**Log space.** The log of a durable graph is a sequence of segment files in
`graphs/<graph_id>/wal/`. Writes go to the newest segment, the active one; a
new segment is started once the active one reaches a quarter of
`KNOTREL_WAL_CHECKPOINT_BYTES`, at least 256 KiB and at most 64 MiB (64 MiB
when automatic checkpoints are off; new in 1.5, before which segments were
always 64 MiB). A segment is deleted, and its space comes back, once all of
these hold:

- both kept checkpoints are at or after its last record, so recovery can
  start from either without it;
- it is not the active segment;
- no backup is copying it and no migration is streaming it to another node.
  Such a copy holds the records it still needs, and the segments it was the
  only one to need are deleted as soon as it finishes or moves past them (new
  in 1.5; before, they waited for the next checkpoint).

Deletion happens when a checkpoint is published, when a backup or migration
finishes or moves on, and when the graph is recovered at startup (new in 1.5).
The space a segment holds comes back at the first checkpoint that is at
least the second one after its last record and finds it closed. Under steady
writes with automatic checkpoints, a graph therefore keeps roughly two
checkpoint intervals of log plus part of a segment, about two to three times
`KNOTREL_WAL_CHECKPOINT_BYTES`, and more while checkpoints take longer than
writes take to fill an interval. What delays the
space: a long-running backup or migration of the graph; a checkpoint that
failed (the server logs it and the next one deletes the segments); and, with
`KNOTREL_WAL_CHECKPOINT_BYTES=0`, the absence of on-demand checkpoints. A
graph that stops writing keeps the log written since its older kept
checkpoint, which is needed to recover from it.

**Recovery.** At startup a durable graph opens its log (a torn tail record is
truncated), restores its newest valid checkpoint and replays the later
records. Startup fails, rather than serving the graph without them, if the
log is missing, locked or corrupt, has a gap, or a record replays to a
different outcome. A checkpoint that cannot be used (another graph's, or one
over the configured limits) is passed over for the older retained one, then
for the empty graph if the log still starts at the graph's creation; when the
log no longer reaches back that far, startup fails. Recovery checks R1 (an acknowledged write and its
key survive a crash) and R2 (checkpoint, more writes, crash) run in CI on
every engine.

**Error codes.**

| Code | Status | When |
| --- | --- | --- |
| `durability_failed` | 503 | a log write or sync failed; the graph is failed until recovered from disk and serves nothing meanwhile. The outcome of the request is unknown: retry with the same key after recovery |
| `authority_mismatch` | 409 | feeder routes on a `durable` graph |
| `persistence_unavailable` | 409 | creating a `durable` graph without `KNOTREL_DATA_DIR` (also returned for persistence `snapshot` without it) |
| `idempotency_key_reused` | 422 | the key was committed on this graph with a different request (also returned by `POST /v1/graphs`) |

<a id="memory-budgets-and-residency-planned-for-140"></a>

### Bulk import (experimental, new in 1.8)

`POST /v1/graphs/{graph_id}/import` loads a whole graph into a `durable` graph
that was never written, in one request; `POST /v1/import` does the same for the
durable default graph (`KNOTREL_MODE=durable`). It is much faster than sending
the same content as batches, because the graph is built once and synced to disk
once ([ADR 0048](architecture/0048-bulk-import-of-durable-graphs.md)).

The body has one node or edge per line, as a JSON array of node IDs:

```text
["1"]
["2"]
["3"]
["1","2"]
```

```bash
curl -X POST -H 'Content-Type: application/x-ndjson' -T graph.ndjson \
  http://127.0.0.1:8080/v1/graphs/$GRAPH_ID/import
```

```json
{"graph_id":"g_...","node_count":3,"edge_count":1,"state_version":"4"}
```

- **Content.** Both ends of every edge must be listed as nodes; the order of the
  lines does not matter. A repeated node or edge (`["1","2"]` and `["2","1"]`
  are the same edge), a self-loop, a line over 1024 bytes and a body without
  nodes are refused with 422, and the message names the line where one line is
  at fault. Empty lines are ignored. All nodes and edges are enabled.
- **All or nothing.** 201 means that the complete graph is on disk and serving.
  After a refusal the graph is empty as before and can be imported again. After
  a crash at any moment it is empty or complete, never partial.
- **Only an empty graph.** A graph that was ever written, even if it is empty
  again, answers 409 `graph_already_initialized`. The graph answers reads and
  writes while the body arrives; if one of those writes changes it, the import
  is refused and the write stays.
- **No answer.** If the connection breaks, or the answer is 503
  `durability_failed` or `commit_unconfirmed`, read the graph's
  `state_version` with `GET .../stats`. `"0"` means that nothing was imported:
  send the request again. Otherwise it equals the nodes plus the edges of the
  import. After `durability_failed`, restart the server first. There is no
  `Idempotency-Key`, and repeating a successful import is refused with 409.
- **Limits.** `KNOTREL_MAX_NODES` and `KNOTREL_MAX_EDGES` apply: raise them for a
  larger graph. The body has no size limit, and the request time limit does not
  apply. If no part of the body arrives for `KNOTREL_IMPORT_STALL_TIMEOUT_MS`,
  the answer is 408 `import_stalled` and nothing changed. A gateway in front of
  the server may have limits of its own.
- **Memory.** Until it is published, the import is held in memory beside the
  graph being built, so the peak is well above the size of the finished graph:
  plan for more than three times with `compact-bfs`, whose graphs are the
  smallest, and up to twice with the other engines. With
  `KNOTREL_MEMORY_BUDGET` this is reserved in the budgets as the body arrives,
  and an import that does not fit is refused. Without a budget nothing bounds it
  but the graph limits.
- **One at a time.** The server runs one import at a time, over all graphs and
  tenants; another gets 503 `import_in_progress`. A client that sends slowly but
  steadily keeps the others waiting, so give `mutate` only to clients you trust
  with that.
- **Cluster mode.** Send it to the graph's owner. It is refused while the graph
  is moving to another node (503 `graph_moving`); an upload does not delay a
  move.

## Memory budgets and residency (experimental, new in 1.4)

**Experimental.** Decisions:
[ADR 0020](architecture/0020-memory-budgets-and-whole-graph-residency.md) and
[ADR 0023](architecture/0023-growth-reservation-and-reconciliation.md);
issue [#159](https://github.com/knotrel/knotrel/issues/159).

**Off by default.** Without `KNOTREL_MEMORY_BUDGET` the server behaves as in
1.3.0: nothing is accounted, reserved or evicted, and no request is refused
for memory. With it, the global, tenant and graph budgets bound *accounted
bytes*: each engine's report of its own allocations, plus a fixed amount per
graph and the reservations of loads, imports, restores and growing batches.
They are not an RSS limit: the cgroup or container memory limit protects the
whole process; set it above the global budget, with room for allocator
overhead and request memory.

**Defaults.** These are initial values, approved on #159; their effects are
reported in the qualification
([#188](https://github.com/knotrel/knotrel/issues/188)):
- two concurrent loads, and at most 64 queued loads;
- a cooldown of 30 s after a load;
- background eviction from 90 % of the global budget down to 80 %;
- a fixed accounted amount of 64 KiB per resident graph;
- the tenant budget defaults to the global budget, and the graph budget to
  the tenant budget.

The 64 KiB is an accounting amount, not a measurement. It stands for the
runtime's structures of a graph (registry entry, record, admission lanes and
synchronization state), which no engine counts: the engines count only the
containers they own, so nothing is counted twice. A graph's accounted bytes
are its engine's report, plus the node index that inspection keeps
(estimated per node), plus its windows, plus the 64 KiB.

**Windows (new in 1.5).** The feeder event deduplication window and, on a
`durable` graph, the idempotency window are accounted by what they hold:
the stored event identifiers, source positions, keys, request digests and
outcomes, plus their index structures
([#295](https://github.com/knotrel/knotrel/issues/295)). An empty window
counts nothing, and the deduplication window allocates its slots as events
arrive. A graph's accounted bytes therefore rise as its windows fill and
stop rising once they are full: with `KNOTREL_DEDUP_WINDOW_SIZE` at its
default of 10 000 and identifiers and positions of a few dozen bytes, a full
deduplication window counts about 2 MiB. A graph that never receives feeder
events or keyed durable requests counts nothing for its windows.

**What is reserved.** Work that adds memory reserves it first, atomically
over the graph, tenant and global budgets, and is refused before any change
if it does not fit:
- a creation reserves the empty graph's bytes;
- a feeder import reserves the bytes of the graph it built, while the
  graph's current bytes stay counted until it is replaced;
- a batch, a single operation and feeder events reserve the growth their
  engine can bound beforehand, plus the window entries they can add: one
  deduplication entry per event, and, for a request with an
  `Idempotency-Key` on a `durable` graph, its key, digest and outcomes.

A refused request changes nothing: data, revision and the feeder's cursor
are unchanged, and the same request can be sent again.

**Growth and reconciliation.** Decision:
[ADR 0023](architecture/0023-growth-reservation-and-reconciliation.md).
Before a batch, the server reserves the growth that the engine can bound
beforehand, such as new nodes and edges. After every batch, including a
partial or failed one, the graph's accounted bytes are set to the engine's
report, before any other work is admitted. On `hdt` and `cluster-forest`, a
cut can make a graph grow beyond any upfront bound (`hdt` promotes edges to
higher levels, `cluster-forest` repairs its clusters), and so can the
lifecycle operations that cut. A graph can therefore exceed a budget.

**Above budget.** While a graph, its tenant or the process is over budget:
- reads are served, and so are batches that cannot grow the graph;
- a batch that could grow it is refused (`memory_budget_exceeded` or
  `memory_busy`, see below). On `hdt` and `cluster-forest` this includes
  cuts, node deactivation, edge disablement and node removal;
- batches already running on other graphs finish, and their growth is added
  when they end;
- inactive `bounded` graphs are evicted where possible.

When nothing can be evicted (every graph is `resident`, or every `bounded`
graph is in use, in its cooldown or cannot be saved, such as an external
graph whose feeder holds its lease), the operator sees `knotrel_memory_accounted_bytes` above
`knotrel_memory_budget_bytes{scope="global"}`, `knotrel_memory_pressure` at
1, and `knotrel_memory_refusals_total` rising while growing writes are
refused; each refusal is also logged at `warn`. Reads and batches that
cannot grow go on. The total goes back under the budget only when graphs
are deleted or replaced, or when the budget is raised at the next start. No
maximum overshoot and no recovery time are promised.

**Residency.** A graph's `residency` is fixed at creation (member
`residency` of `POST /v1/graphs`): `resident` (the default, never unloaded)
or `bounded` (may be unloaded while inactive). `bounded` is accepted only for
`durable` graphs and `source_managed` graphs with persistence `snapshot`;
anything else is 422 `invalid_request`. Graphs are unloaded only with
`KNOTREL_MEMORY_BUDGET` and `KNOTREL_DATA_DIR`; otherwise `bounded` is
recorded but the graph is never unloaded. The default graph is `resident`.
The graph resource reports `residency`, `residency_state` (`resident`,
`unloading`, `unloaded` or `loading`) and, with a budget, `accounted_bytes`.

- **Eviction.** A background thread unloads inactive `bounded` graphs, least
  recently used first and outside their cooldown, while accounted bytes are
  above the high watermark (or a tenant is over its budget), down to the low
  watermark. It runs after work that may have grown a graph and every
  second. A load with no other way to make room may also evict.
- **What is saved first.** A `durable` graph is always recoverable from its
  log; a checkpoint is taken first only when one is due. An
  `external/snapshot` graph gets a fresh snapshot first, and is not
  unloaded while its feeder holds an unexpired lease, while it is
  desynchronized, or before its first import if older snapshots exist.
- **Loading on demand.** A request to an unloaded graph loads it and waits,
  within the request timeout (`KNOTREL_REQUEST_TIMEOUT_MS`). Concurrent
  requests for one graph start one load and all get its outcome, success or
  the same error. A request that times out (503 `request_timeout`) neither
  cancels nor restarts the load: it finishes for the requests still waiting,
  and the graph stays resident for the next ones. At most
  `KNOTREL_MAX_CONCURRENT_LOADS` loads run at once and
  `KNOTREL_MAX_QUEUED_LOADS` wait; a further load answers `memory_busy`. A
  load whose estimate alone exceeds a budget answers `graph_too_large`, and
  one that fails answers `graph_load_failed`. The estimate is the graph's
  accounted bytes when it was last unloaded, or, after a restart, the size of
  its log and largest checkpoint or snapshot file. No load time is promised.
- **After a load.** A `durable` graph has every acknowledged mutation. An
  `external/snapshot` graph is restored from its newest snapshot as a new
  generation, `catching_up` until its feeder's barrier (read as `stale`
  until a feeder registers); its feeder session ended when it was unloaded.
- **At startup.** With a budget and a data directory, catalogued `bounded`
  graphs are registered unloaded and loaded by their first request.
  `resident` graphs are restored at startup as before: a created
  `external/snapshot` graph answers 503 `unavailable` while it restores,
  without waiting.

**Error codes.**

| Code | Status | When |
| --- | --- | --- |
| `durability_failed` | 503 | a log write or sync failed; the graph is failed until recovered from disk and serves nothing meanwhile. The outcome of the request is unknown: retry with the same key after recovery |
| `authority_mismatch` | 409 | feeder routes on a `durable` graph |
| `persistence_unavailable` | 409 | creating a `durable` graph without `KNOTREL_DATA_DIR` (also returned for persistence `snapshot` without it) |
| `idempotency_key_reused` | 422 | the key was committed on this graph with a different request (also returned by `POST /v1/graphs`) |

<a id="memory-budgets-and-residency-planned-for-140"></a>

## Memory budgets and residency (experimental, new in 1.4)

**Experimental.** Decisions:
[ADR 0020](architecture/0020-memory-budgets-and-whole-graph-residency.md) and
[ADR 0023](architecture/0023-growth-reservation-and-reconciliation.md);
issue [#159](https://github.com/knotrel/knotrel/issues/159).

**Off by default.** Without `KNOTREL_MEMORY_BUDGET` the server behaves as in
1.3.0: nothing is accounted, reserved or evicted, and no request is refused
for memory. With it, the global, tenant and graph budgets bound *accounted
bytes*: each engine's report of its own allocations, plus a fixed amount per
graph and the reservations of loads, imports, restores and growing batches.
They are not an RSS limit: the cgroup or container memory limit protects the
whole process; set it above the global budget, with room for allocator
overhead and request memory.

**Defaults.** These are initial values, approved on #159; their effects are
reported in the qualification
([#188](https://github.com/knotrel/knotrel/issues/188)):
- two concurrent loads, and at most 64 queued loads;
- a cooldown of 30 s after a load;
- background eviction from 90 % of the global budget down to 80 %;
- a fixed accounted amount of 64 KiB per resident graph;
- the tenant budget defaults to the global budget, and the graph budget to
  the tenant budget.

The 64 KiB is an accounting amount, not a measurement. It stands for the
runtime's structures of a graph (registry entry, record, admission lanes and
synchronization state), which no engine counts: the engines count only the
containers they own, so nothing is counted twice. A graph's accounted bytes
are its engine's report, plus the node index that inspection keeps
(estimated per node), plus its windows, plus the 64 KiB.

**Windows (new in 1.5).** The feeder event deduplication window and, on a
`durable` graph, the idempotency window are accounted by what they hold:
the stored event identifiers, source positions, keys, request digests and
outcomes, plus their index structures
([#295](https://github.com/knotrel/knotrel/issues/295)). An empty window
counts nothing, and the deduplication window allocates its slots as events
arrive. A graph's accounted bytes therefore rise as its windows fill and
stop rising once they are full: with `KNOTREL_DEDUP_WINDOW_SIZE` at its
default of 10 000 and identifiers and positions of a few dozen bytes, a full
deduplication window counts about 2 MiB. A graph that never receives feeder
events or keyed durable requests counts nothing for its windows.

**What is reserved.** Work that adds memory reserves it first, atomically
over the graph, tenant and global budgets, and is refused before any change
if it does not fit:
- a creation reserves the empty graph's bytes;
- a feeder import reserves the bytes of the graph it built, while the
  graph's current bytes stay counted until it is replaced;
- a batch, a single operation and feeder events reserve the growth their
  engine can bound beforehand, plus the window entries they can add: one
  deduplication entry per event, and, for a request with an
  `Idempotency-Key` on a `durable` graph, its key, digest and outcomes.

A refused request changes nothing: data, revision and the feeder's cursor
are unchanged, and the same request can be sent again.

**Growth and reconciliation.** Decision:
[ADR 0023](architecture/0023-growth-reservation-and-reconciliation.md).
Before a batch, the server reserves the growth that the engine can bound
beforehand, such as new nodes and edges. After every batch, including a
partial or failed one, the graph's accounted bytes are set to the engine's
report, before any other work is admitted. On `hdt` and `cluster-forest`, a
cut can make a graph grow beyond any upfront bound (`hdt` promotes edges to
higher levels, `cluster-forest` repairs its clusters), and so can the
lifecycle operations that cut. A graph can therefore exceed a budget.

**Above budget.** While a graph, its tenant or the process is over budget:
- reads are served, and so are batches that cannot grow the graph;
- a batch that could grow it is refused (`memory_budget_exceeded` or
  `memory_busy`, see below). On `hdt` and `cluster-forest` this includes
  cuts, node deactivation, edge disablement and node removal;
- batches already running on other graphs finish, and their growth is added
  when they end;
- inactive `bounded` graphs are evicted where possible.

When nothing can be evicted (every graph is `resident`, or every `bounded`
graph is in use, in its cooldown or cannot be saved, such as an external
graph whose feeder holds its lease), the operator sees `knotrel_memory_accounted_bytes` above
`knotrel_memory_budget_bytes{scope="global"}`, `knotrel_memory_pressure` at
1, and `knotrel_memory_refusals_total` rising while growing writes are
refused; each refusal is also logged at `warn`. Reads and batches that
cannot grow go on. The total goes back under the budget only when graphs
are deleted or replaced, or when the budget is raised at the next start. No
maximum overshoot and no recovery time are promised.

**Residency (not yet implemented).** A graph's `residency` will be fixed at creation: `resident` (never
unloaded) or `bounded` (may be unloaded while inactive). `bounded` is
accepted only for `durable` graphs and `source_managed` graphs with
persistence `snapshot`; anything else is 422. Without a budget, `bounded` is
accepted and recorded, but the graph is never unloaded. The default graph is
`resident`. The graph resource will report a `residency_state`: `resident`,
`unloading`, `unloaded` or `loading`. A request to an unloaded graph waits
for its load, within its timeout. An unloaded `source_managed` graph was
unloaded only after a fresh snapshot was published; its feeder session ended,
and after the load it is catching up until a new barrier.

**Error codes.** `memory_busy` is temporary saturation, retryable;
`graph_too_large` and `memory_budget_exceeded` do not go away by waiting.
A refusal never changes data or revision.

| Code | Status | When |
| --- | --- | --- |
| `memory_busy` | 503, with `Retry-After` | temporary saturation of the global budget: a load waited for room until the request's deadline, or no eviction could make room now; a creation, import or restore could not reserve its peak (refused before any change); a write would exceed only the global budget, or could grow a graph while only the global budget is exceeded |
| `graph_too_large` | 409 | the graph's estimate alone exceeds its graph, tenant or global budget; returned at once, without waiting |
| `memory_budget_exceeded` | 409 | a write's growth bound does not fit in its graph or tenant budget, or the write could grow a graph whose graph or tenant budget is already exceeded; nothing is applied, the revision is unchanged and reads are still served |
| `graph_load_failed` | 503 | loading the graph from disk failed; it stays unloaded and the next request tries again; other graphs are unaffected |

<a id="backup-and-restore-planned-for-140"></a>

## Backup and restore (experimental, new in 1.4)

Decision: [ADR 0021](architecture/0021-backup-restore-and-format-upgrade.md);
tracking issue [#160](https://github.com/knotrel/knotrel/issues/160). The
operator procedure is in [deployment.md](deployment.md#backup-and-restore).

Backups need `KNOTREL_BACKUP_DIR`, a directory outside `KNOTREL_DATA_DIR`;
without it every backup route answers 409 `backups_disabled`. Restores also
need `KNOTREL_DATA_DIR`. Every route needs `graph-admin` on the tenant (the
principal's, or `tenant` for a `tenant-admin`), and a tenant sees and restores
only its own backups: another tenant's backup answers 404
`backup_not_found`, like an unknown one. Routes name a backup by its
identifier inside the backup directory and never accept a filesystem path.

| Route | Result |
| --- | --- |
| `POST /v1/graphs/{graph_id}/backups` | 201: writes one backup of the graph, optional body `{"backup_id": "..."}` |
| `GET /v1/backups?graph_id=&limit=` | The tenant's complete backups, newest first (`limit` 1–1000, default 100; `truncated` when more match) |
| `GET /v1/backups?scope=cluster&graph_id=&limit=` | New in 1.8, cluster mode: the same on every node of the cluster, each backup with the nodes that hold it; 409 `cluster_discovery_disabled` without internal mutual TLS ([backups in a cluster](#backups-in-a-cluster)) |
| `GET /v1/backups/{backup_id}` | One backup, from its manifest |
| `POST /v1/backups/{backup_id}/restore` | 201: a new graph restored from the backup, optional body `{"keep_graph_id": true}` |
| `POST /v1/graphs/{graph_id}/replace` | 200: the graph's content replaced with a backup of it, body `{"backup_id": "..."}` (durable graphs; `external/snapshot` graphs new in 1.5) |

**What a backup holds.** One graph at one position, in plain files under
`<KNOTREL_BACKUP_DIR>/<backup_id>/` with a `MANIFEST` written and synced last:
a set without a manifest is incomplete, never a backup. The manifest records
the graph's record, the format version of every file, each file's length and
SHA-256, the positions and the completion time.

- A **durable** graph (`knotrel/wal`) is backed up as its newest published
  checkpoint at position C and its log records C+1..E, where E is the
  durable position read when the backup starts. Writes continue during the
  backup and are not in it; the log segments it needs are held from deletion
  until it ends. A graph without a checkpoint gets one first.
- An **`external/snapshot`** graph is backed up as its newest published
  snapshot (409 `nothing_to_back_up` without one).
- Any other graph, the default graph included, answers 409
  `backup_unsupported`.

One backup at a time per graph (409 `backup_in_progress`); a `backup_id` is
used once (409 `backup_exists`, default `<graph_id>-<unix milliseconds>`). A
failed backup removes its partial set and publishes nothing. The response is
the backup resource with `records` copied and `duration_ms`.

If the backup directory stops answering, as a network mount may, every backup
route answers 503 `unavailable` after at most
`KNOTREL_BACKUP_STALL_TIMEOUT_MS` per file operation, and the graphs go on
being served (new in 1.9). A backup that ended this way, or with
`request_timeout`, may still have been published: read it with
`GET /v1/backups/{backup_id}` before you take another.

**Backup resource.** `object: "backup"`, `backup_id`, `graph_id`, `tenant`
(`null` for the local tenant), `kind` (`durable` or `external_snapshot`),
`engine`, `checkpoint_position` and `end_position` (decimal strings),
`completed_at` (RFC 3339), `writer_version`, `files` and `size_bytes`.

**Restore.** Into a new graph owned by the backup's tenant:

1. Every file is verified (presence, length, SHA-256, decoding, format
   versions) before anything is written. A damaged set answers 422
   `backup_corrupt`, a set without a manifest 409 `backup_incomplete`, a set
   written by a newer Knotrel release (a newer major or minor version) or
   holding a file of a format version this server does not read 409
   `backup_unsupported_version`; nothing is created. A server restores
   backups of its own and older releases.
2. The graph's files are written under its new identity.
3. The graph is published in the catalog, the creation's durability point
   ([ADR 0022](architecture/0022-persistent-catalog-and-idempotent-creation.md)),
   then loaded, and the route answers 201 with the graph resource and a
   `restore` member: `backup_id`, `end_position`, `records_replayed`,
   `bytes_read` and `duration_ms`. A crash before the publication leaves an
   uncatalogued directory, which the next startup removes.

A restored durable graph is exactly at E, with its idempotency window as
recorded at E, and takes writes from there. A restored snapshot graph resumes
at the snapshot's source position, reads as `stale` until a feeder lease
covers it, and is never ready before its feeder's barrier. The restored graph
has a new `GraphId` and a new record with the backup's engine, name,
description, environment and metadata; it counts against `KNOTREL_MAX_GRAPHS`
and the tenant's quota. The backup is never changed.

`keep_graph_id: true` restores under the backup's own `GraphId`, for example
on a rebuilt node, only if no catalogued graph holds it (409
`graph_id_taken`, also while the original is being deleted). An
`Idempotency-Key` works as on `POST /v1/graphs`: restores share the tenant's
creation keys, and a retry with the same key, backup and `keep_graph_id`
answers 201 with the same graph.

**Replace.** `POST /v1/graphs/{graph_id}/replace` with `{"backup_id": "..."}`
puts a graph back to a backup of that same graph, in place (ADR 0021,
decision 6): a durable graph from a `durable` backup, and, new in 1.5, an
`external/snapshot` graph from an `external_snapshot` backup. It keeps the
`GraphId` and the record (name, metadata, engine); only the data is replaced.

1. The graph is made resident (an unloaded `bounded` graph is loaded first)
   and the restored graph's size, the backup's stored bytes, is reserved in
   the memory budgets. A refusal (409 `memory_budget_exceeded` or
   `graph_too_large`, 503 `memory_busy`) leaves the graph unchanged.
2. The backup is verified completely and staged while the graph keeps
   serving. A backup of another graph, or of another kind, answers 409
   `backup_unsupported`; a damaged one 422 `backup_corrupt`. Either way the
   graph is unchanged.
3. One exclusive job publishes it. Writes admitted before it complete
   first; later ones see the restored graph.
4. The staged files are swapped in atomically. A crash during the swap
   leaves complete files: the previous ones, which the next startup puts
   back, or the restored ones. A checkpoint or snapshot being published
   answers 409 `snapshot_in_progress` (retry). A swap that fails after
   putting the previous files back leaves the graph unchanged (503
   `unavailable`); after any other failure the graph is failed until
   restart. A replace never leaves a graph ready with content it did not
   have, an empty one included.

**Durable graph.** The restored positions are shifted past the graph's
current position P: the graph is at state version E + P + 1, so its state
version only grows and no version a client has seen is reused for different
content. The idempotency window is the one recorded at E.

**`external/snapshot` graph** (new in 1.5). The graph holds the backup's
snapshot and starts the next generation (`generation` plus one, or 409
`generation_exhausted` with nothing changed) at the snapshot's source
position, with `state_version` `"0"`, `applied_delivery_sequence` `0` and
`restored_snapshot` set. It is `catching_up`, read as `stale` while no
feeder lease covers it, and never ready before its feeder's barrier. The
feeder session and lease are kept: events of the previous generation answer
409 `stale_generation`, and the feeder resumes in the new generation after
the reported `source_position`, or replaces the graph with an import. A
later restart restores the same snapshot unless a newer one was taken.

The response is the graph resource with the `restore` report. A backup or
replace of the graph already running answers 409 `backup_in_progress`.
Format versions are covered in
[compatibility.md](compatibility.md#71-storage-format-versions): neither 1.4
nor 1.5 outside cluster mode needs a format upgrade. Take a backup before you
allow one with `KNOTREL_STORAGE_FORMAT_UPGRADE`: it is the way back to the
older release.

**No point-in-time recovery.** A backup restores to its end position only;
writes acknowledged after it are lost.

## Cluster mode (experimental, new in 1.5)

**Experimental.** Designed in
[ADR 0024](architecture/0024-whole-graph-distribution.md) to
[ADR 0032](architecture/0032-cluster-code-in-the-published-binary.md) and
tracked on [#161](https://github.com/knotrel/knotrel/issues/161). Everything
in this section is Experimental: settings, routes, answers and fields may
change in a minor release. Cluster mode covers the
[settings](#startup-configuration-and-engine-selection), the `cluster`
object of `GET /v1/info`, the creation of a graph with its placement on a
node with room, the resource routes served from the cluster catalog by any
node, the owner-only routes with the answers `graph_not_owned`,
`graph_owner_unavailable` and `commit_unconfirmed`, the planned moves of
graphs between nodes with the bounded write cutover (`graph_moving`) and the
[internal listener](#internal-listener-cluster-mode-experimental) that
carries their data, a cluster-wide tenant quota and anti-affinity, and the
[administration routes](#cluster-administration-cluster-mode-experimental)
that show the nodes and the ownership of every graph, move a graph to
another node, drain a node and adopt the graphs of a lost node. The
[cluster deployment guide](cluster-deployment.md) covers operation.

**Creating a graph.** In cluster mode the node that receives
`POST /v1/graphs` chooses the graph's owner. It keeps a `durable` graph, or
a `source_managed` graph with persistence `snapshot`, when it has room for
it under `KNOTREL_MAX_GRAPHS`, `KNOTREL_TENANT_MAX_GRAPHS` and
`KNOTREL_MEMORY_BUDGET`. Otherwise the owner is the node that advertises the
most room: persisted graphs first, counting the tenant's graphs against
each node's `KNOTREL_TENANT_MAX_GRAPHS`, then memory. With no room anywhere, the receiving node keeps the graph and
its own limits answer as in 1.4. Other graphs are always created on the
receiving node. Each node advertises its room to the others, and updates
it as its graphs come and go. A node being drained takes no new graph
([draining a node](#cluster-administration-cluster-mode-experimental)).

With `KNOTREL_CLUSTER_ANTI_AFFINITY=tenant`, the owner is instead the node
with room that holds the fewest of the tenant's graphs, the receiving node
on a tie.

On [control-plane layout 2](cluster-deployment.md#control-plane-layout-2)
(experimental, new in 1.8), where each node writes only its own etcd keys,
the receiving node always owns the graphs it creates: placement on another
node and anti-affinity do not apply, and the operator balances the cluster
with moves.

The 201 follows the owner's confirmation: the owner has created the graph
(a durable graph's empty log included). From another node, the 201 has the
same body as `GET /v1/graphs/{graph_id}` there, so `status` is `active` and
the owner's own values are absent, and the client follows 421 hints to reach
the graph's data. When the owner cannot take the graph (its tenant quota,
for example), the answer is 503 `unavailable` and the graph is not created.
When the owner does not confirm within the request timeout, the answer is
503 `unavailable` and the outcome is unknown: the owner may still create the
graph, and a retry with the same `Idempotency-Key` returns it.

The `Idempotency-Key` window is cluster-wide: a retry with the same key and
body answers 201 on the owner and 421 with the owner hint on any other node,
after waiting for a creation still in progress; a different body answers 422
`idempotency_key_reused` on every node. A creation that cannot reach the
cluster catalog, or whose node has lost its lease, answers 503
`graph_owner_unavailable` and creates nothing.

Cluster mode is off by default. Without it nothing in this section applies,
and no answer, field or header changes. With it, created graphs are spread
over several nodes, each graph owned by one node at a time. The default
graph stays local to each node, and its routes never give the answers
below.

**Which graphs can move:** `durable` graphs and `source_managed` graphs with
persistence `snapshot`. `standalone` graphs and `source_managed` graphs
without persistence stay on their node: a `source_managed` graph with
persistence `none` keeps nothing to move, and its feeder would rebuild it
anyway. A move of such a graph is refused before it opens, so nothing is
recorded in the cluster catalog and the graph keeps serving writes on its
owner; asked to cut such a graph over, the source answers 409
`graph_not_movable`. A `source_managed` graph that is not initialized or
is desynchronized cannot move either, with the same answer.

**Where each route is served.**

- Any node serves the resource routes (`GET /v1/graphs`, and `GET`, `PATCH`
  and `DELETE /v1/graphs/{graph_id}`) from the cluster catalog. Listing is
  cluster-wide within the tenant.
  The record (`revision`, `name`, `description`, `environment`,
  `metadata`) is the catalog's, so every node returns the same one and
  `If-Match` works on any node. `status`, `residency_state` and
  `accounted_bytes` are the owner's own values only on the owner. On another
  node `status` is `loading` until the creation is confirmed and `active`
  afterwards (a failed graph shows `failed` only on its owner),
  `residency_state` is `resident`, and `accounted_bytes` is absent. On
  [control-plane layout 2](cluster-deployment.md#control-plane-layout-2)
  (new in 1.8) `PATCH` and `DELETE` change the catalog only on the graph's
  owner, and answer 421 `graph_not_owned` with the owner hint elsewhere.
- `DELETE` marks the graph deleted in the catalog, after which no node
  serves it (404). On the owner the graph is then deleted at once (204, or
  202 while admitted work drains). Elsewhere the answer is 202 and the owner
  completes the deletion, unless no node holds the graph, in which case the
  answering node removes it (204). A deletion while the graph is moving
  answers 503 `graph_moving`.
- When the cluster catalog cannot be read, the resource routes answer 503
  `graph_owner_unavailable` and change nothing.
- Only the owner serves a created graph's data, feeder, snapshot and backup
  routes.
- A restarted node serves its graphs again once it has rejoined the cluster;
  until then their owner-only routes answer 503 `graph_owner_unavailable`.
  A graph whose deletion was marked for that node while it was down is
  deleted when it restarts. A copy that the cluster catalog has given to
  another node in the meantime is kept on disk but never served again by the
  old node, which answers 421 `graph_not_owned` for it. A copy the cluster
  catalog no longer lists at all, such as a graph deleted through another
  node while no node held it, is also kept on disk and never served: a
  missing entry never deletes data, so the operator removes such a copy.
- Authentication, the role check and the lookup in the tenant's scope come
  first, as today. A graph outside the tenant's scope answers 404
  `graph_not_found` on every node.

**Answers on the routes of created graphs.**

| Code | Status | When | Applied? | What the client does |
| --- | --- | --- | --- | --- |
| `graph_not_owned` | 421 | The cluster catalog, as this node reads it, names another owner | **No**, for this attempt (an earlier attempt with the same `Idempotency-Key` may have applied) | Send the same request, writes included, to `owner.url`. Follow at most three hints, and stop on a hint that names the node that gave it, or the same node as the previous hint with an epoch not higher than that hint's |
| `graph_moving` | 503, with `Retry-After` | The graph is in the write cutover of a planned move: writes, and imports, events and gaps of a `source_managed` graph (feeder sessions, heartbeats and barriers are still served). Also `replace` while a move is open, and the new owner's answer until it takes over | **No**, for this attempt (an earlier attempt with the same `Idempotency-Key` may have applied) | Retry after `Retry-After`. The next answer may be 421 with the new owner |
| `graph_owner_unavailable` | 503 | This node cannot answer for the graph: its owner is lost, or this node has lost its lease or cannot reach the cluster catalog | **No**, not by this node. An earlier attempt sent to another node keeps an unknown outcome | Retry later, on this or another node |
| `commit_unconfirmed` | 503 | The owner lost its lease after applying the change (after the log sync, for a durable graph) and before the answer | **Unknown**: the write may be committed | As after a timeout. For a durable graph, retry with the same `Idempotency-Key` on the current owner: the original outcome is returned, and the write applies at most once |

A 421 body adds an `owner` object to the usual error body:

```json
{"result":"error","code":"graph_not_owned","message":"...",
 "owner":{"node":"n2","url":"https://n2.example:8080","epoch":"7"}}
```

`url` is the client endpoint the owner's operator configured, never a value
taken from a request. The epoch is a decimal string. It grows with every
claim of the graph, and a hint may repeat it when it names the destination of
a move that has not yet taken over.

**Timeouts and lost connections** keep the 1.4 rule: the outcome is unknown,
and only a durable graph with an `Idempotency-Key` makes a retry safe. The
idempotency window moves with the graph.

**A feeder after a move** gets 421 from the old owner, then 409
`stale_instance_id` from the new one. It opens a session, resumes after
`applied_source_position` and sends a barrier, as after a restart.
`generation`, `state_version` and `applied_source_position` are preserved.
Until the barrier, the graph's sync status is not `ready`, as for a restored
snapshot. A `source_managed` graph that is uninitialized or desynchronized
cannot move.

**Backups and owner loss.** Backup directories are per node: a move does
not take a graph's backups along, and `GET /v1/backups` lists only the
receiving node's backups. To find a graph's backups, ask each node
([backups in a cluster](#backups-in-a-cluster)). A restored graph belongs to
the node that restored it and counts against
`KNOTREL_CLUSTER_TENANT_MAX_GRAPHS`, like a created one. (In 1.5 to 1.8 a graph
restored on a cluster node was not entered in the cluster catalog, so every
request for it answered 503; restore the backup again on 1.9.) A restore that
keeps the identity of a graph still in the cluster catalog answers 409
`graph_id_taken`. A graph whose owner is lost comes back
only on a node given that owner's data
([adoption](#cluster-administration-cluster-mode-experimental)), or it can be
deleted from any node
([ADR 0031](architecture/0031-owner-loss-and-catalog-cleanup.md)). A
`standalone` graph is gone when its owner restarts, as in 1.4, and it keeps
its content through a brief loss of contact with the cluster catalog.

**Quotas.** `KNOTREL_TENANT_MAX_GRAPHS` and `KNOTREL_MAX_GRAPHS` keep
counting each node's graphs. `KNOTREL_CLUSTER_TENANT_MAX_GRAPHS` limits a
tenant's graphs in the whole cluster: a creation over it answers 409
`graph_quota_exceeded`, the same answer as the tenant quota of a single node,
and creates nothing.

**Settings and instance information.** The `KNOTREL_CLUSTER*` variables
are listed with the other
[startup settings](#startup-configuration-and-engine-selection). In cluster
mode `GET /v1/info` adds this node's identifier and advertised client URL;
the internal listener is never shown:

```json
{"cluster":{"node":"n1","url":"https://n1.example:8080"}}
```

Without cluster mode the `cluster` object is absent.

### Cluster readiness (cluster mode, Experimental)

New in 1.8. `/ready` describes the node and its default graph, as in 1.4,
and does not look at the cluster. `GET /ready/cluster` answers whether the
node serves its graphs: 200 `{"status":"ready","reasons":[]}` only when
`/ready` answers 200 and none of these reasons holds:

| Reason | Meaning |
| --- | --- |
| `no_lease` | The node holds no valid node lease, so it serves no graph: it has not joined the cluster yet, its lease expired, or it left the cluster at the end of a graceful shutdown. |
| `etcd_unreachable` | The node's last join or lease renewal did not reach etcd. The node may still serve its graphs until its lease ends, but it can neither renew the lease nor claim graphs, and it cannot find the owners of other graphs. |
| `claiming` | Since it started, the node has not finished completing or aborting its moves and claiming its graphs again. |
| `cutover_stuck` | A move from this node is in a write cutover that outlasted `KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS`, or whose outcome is not known yet, so the graph's writes keep getting 503 `graph_moving`. |
| `excluded` | Only on [control-plane layout 2](cluster-deployment.md#control-plane-layout-2): the operator excluded this node (etcd revoked its write role). It serves and writes nothing, `/ready` answers 503 `unavailable`, and it stays so until it is restarted after being admitted again. |
| `internal_listener` | New in 1.9. The node's internal listener (`KNOTREL_CLUSTER_INTERNAL_LISTEN`) is not open, usually because another process has its address; the node logs why and tries again every 5 seconds. The node still serves its graphs without replicas, but other nodes can neither copy its graphs nor follow them as replicas. |

Otherwise it answers 503. `status` is then the state `/ready` reports when
`/ready` is not ready (`draining`, for example), and otherwise the first
reason; `reasons` lists every reason that holds, in the order of the table:

```json
{"status":"claiming","reasons":["claiming"]}
{"status":"no_lease","reasons":["no_lease","etcd_unreachable"]}
{"status":"draining","reasons":["no_lease"]}
{"status":"unavailable","reasons":["no_lease"]}
```

The last one is a node that stopped because etcd authentication was turned
off unexpectedly: `/ready` then answers `unavailable` (see
[`KNOTREL_CLUSTER_ETCD_AUTH`](#startup-configuration-and-engine-selection)).

Treat any `status` other than `ready`, and any reason not in the table, as
not ready: later releases may add reasons. No reason names a graph or a
tenant.

The route is a probe, like `/ready`: it needs no role beyond the probe's,
takes no graph lock or admission permit, never calls etcd (the reasons are
what the node last learned, at most one lease renewal old), carries
`Cache-Control: no-store`, is not rate limited, and is answered while the
node drains. Outside cluster mode it answers as `/ready`, with an empty
`reasons` list. Use it to wait for a restarted node in a
[rolling restart](cluster-deployment.md#rolling-restarts-and-upgrades), and as
the readiness probe of an orchestrator in cluster mode. Keep `/ready` where a
probe must not depend on etcd.

### Cluster administration (cluster mode, Experimental)

The routes under `/v1/cluster/` show the cluster as the cluster catalog
records it, move graphs between nodes, drain nodes, and bring back a lost
node's graphs. They exist only in cluster mode: without it these paths are
unknown (404), as in 1.4. Any node answers them, for every node and every
tenant (on [control-plane layout 2](cluster-deployment.md#control-plane-layout-2),
new in 1.8, a drain is recorded or ended only by the drained node, a move
requested only by the graph's owner and withdrawn only by its destination;
elsewhere these routes answer 421 `wrong_node`, and the message names the
node). With authentication they need the `cluster-admin` role, and they are
recorded by the `changes` audit level. Without authentication, like every
other route, they are open to whoever reaches the client listener.

| Route | Answer |
| --- | --- |
| `GET /v1/cluster/nodes` | The registered nodes, in identifier order, with the capacity each advertises for placement and its drain |
| `GET /v1/cluster/graphs` | One page of every tenant's graphs, in identifier order, with their owner; `limit` (1 to 1000, default 100) and `after` (the previous page's `next_after`) |
| `GET /v1/cluster/graphs/{graph_id}` | One graph, with its ownership claim, its planned move and its move request |
| `POST /v1/cluster/graphs/{graph_id}/move` | Requests a move of the graph to another node: 202 with the request |
| `DELETE /v1/cluster/graphs/{graph_id}/move` | Withdraws the graph's move request: 204 |
| `POST /v1/cluster/nodes/{node}/drain` | Drains the node: it takes no new graph and moves its graphs away; 202 with the drain |
| `DELETE /v1/cluster/nodes/{node}/drain` | Ends the node's drain: 204 |
| `POST /v1/cluster/graphs/{graph_id}/adopt` | Sent to a node started on a lost owner's data: makes it the graph's owner; 200 |
| `POST /v1/cluster/graphs/{graph_id}/promote` | New in 1.9. Sent to the node of a replica: [makes it the owner](#making-a-replica-the-owner) of a graph whose owner is lost; 200 |
| `GET /v1/cluster/copies` | The copies of graphs the receiving node keeps without serving them |
| `DELETE /v1/cluster/copies/{graph_id}` | Removes one of those copies from the receiving node: 204 |
| `POST /v1/cluster/copies/{graph_id}/release` | New in 1.9: a new graph with the content of a quarantined copy on the receiving node: 201 |

A node is listed while its lease is alive. A node that stopped, crashed or
lost contact with the cluster catalog drops out of the list until it joins
again:

```json
{"nodes":[{"node":"n1","url":"https://n1.example:8080",
  "capacity":{"graphs":3,"kept_copies":0,"max_graphs":16,"tenant_max_graphs":16,
   "memory_budget":null,"memory_used":0},
  "replicas":0,"drain":null}]}
```

`capacity` counts the node's persisted graphs (`graphs`) and the copies it
keeps without serving them (`kept_copies`, listed by `GET /v1/cluster/copies`
on that node) against its `KNOTREL_MAX_GRAPHS` and, with
`KNOTREL_MEMORY_BUDGET`, its accounted memory in bytes, rounded up to a
mebibyte. A kept copy is not one of the node's graphs, but it uses one of the
`KNOTREL_MAX_GRAPHS` places until it is removed, so new graphs are placed on
the node only while `graphs` plus `kept_copies` is below `max_graphs`.
`tenant_max_graphs` is the node's `KNOTREL_TENANT_MAX_GRAPHS`: a graph goes
to the node only while its tenant has fewer graphs there; `null` when the
node does not advertise it, and then not counted. `capacity`
is `null` for a node that advertises nothing this release can read. `replicas`,
new in 1.9, counts the replicas that the node keeps of other nodes' graphs. `drain` is `null` unless the node is being
drained (see below).

The graph listing includes graphs still being created (`loading`) and graphs
being deleted (`deleting`); it shows no record fields such as `name` or
`metadata`. One graph adds its claim, its move and its move request:

```json
{"id":"g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90","tenant":"acme",
 "owner":"n1","owner_registered":true,"epoch":"3","state":"active",
 "movable":true,"claim":{"node":"n1","epoch":"3"},
 "move":{"source":"n1","destination":"n2","epoch":"3","state":"copying"},
 "move_request":{"source":"n1","destination":"n2",
  "requested_at":"2026-12-07T10:15:00Z","state":"pending","reason":null},
 "replication":null}
```

| Field | Meaning |
| --- | --- |
| `tenant` | The owning tenant; `null` for the local tenant of a server without authentication |
| `owner` | The node that owns the graph, or is about to claim it |
| `owner_registered` | Whether the owner is listed by `GET /v1/cluster/nodes`. When it is not, the graph is unavailable until the owner returns, or until it is adopted by another node or deleted |
| `epoch` | The ownership epoch, a decimal string: it grows with every claim, and is `"0"` before the first |
| `state` | `loading` until the owner confirms the creation, `active` afterwards, `deleting` once a deletion is marked |
| `movable` | Whether the graph can move: `durable` graphs, and `source_managed` graphs with persistence `snapshot` |
| `claim` | The live claim, or `null` when no node holds one: the owner is lost or restarting, has not claimed the graph yet, or released it in a move |
| `move` | The graph's planned move, or `null`: `copying` while the destination copies, `cutover` while the source's writes are stopped, then `committed` (the destination owns the graph) or `aborted` (the source keeps it) |
| `move_request` | The graph's move request, or `null`: `pending` until the graph is on the destination, when the request goes away; `failed`, with its `reason`, when the move failed and the graph stayed where it was |

| `replication` | New in 1.9: the graph's [replicas](#replicating-a-graph-cluster-mode-experimental-new-in-19), or `null` without any |

Ask the owner of a replicated graph for its `replication`, since only the owner
knows how far the replicas are:

```json
{"ack":"in_sync","min_in_sync":2,"in_sync":["n1","n2"],
 "accepts_writes":true,"position":"48210",
 "replicas":[{"node":"n2","in_sync":true,"leaving":false,"synced":"48210",
  "applied":"48210","confirmed_ms_ago":12}]}
```

`in_sync` names the nodes that must confirm a write, and `accepts_writes` says
whether the owner takes writes now. `position` is the end of the owner's log; a
replica is behind by the difference from its `synced`, which is on its disk.
`applied` is how far it has the graph in memory: `null` means that the node has
no memory for the graph and only stores its log. `leaving` is `true` while
another node takes the replica's place, because its node is being drained. On another node,
`accepts_writes`, `position` and the last three fields of a replica are `null`.

The values of one graph are read one after another, so during a move they
may disagree for a moment. Every answer has `Cache-Control: no-store`. When
the cluster catalog cannot be read, the answer is 503
`cluster_unavailable`. An unknown or malformed graph identifier answers 404
`graph_not_found`, and a malformed `after` 422 `invalid_cursor`.

**Moving a graph.** To move a graph to another node, send the destination's
identifier, as `GET /v1/cluster/nodes` lists it, to any node:

```bash
curl -X POST http://n3.example:8080/v1/cluster/graphs/g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90/move \
  -H 'content-type: application/json' -d '{"destination":"n2"}'
```

The answer, 202, is the recorded request. Room for the graph is reserved on
the destination from its advertised capacity, so creations placed meanwhile
do not take it. The reservation counts one graph, not memory: the cluster
catalog does not know a graph's size, so the destination checks its memory
budget when it takes the graph over. The destination then moves the graph on its own, within
about a second: it copies the graph while the owner keeps serving it, pauses
the graph's writes for at most the cutover bound
(`KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS`) to take it over, and removes the
request. Follow it on `GET /v1/cluster/graphs/{graph_id}`: `move_request`
while it waits, `move` while it runs, then `owner`. Clients that send
requests to the old owner afterwards get 421 `graph_not_owned` with the new
owner's address. A destination moves the graphs requested to it one at a
time.

If the move fails, the graph stays with its owner, and the request stays
with `state` `failed` and the `reason`; its reserved room is released. A new
request replaces it, and `DELETE /v1/cluster/graphs/{graph_id}/move`
withdraws it. A pending request is withdrawn the same way until the
destination begins the move; after that, the move ends on its own, moved or
not.

If the destination stops before the move commits, the graph stays with its
owner; if its writes were paused, the owner serves them again once the cutover
bound has passed. The request stays `pending` and keeps its reserved room, and
the destination starts the move again from the beginning when it is back. If
`move` is `null`, you can withdraw the request to prevent that; on
[control-plane layout 2](cluster-deployment.md#control-plane-layout-2) only the
destination accepts the withdrawal, so not while it is stopped.

A move is refused with 409 `move_refused`, and the message says why, when
the graph is not `active`, cannot move (`movable` is `false`), is on the
destination already, or has a move under way or requested; or when the
destination is not registered, is being drained, advertises no capacity this
node can read, or has no room left. A graph that does not fit the destination's memory budget
fails the move. A body that is
not `{"destination": "<node>"}` answers 422 `invalid_request`. When the
cluster catalog cannot be reached the answer is 503 `cluster_unavailable`
and nothing was recorded; when the answer was lost it is 503 `unavailable`,
and reading the graph tells whether the request was recorded.

A node records its capacity in the cluster catalog again whenever it changes.
If the destination does so while your request is being recorded, the server
reads the cluster again and repeats the request on what it finds: at most three
attempts, all begun within half of `KNOTREL_REQUEST_TIMEOUT_MS`. It does not
repeat a request whose outcome is unknown, or once the graph has another owner.
When the attempts run out, the answer is 409 `move_refused` with "the cluster
changed meanwhile"; nothing was recorded, and you can send the request again.

**Draining a node.** Before stopping a node for good, or for maintenance,
drain it: send its identifier to any node.

```bash
curl -X POST http://n3.example:8080/v1/cluster/nodes/n1/drain
```

The answer, 202, is the drain:

```json
{"node":"n1","requested_at":"2026-12-07T10:15:00Z","force":false}
```

From then on no new graph goes to the node. Creations sent to it are placed
on other nodes; a graph that stays on the node that receives it (persistence
`none`), or one for which no other node has room, answers 503
`graph_owner_unavailable`, so send it to another node. Moves to the node are
refused with 409 `move_refused`.

The node then requests a move for each of its graphs, on its own, about
every five seconds, to the other node with the most room for the graph's
tenant (counting each node's `KNOTREL_TENANT_MAX_GRAPHS`), and the
destinations carry the moves out as above, each one graph at a time. Follow
the drain on `GET /v1/cluster/nodes`, where the node's `capacity.graphs`
falls to 0, and each graph on `GET /v1/cluster/graphs/{graph_id}`. Once a
move is committed and the destination serves the graph, the drained node
deletes its copy of the graph. A move that fails stays `failed` on its
graph, with the reason; withdraw it and the drain requests the move again. When no other node has room, the graphs wait.

New in 1.9: a [replicated graph](#replicating-a-graph-cluster-mode-experimental-new-in-19)
goes to one of its replicas, and the replicas on the drained node are moved to
other nodes: each new replica is in sync before the old one is removed, so the
graph never has fewer copies in sync than before. A replica that no other node can take
stays, for example in a cluster of two nodes, and so does the graph if none of
its replicas is in sync. **Before you stop the node**, check that its
`replicas` on `GET /v1/cluster/nodes` is 0 as well.

A graph that cannot move (`movable` is `false`: `in_memory` graphs, and
`source_managed` graphs without snapshots) stays, so the node never empties.
`{"force": true}` deletes such graphs instead, with their data: this cannot
be undone. Use it only when those graphs can be lost or rebuilt elsewhere,
for example `in_memory` graphs that clients fill again, or `source_managed`
graphs whose source can feed a new graph. Sending the drain again changes
`force` and keeps the first `requested_at`.

The drain stays after the node is empty, so that nothing is placed there
until it stops. `DELETE /v1/cluster/nodes/{node}/drain` ends it: the node
takes new graphs again, and moves already requested go on (withdraw them to
stop them). Ending a drain that does not exist also answers 204.

An unknown or malformed node identifier answers 404 `cluster_node_not_found`,
and a body other than `{"force": <boolean>}` or none answers 422
`invalid_request`. When the cluster catalog cannot be reached the answer is
503 `cluster_unavailable` and nothing changed; when the answer was lost it is
503 `unavailable`, and `GET /v1/cluster/nodes` tells whether it changed.

**When a node is lost.** Nothing moves a graph on its own. While its owner
is gone, a graph answers 503 `graph_owner_unavailable` on every node, and
`GET /v1/cluster/graphs` shows it with `owner_registered` `false`. There are
three ways out:

- Start the node again, on its data directory and with the same
  `KNOTREL_CLUSTER_NODE_ID`, on the same host or another one. It serves its
  graphs again on its own.
- Adopt its graphs on another node identifier. First make sure the old
  process is stopped for good, or its volume detached: Knotrel cannot check
  that, and two processes writing the same graph lose data. Then start a
  node with a new `KNOTREL_CLUSTER_NODE_ID` on the lost node's data
  directory (its volume attached, or its files copied there), and send
  `POST /v1/cluster/graphs/{graph_id}/adopt` to that node for each graph it
  lists as `foreign` on `GET /v1/cluster/copies`. Each adopted graph is
  owned and served by that node, with the lost node's data.
- Delete the graph from any node with `DELETE /v1/graphs/{graph_id}`. Its
  data is lost.

```bash
curl -X POST http://n3.example:8080/v1/cluster/graphs/g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90/adopt
```

```json
{"id":"g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90","owner":"n3","epoch":"4"}
```

The node adopts a copy only when the cluster catalog names the node that
recorded it as the graph's owner, that owner is not registered, and the
copy has the graph's newest claim, so a copy taken before a later move or
claim is refused. It cannot tell the owner's final files from an earlier
snapshot of the same volume taken under the same claim: attach the volume
as the owner left it. A refusal answers 409 `adoption_refused` and says
why. When the answer is lost (503 `unavailable`), send the request again:
it is accepted until the node owns the graph.

On control-plane layout 2 (new in 1.8), only the operator tool writes the
adoption record ([ADR 0047](architecture/0047-operator-records-by-epoch.md)
decision 2). Assign the adoption to the receiving node with the operator
tool first (`knotrel-server cluster assign-adoption <graph_id> <node> --yes`, see [cluster operations](cluster-operations.md#commands)). Until then the route answers 409 `adoption_not_assigned`: the
node's transaction requires the record naming it, so it attempts no
take-over and changes nothing.

**Copies kept without serving them.** A node keeps a graph's files without
serving them when the cluster catalog gave the graph to another node, names
a claim its copy does not know, or no longer has the graph (for example
after the node was pointed at another etcd cluster). Such a copy is
`quarantined`: it is never served or adopted again. A copy recorded by
another node is `foreign` until it is adopted. `GET /v1/cluster/copies`
lists both kinds for the node that receives it, unlike the other routes
here, which answer for the whole cluster:

```json
{"node":"n3","copies":[{"id":"g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90",
  "tenant":"acme","state":"foreign","recorded_by":"n1","epoch":"3"}],
 "set_aside":[]}
```

`set_aside`, new in 1.9, lists what the node keeps of
[replicas](#replicating-a-graph-cluster-mode-experimental-new-in-19) that it no
longer uses. Knotrel never reads these files again and never deletes them:
remove them yourself once you do not need them. Each has the graph's `id`, the
`path` below the node's data directory, its size in `bytes`, and a `kind`:

- `writes`: writes of this node that the graph's new owner did not have, for
  example after a promotion that accepted data loss;
- `replica`: a whole replica that had more writes than the new owner;
- `orphan`: the replica of a graph that was not in the cluster catalog when the
  node started, because it was deleted meanwhile or the catalog was lost.

`DELETE /v1/cluster/copies/{graph_id}`, sent to that node, deletes such a
copy's files. This deletes data and cannot be undone: a quarantined copy can
be the last copy of a graph the cluster no longer has, so keep it until you
know it is not needed. The answer is 204, or 202 while work admitted on the
copy finishes. A graph the node serves, or one it keeps no such copy of,
answers 404 `graph_not_found`; delete a served graph with
`DELETE /v1/graphs/{graph_id}`.

`POST /v1/cluster/copies/{graph_id}/release` (new in 1.9), sent to that node,
makes a new graph from a `quarantined` copy, for example to look at writes
that only this copy has:

```json
{"object":"graph","id":"g_5c1e7f20-3b9d-4a68-8e57-9f0a1b2c3d4e","mode":"durable",
 "release":{"copy_of":"g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90","recorded_by":"n1",
  "epoch":"3","generation":null,"position":"41870","truncated_bytes":0,"duration_ms":912}}
```

(The other fields of the graph resource are left out here.)

- The graph has a new identifier; the old one never comes back. It has the
  copy's tenant, name, description, environment and metadata, belongs to the
  receiving node, and counts against the tenant's quotas.
- The copy stays as it is, quarantined. Delete it once you have checked the
  new graph. Until then the content takes disk space twice.
- `release` says what came back: the node and the epoch that recorded the
  copy, and its last commit `position` (for a `source_managed` graph, the
  `generation` and state version of its newest snapshot). A `truncated_bytes`
  above 0 means that the end of the copy's log was not valid and was left out:
  usually a write a crash interrupted, but possibly damage, so compare the
  position with what you expect.
- A `source_managed` graph is not ready until its feeder synchronizes it.
- A copy that does not verify answers 422 `copy_corrupt`; a `foreign` copy
  answers 409 `release_refused`, because it can be adopted. When the disk has
  no room for a second copy the answer is 503 `unavailable`, and says so. In
  each case nothing is created.
- With an `Idempotency-Key`, a retry answers 201 with the first graph.

### Backups in a cluster

Each node uses its own `KNOTREL_BACKUP_DIR`, and a move does not take a
graph's backups along. There are two ways to restore on another node:

- **Share one backup directory** (optional, new in 1.9): mount the same
  directory on every node and name it in each `KNOTREL_BACKUP_DIR`. Every node
  then lists every backup, and any of them can restore it. Read first
  [what it needs and what it does not give](cluster-deployment.md#sharing-the-backup-directory).
- **Copy the set** to the node that will restore it
  ([how](cluster-deployment.md#restoring-a-backup-on-another-node)).

**Finding a graph's backups today.** Send `GET /v1/backups?graph_id=<id>` to
each node, at the `url` that `GET /v1/cluster/nodes` lists for it. Each node
answers with the backups in its own directory.

**Listing them from one node (new in 1.8).**
`GET /v1/backups?scope=cluster` lists a graph's backups on every node at
once, but only when the nodes talk to each other over internal mutual TLS
(`KNOTREL_CLUSTER_INTERNAL_TLS=mutual`,
[internal mutual TLS](cluster-deployment.md#internal-mutual-tls),
[ADR 0046](architecture/0046-backup-discovery-over-the-internal-listener.md)).
With `off`, `scope=cluster` answers 409 `cluster_discovery_disabled` (after
the role and tenant checks below), and the listing in the previous paragraph
is the way to go.

To find a graph's backups wherever they are, send
`GET /v1/backups?scope=cluster&graph_id=<id>` to any node. The roles are
those of every backup route: `graph-admin` on the tenant, or `tenant` with
`tenant-admin`. The role and the tenant are checked before anything else:
a refused request reads no backup and contacts no other node, and a graph
of another tenant lists nothing, like an unknown graph.

The node lists its own backups and asks every other registered node for the
tenant's, over their [internal listeners](#internal-listener-cluster-mode-experimental),
all at once and each within 5 seconds. The answer:

```json
{
  "backups": [
    {"object": "backup", "backup_id": "g_…-1765958400000", "graph_id": "g_…", "node": "n2", "nodes": ["n2"], "…": "…"}
  ],
  "truncated": false,
  "partial": true,
  "nodes": [
    {"node": "n1", "status": "listed"},
    {"node": "n2", "status": "listed"},
    {"node": "n3", "status": "unreachable"}
  ]
}
```

- `backups` are newest first, across all nodes, cut at `limit`
  (`truncated` when more match). Each has the backup resource's fields,
  `nodes`, every node that holds it (new in 1.9), and `node`, one of them:
  the answering node if it has it. The same set on several nodes is one
  entry; different sets with one name are separate entries.
- `nodes` names every node asked, this one included, with its status:
  `listed`; `backups_disabled` (no backup directory, so no backups);
  `unreachable` (no answer within 5 seconds, from the node or from this
  node's own backup directory, or its internal listener refused the
  connection); `failed` (an error, such as a backup directory
  that cannot be read, or an answer that is not a valid listing; none of its
  entries is kept).
- `partial` is `true` when a node is `unreachable` or `failed`: its backups
  may be missing. Ask again once it is back.
- A node whose cluster lease has expired is no longer registered, so it is
  neither asked nor listed, and the listing does not say it is missing. Check
  `GET /v1/cluster/nodes` when you expect a node's backups.

Without cluster mode, `scope=cluster` answers 422 `invalid_request`; without
internal mutual TLS, 409 `cluster_discovery_disabled`. A node
without a backup directory answers this scope too, and lists the others. If
the cluster catalog cannot be read, the answer is 503 `cluster_unavailable`.

**Restoring a backup listed on another node.** A restore reads the node's
own backup directory, so send `POST /v1/backups/{backup_id}/restore` to a
node named in `nodes` (its client URL is the `url` that
`GET /v1/cluster/nodes` lists). The
restored graph is a new graph, created on that node. Keeping the original
identifier (`keep_graph_id`) is refused while the graph is still in the
cluster catalog, as on a single node. To restore on a node that does not hold
the backup, or to replace a graph whose owner does not hold it, share the
backup directory or copy the set, as above. Nodes never send each other backup
files.

### Internal listener (cluster mode, Experimental)

In cluster mode each node also listens on `KNOTREL_CLUSTER_INTERNAL_LISTEN`
for the data of planned moves between nodes
([ADR 0029](architecture/0029-migration-transport-trust-boundary.md)) and,
from 1.8, for the backup listing of
[backups in a cluster](#backups-in-a-cluster), which it serves only with
internal mutual TLS. Its
routes are for cluster nodes only, are described in a separate
specification, [openapi-internal.yaml](openapi-internal.yaml), and may change
between releases. The listener serves no client route, clients never need
it, and it is never named in a hint or in `GET /v1/info`. Other nodes reach
it at `KNOTREL_CLUSTER_INTERNAL_ADVERTISE_URL`: over plain `http://` with
`KNOTREL_CLUSTER_INTERNAL_TLS=off` (the default), over `https://` with
`mutual`.

With `mutual` (new in 1.8,
[ADR 0034](architecture/0034-internal-listener-mutual-tls.md)), the listener
accepts only TLS 1.3 connections whose client certificate is signed by the
internal CA, and on every request checks that the certificate identifies the
node the request comes from: valid for the host of that node's live
registered internal URL, with no wildcard name, and valid for no other live
registration's host ([ADR 0033](architecture/0033-node-identity-and-certificate-binding.md)).
For a transfer, that node is the destination the request names, which the
catalog's migration record must also name. Any other certificate answers 403
`transfer_refused` and writes the audit event `internal_peer_refused`; a
connection without a valid certificate fails its handshake. The connecting
node checks the listener's certificate against the host of the node it
means to reach the same way, and never falls back to plain HTTP. The
transfer token stays as a second factor. Knotrel then meets the peer
authentication and confidentiality conditions below itself; reachability,
the protected control plane and the bounded clock rate stay deployment
conditions, and the internal CA must sign only Knotrel node certificates.

With `off`, the listener does not authenticate its peers. A supported
deployment guarantees, through its infrastructure:

- **Reachability.** Only cluster nodes can reach the internal listener,
  through a network policy, a private network with no other tenants, or an
  interface only the nodes share.
- **Peer authentication.** Each end of a connection to the internal listener
  is an authorized cluster node, for example through the mutual TLS
  identities of a service mesh.
- **Confidentiality and integrity in transit.** Graph data is encrypted and
  protected against modification between nodes, by mesh mutual TLS or an
  encrypted overlay such as WireGuard or IPsec.
- **A protected control plane.** etcd is a dedicated cluster, reachable only
  over TLS with client certificates, and its client CA signs only Knotrel
  node certificates. Any node holding such a certificate can write any
  Knotrel key and read the transfer tokens.
- **Bounded clock rate.** Node clocks may differ, but their rates stay within
  the drift margin the leases assume.

A deployment that does not meet them is unsupported.

The source of a move serves a durable graph's newest checkpoint, then the
later log records. A copy is served only for a move recorded in the cluster
catalog: every request carries the move's epoch, its destination and its
transfer token, a random secret only cluster nodes can read, in the
`X-Knotrel-Transfer-Epoch`, `X-Knotrel-Transfer-Destination` and
`X-Knotrel-Transfer-Token` headers. The source checks them with the catalog
before it reads anything about the graph.

| Route | Answer |
|---|---|
| `POST /internal/v1/transfers/{graph_id}` | Opens the copy: `{"checkpoint_position": "<decimal>"}` |
| `GET /internal/v1/transfers/{graph_id}/checkpoint` | The checkpoint, `application/octet-stream` |
| `GET /internal/v1/transfers/{graph_id}/records?after=<n>` | The next records, `application/octet-stream`; optional `up_to` and `max_bytes` (at most 4 MiB, plus one record) |
| `POST /internal/v1/transfers/{graph_id}/cutover` | The write cutover: `{"cutover_position": "<decimal>"}` |
| `GET /internal/v1/transfers/{graph_id}/image` | The snapshot a `source_managed` graph moves as, `application/octet-stream` |
| `POST /internal/v1/transfers/{graph_id}/begin` | New in 1.8, [layout 2](cluster-deployment.md#control-plane-layout-2) only: the source opens the migration record for the destination; `{"revision": "<decimal>"}` |
| `POST /internal/v1/transfers/{graph_id}/commit` | New in 1.8, layout 2 only: the source commits the move, the record at the revision of `X-Knotrel-Migration-Revision`; `{"revision": "<decimal>"}` |
| `POST /internal/v1/transfers/{graph_id}/abort` | New in 1.8, layout 2 only: the source aborts the move before the commit and clears the record; `{"revision": "<decimal>"}` |
| `POST /internal/v1/transfers/{graph_id}/clear` | New in 1.8, layout 2 only: the source clears the record once the move ended (aborted, or committed and claimed by the destination); `{}` |
| `GET /internal/v1/backups?tenant=&graph_id=&limit=` | New in 1.8: this node's backups of one tenant, metadata only (no backup file), for [backups in a cluster](#backups-in-a-cluster); no transfer headers: the asking node names itself in `X-Knotrel-Node`, and its client certificate must identify that node, else 403 `listing_refused`; 409 `cluster_discovery_disabled` with `KNOTREL_CLUSTER_INTERNAL_TLS=off` |

On control-plane layout 2 each node writes only its own keys, so the
migration record is written by the move's source. The destination, which
coordinates the move, sends the four steps the source writes to the source's
listener with the same transfer headers. `begin` opens the record with the
token the destination generated, only for a pending move request the source
recorded as the graph's owner that names that destination, at the epoch the
headers name: a node cannot make itself a move's destination. `commit` and
`abort` are written only for the open migration's token. A step repeated
after a lost answer is refused with the move's outcome. A refusal that
changed nothing is 409 `migration_conflict`, with the control plane's
conflict in the error's `conflict` field (for example
`move_request_not_found`, `migration_committed` or `revision_mismatch`) and,
for some conflicts, a `detail`. An unknown outcome is 503
`migration_outcome_unknown`, which the destination settles by reading the
record. On layout 1 these routes answer 403 `transfer_refused`, and the
destination writes the record itself.

Each of the four steps also carries the destination's signature of that
step, made with its node signing key (`KNOTREL_CLUSTER_SIGNING_KEY_FILE`), in
`X-Knotrel-Transfer-Step-Kid` (the key identifier) and
`X-Knotrel-Transfer-Step-Signature` (128 hexadecimal characters;
[ADR 0052](architecture/0052-signed-transfer-steps-on-layout-2.md)).
The signature covers the step, the cluster's layout identifier,
the graph, the epoch, the source, the destination, a digest of the token and
a revision: for `begin`, that of the pending move request it answers, so a
captured `begin` never answers a later request of the same move; otherwise
the revision the step expects. Before it reads the graph or writes anything
for the step, the source reads the destination's key record from etcd at
its current revision and accepts only an active key of that destination; in
both internal TLS modes. A `begin` repeated with the same request and token
after its move ended is refused with 409 `migration_conflict`
(`migration_aborted`). A
missing, malformed or wrong signature, another node's key, a retired or
revoked key, or a signature of another step answers 403 `transfer_refused`;
a source that cannot read etcd answers 503 `transfer_unavailable` and never
skips the check. The other transfer routes, the cutover included, carry no
signature: they rely on the token, as on layout 1. The destination writes its token to
the move's intent file in its data directory (readable by its user only)
before `begin`, so that after a restart it can still have the source abort
the move.

A durable graph moves as its newest checkpoint and the later log records:
the first three routes, then the cutover. A `source_managed` graph with
persistence `snapshot` has no log and moves as one snapshot: the cutover
takes it once the feeder's admitted writes have ended and answers its
identifier as P, then the image route serves it. The snapshot carries the
graph's generation, `state_version`, `applied_source_position` and applied
delivery sequence, so they continue on the new owner. A graph that is not
initialized or is desynchronized has no snapshot to move: its cutover is
refused with 409 `graph_not_movable` before its writes stop.

The cutover route stops the source's writes to the graph: later writes get
503 `graph_moving` with `Retry-After`, while reads are still served. For a
`source_managed` graph the writes are the feeder's imports, events and gaps;
feeder sessions, heartbeats and barriers are still served, so the feeder's
lease does not run out during the cutover. The
source waits for the writes it already admitted, up to the cutover bound
(`KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS`), then records the final position P in
the catalog and answers it. Asking again answers the same position. If the
admitted writes outlast the bound, the move is aborted and writes resume.
Once the move is committed, the source stops serving the graph, reads
included, releases its claim, and deletes its copy once the destination has
claimed the graph; once it is aborted, writes resume. While the catalog cannot be read, writes stay suspended.

A refusal uses the error object of the client API: 400
`invalid_transfer_request`, 403 `transfer_refused` (no recorded move
matches, or, with internal mutual TLS, the client certificate does not
identify the destination), 409 `graph_not_served`, `graph_not_durable`, `graph_not_movable`,
`no_checkpoint`, `transfer_gap` (the records asked for are no longer kept:
the destination copies again) or `move_ended` (the move was aborted or committed, or the
source no longer owns the graph; from the image route, also while the move
is still copying), and 503 `transfer_unavailable` (also while the cutover
position is not recorded yet, or the snapshot cannot be read now). A move
starts with `POST /v1/cluster/graphs/{graph_id}/move` or a drain
([cluster administration](#cluster-administration-cluster-mode-experimental)).

## Inspection (opt-in)

Four read-only routes let a client discover nodes and edges without knowing
their IDs, for example the operational console's data browser. They are
enabled with `KNOTREL_INSPECTION=true`. When it is off (the default) every
route answers 409 `inspection_disabled` before admission (a request whose
query string is invalid gets its 422 `invalid_request` first, because the
query is parsed before the switch is checked), and the server keeps no extra
state. `GET /v1/info` adds `"inspection": true` when it is
on.

| Route | Result |
| --- | --- |
| `GET /v1/nodes?after=&limit=&state=` | Nodes in ascending numeric ID |
| `GET /v1/nodes/{node}` | One node: `active` and registered `degree` |
| `GET /v1/nodes/{node}/edges?after=&limit=&state=` | The node's incident edges with `enabled` and `effective` |
| `GET /v1/edges?after_source=&after_target=&limit=&state=` | Every edge once, as `source < target` |

IDs are JSON strings, exact over the whole u64 range. `limit` is 1–1000
(default 100). Node `state` is `all`, `active` or `inactive`. Edge `state` is
`all`, `enabled`, `disabled`, `effective` or `ineffective`. Without lifecycle
support every node is active and every edge enabled and effective. Unknown or
repeated parameters, malformed IDs and out-of-range values get 422
`invalid_request`; a `{node}` path segment that does not percent-decode to
UTF-8 (for example `%FF`) is a malformed ID too, except that it gets 409
`inspection_disabled` when inspection is off. An unregistered `{node}` gets
404 `unknown_node`.

Example:

```text
GET /v1/nodes?limit=2
200 {"nodes":[{"node":"2","active":true,"degree":2},
              {"node":"7","active":true,"degree":0}],"next_after":"7"}
GET /v1/nodes/2/edges?state=ineffective
200 {"node":{"node":"2","active":true,"degree":2},
     "edges":[{"neighbor":"3","enabled":true,"effective":false}],"next_after":null}
```

**Order and cursors.** Nodes are ordered by ID. Incident edges are ordered by
neighbor in the engine's stable incidence order: ascending neighbor ID with
lifecycle support, neighbor registration order without it. `/v1/edges`
orders by `source`, then by `source`'s incidence order. A non-null
`next_after` (or `next_after_source` and `next_after_target`) is the cursor of
the next page; `null` means the traversal is complete. A cursor is a
position, not a token: it never expires and stays valid after the element it
names is removed. The exception is plain `compact-bfs`, where an incidence
cursor must name a registered node (nodes are never removed there);
otherwise the route answers 422 `invalid_cursor`.

**Consistency.** Each page is computed under one acquisition of the shared
graph lock, and its version headers (`ETag`, `X-Knotrel-*`) describe that
instant. Pages are **not** a snapshot:

- an element present for the whole traversal is returned exactly once;
- elements added or removed meanwhile may or may not appear;
- when `X-Knotrel-Instance-Id` or `X-Knotrel-Generation` changes between
  pages, the traversal spans different graphs, so restart it.

**Bounded work.** A page examines at most 10 000 nodes or incidences (the
scan budget), so a selective filter cannot hold the lock for long. Such a page
can hold fewer than `limit` items while its cursor is non-null; keep
following the cursor. A page costs `O(log V)` to position plus at most the
budget, independent of graph size. Node detail is `O(1)` expected.

**Engines and modes.**

- Node listing and node detail work with every engine. `ett` and `hdt`, and
  `cluster-forest` without lifecycle support, keep no per-node adjacency: they
  report `degree: null` and answer 409 `inspection_unsupported` for incident
  and edge listing. With lifecycle, `cluster-forest` answers them from the
  topology catalog like `compact-bfs`.
- The routes use the same bounded admission, blocking worker and shared lock as
  `GET /v1/stats` (job kind `inspect` in the metrics), with no readiness gate.
- They are available in both modes and never mutate. Responses carry
  `Cache-Control: no-store`, except the 422 query errors, which are returned
  before the request reaches the inspection path (these routes are
  experimental; the header may be added to them in a minor release).

**Costs.** Only with inspection enabled, the service keeps an ordered set of
registered node IDs and, for plain `compact-bfs`, an index→ID vector used to
list neighbors (8 bytes per node). Registering or removing a node updates
them in `O(log V)`; links between existing nodes and flag changes do not
touch them. Imports build them off-lock before publication. With inspection
disabled the server keeps neither. Measurements:
[console inspection costs](console-inspection-costs.md).

## Graph identity, versioning and coherent response headers

Knotrel exposes explicit graph identity and version metadata on single operations
(`POST /v1/operations`, see "Single operations" for which outcomes), batch
responses (`POST /v1/batch`), live stats snapshots (`GET /v1/stats`), the
inspection reads (`GET /v1/nodes`, `/v1/nodes/{node}`, `/v1/nodes/{node}/edges`,
`/v1/edges`), atomic import responses (`POST /v1/feeder/import`), and the feeder
events, gap and barrier responses (including partial failures). Feeder session
and heartbeat responses, `/v1/info`, the probes and `/metrics` carry none; the
instance ID is also in `GET /v1/info` (`instance_id`, source-managed mode).
All query results and their accompanying metadata headers are captured under the
**same** graph lock acquisition boundary; the server never executes a query and
subsequently reacquires the lock to read metadata.

### Identity and version concepts

These concepts remain strictly distinct:

1. **`instance_id` (`X-Knotrel-Instance-Id`):**
   An ephemeral process incarnation identifier (format: `srv-<pid>-<nanos>-<counter>`)
   generated fresh at process startup. It changes on every start or restart,
   including separate server instances constructed from cloned configuration.
   In source-managed mode, every feeder request must supply this token; requests
   bearing an old `instance_id` from a previous server incarnation are rejected
   immediately with HTTP 409 `stale_instance_id`.

2. **`graph_id` (`X-Knotrel-Graph-Id`):**
   The single supported logical graph identifier, always `"default"`. Knotrel is a
   single-graph connectivity accelerator and does not implement dynamic multi-graph
   routing. Feeder payloads specifying any `graph_id` other than `"default"` are
   rejected with HTTP 400 `invalid_graph_id` without touching the graph.

3. **`generation` (`X-Knotrel-Generation`):**
   A monotonic 64-bit integer (`u64`) identifying the published baseline/rebuild
   lineage. It is `0` in standalone mode or before initial import, becomes `1`
   on the first atomic baseline import, and increments monotonically ($g \to g + 1$)
   on each subsequent atomic replacement.
   **Generation exhaustion:** If the generation counter reaches `u64::MAX`,
   subsequent replacement imports are rejected with HTTP 409 `generation_exhausted`
   without arithmetic overflow or wrapping, leaving live graph state untouched.

4. **`state_version` (`X-Knotrel-State-Version`):**
   An arbitrary-precision decimal local revision counter (`"0"`, `"1"`, `"2"`, ...),
   stored internally as little-endian digits without fixed-width integer wraparound.
   It starts at `"0"` on startup or upon publication of an imported graph image.
   Each effective graph mutation (`changed: true`) increments it once. Duplicate
   operations, missing-edge cuts, queries, and rejected operations never increment it.
   It counts local changes within the current published generation.

5. **`applied_source_position` (`X-Knotrel-Source-Position`):**
   An opaque UTF-8 cursor string (1 to 256 bytes) identifying the applied prefix
   of the authoritative external source stream. The server enforces the bound
   in bytes on every source position it accepts (event `source_position` and
   `prev_source_position`, import `source_position`, `barrier_source_position`)
   and refuses other values with 422 `invalid_request`; a multibyte string can
   exceed 256 bytes with fewer than 256 characters. The bound is checked at the
   request's existing validation step, so an earlier failure takes precedence:
   on events, after the session, lease, generation, initialization,
   desynchronization, `source_id` and `source_epoch` checks (a request with a
   different `source_epoch` and a bad position desynchronizes with 409
   `source_epoch_mismatch`); on a barrier, after the session, lease,
   generation, initialization, desynchronization and recovery-fence checks
   and before the sequence and position comparisons; on an import, after the instance and
   `graph_id` checks and before the session checks. OpenAPI's
   `minLength`/`maxLength` count characters and are a looser approximation. Knotrel never interprets this string
   as an integer, never parses its internal structure, and never compares cursors
   lexicographically.
   **HTTP safety:** In HTTP headers (`X-Knotrel-Source-Position` and `ETag`),
   source cursors are safely RFC 3986 percent-encoded (all characters other than
   `[a-zA-Z0-9\-_~]` are encoded as `%XX`). This prevents header injection,
   CRLF smuggling, and token delimiter collisions (such as dots or commas).

6. **`sync_status` (`X-Knotrel-Sync-Status`):**
   Reports current feeder synchronization status: `uninitialized`, `loading`,
   `catching_up`, `ready`, `stale`, or `desynchronized`.
   After an import the status is `catching_up` until a matching barrier
   verifies the stream (`ready`); see "Ordered incremental event stream and gap
   declaration".

### Replacement precondition exposure (`ETag` and `If-Match`)

Every query response, batch response, stats snapshot, and import publication returns
an `ETag` header formatted as:

```http
ETag: "<generation>.<state_version>.<percent_encoded_source_position>"
```

Example: `ETag: "1.0.pos-10"` (or `ETag: "1.0.0%2F16B3740"` when the cursor contains delimiters such as `/`), or `ETag: "0.15."` (in standalone mode where generation is 0 and source position is omitted).

This `ETag` is directly usable as the mandatory composite `If-Match` header when
performing an atomic replacement import (`POST /v1/feeder/import` with `mode: "replace"`).
The token guarantees that:
- Replacement succeeds only if the live graph remains exactly at the expected
  generation, state version, and applied source position.
- If any mutation or replacement occurred concurrently, or if the server restarted
  with a new `instance_id`, the token becomes stale and replacement is rejected with
  HTTP 412 `precondition_failed` or HTTP 409 `stale_instance_id`.

## Ordered incremental event stream and gap declaration

In source-managed mode (`KNOTREL_MODE=source_managed`), graph state advances solely
through authoritative feeder events. Direct mutations (`POST /v1/operations` with `link`/`cut`/`add_node`
and mutating batches) are rejected with HTTP 409 `direct_mutation_disabled`.

### Incremental update batches (`POST /v1/feeder/events`)

The feeder streams ordered incremental updates and progress events in batches of 1 to 1024 events.
Requests must include `Content-Type: application/json` and the mandatory `X-Knotrel-Instance-Id` header.

#### Envelope schema

```json
{
  "instance_id": "srv-12345678-1234-1234-1234-123456789abc",
  "graph_id": "default",
  "generation": 1,
  "feeder_session_id": "feeder-session-1",
  "feeder_epoch": 1,
  "source_id": "pg-cluster-prod-01",
  "source_epoch": "ep-1",
  "events": [
    {
      "event_id": "evt-001",
      "delivery_sequence": 1,
      "prev_delivery_sequence": 0,
      "source_position": "pos-01",
      "prev_source_position": "pos-00",
      "op": "link",
      "source": "1",
      "target": "2"
    },
    {
      "event_id": "evt-002",
      "delivery_sequence": 2,
      "prev_delivery_sequence": 1,
      "source_position": "pos-02",
      "prev_source_position": "pos-01",
      "op": "progress"
    }
  ]
}
```

#### Event operations

Each event specifies exactly one graph operation or progress marker:
- `add_node`: registers an isolated vertex (`{"op": "add_node", "node": "1"}`).
- `link`: inserts an undirected edge between `source` and `target`.
- `cut`: removes an undirected edge between `source` and `target`.
- `progress`: non-mutating source progress checkpoint (`{"op": "progress"}`).

With lifecycle support, three further operations are accepted. Every event
keeps the envelope fields above:

| `op` | Required | Forbidden |
| --- | --- | --- |
| `set_node_active` | `node`, `active` | `source`, `target`, `enabled` |
| `set_edge_enabled` | `source`, `target`, `enabled` | `node`, `active` |
| `remove_node` | `node` | `source`, `target`, `active`, `enabled` |

`add_node`, `link`, `cut` and `progress` must not carry `active` or `enabled`:
422 `invalid_request`, whatever the setting. With lifecycle support off, an
event using one of the three new operations rejects the whole request with 409
`topology_lifecycle_disabled` before any event is applied. The check runs in
the per-event prevalidation under the graph lock, after the session,
generation and source checks, in event order together with `invalid_request`
(the first failing event decides). Domain errors of lifecycle events
(`unknown_node`, `unknown_edge`, `self_loop`) follow invariant 6 below: 422
with the domain code for a single-event request, `partial_failure` with outer
code `event_failed` for a multi-event request. `remove_node` of an absent node
is an applied no-op.

#### Invariants and validation

1. **Standalone rejection:** Standalone servers reject feeder endpoints with HTTP 409 `mode_conflict`.
2. **Instance & session fencing:** Validates `instance_id` (409 `stale_instance_id`), `graph_id == "default"` (400 `invalid_graph_id`), `generation` (409 `stale_generation`), active feeder lease (`feeder_session_id` and `feeder_epoch`, 409 `fenced_feeder_session`), and unexpired lease (409 `lease_expired`).
3. **Source lineage binding:** `source_id` and `source_epoch` must match the baseline established at import. A `source_id` mismatch returns 409 `source_mismatch` without changing state; a `source_epoch` mismatch returns 409 `source_epoch_mismatch` and transitions the service to `desynchronized`.
4. **Sequence continuity and gaps:** Batch events must be contiguously ordered ($D_i = D_{prev} + 1$). The first event must satisfy $D_{prev} == D_{applied}$. A future sequence returns HTTP 409 `out_of_order_sequence` without changing state; a wrong `prev_source_position` returns 409 `source_predecessor_mismatch` and transitions the service to `desynchronized`.
5. **Bounded deduplication:** A dual-index ring buffer (default 10,000 entries, configurable via `KNOTREL_DEDUP_WINDOW_SIZE` from 1 to 1,000,000) provides deterministic retry protection:
   - **Exact duplicate retry:** Resending a retained sequence with identical `event_id` and canonical payload returns HTTP 200 `already_applied` (`result: "duplicate"`). Local revision and topology are untouched. The canonical payload is the operation type, the normalized endpoints and, for lifecycle events, the flag value; a retry that changes the operation or the flag is a conflicting duplicate.
   - **Conflicting duplicate:** Resending a retained sequence with different payload or `event_id`, or reusing an active `event_id` at a new sequence, returns HTTP 409 `conflicting_duplicate` and permanently transitions sync status to `desynchronized`.
   - **Evicted duplicate:** Retrying an event evicted from the window ($D \le D_{applied} - W$) returns HTTP 409 `unverifiable_duplicate`. State is preserved without desynchronization.
   - **Evicted event ID reuse:** An event ID evicted from the window can be reused fresh at $D_{applied} + 1$.
6. **Fail-fast batch semantics:** Processing stops at the first failing event (e.g. self-loop, capacity limit, `unknown_node` or `unknown_edge` 422, or a sequence/duplicate 409). Feeder events have no query operation and no 404 outcome. Whole-request checks (fencing, generation, source lineage, and every event's shape and bounds) run before any event is applied. The already committed prefix remains applied in memory (not durably); a multi-event partial failure reports `failed_batch_index`, `failed_delivery_sequence`, `failed_event_id`, and current applied frontier. Uncommitted events are not recorded in the deduplication window and may be retried at $D_{applied} + 1$ with corrected payload. The full failure matrix, including timeout and capacity outcomes, is in `integration-contract.md` §9.3.
7. **Sequence boundary behavior and checked arithmetic:** Delivery sequences are represented as unsigned 64-bit integers (`u64`). When $D_{applied} = \text{u64::MAX}$, checked arithmetic (`checked_add(1)`) prevents integer overflow panics. Because the wire protocol bounds delivery sequence to `u64`, no wire event can supply a sequence strictly greater than `u64::MAX` ($2^{64}$ is unrepresentable). Consequently, valid retained retries of sequence `u64::MAX` within the deduplication window return HTTP 200 `already_applied` (`result: "duplicate"`), while wrapped sequences ($D = 0$) or older evicted sequences are rejected with HTTP 409 `unverifiable_duplicate` without state mutation. The internal `SequenceExhausted` error variant acts as a defensive guard for checked sequence increments and is unreachable over the wire without protocol extensions beyond `u64`.
8. **No-op & progress tracking:** No-op mutations (e.g. linking existing edges) and `progress` events advance `applied_source_position` and delivery sequence without incrementing `state_version`.
9. **Desynchronized state event rejection:** If the graph transitions to `desynchronized` (due to declared gap, conflicting duplicate, predecessor mismatch, or source epoch mismatch), subsequent event submissions are rejected under lock with HTTP 409 `graph_desynchronized` without mutating topology, revision, delivery sequence, source position, or deduplication state. Diagnostic `/stats` remains available. Recovery requires an atomic rebuild via `POST /v1/feeder/import` (mode `replace`).

### Declared unrepairable gap (`POST /v1/feeder/gap`)

When the feeder experiences unrecoverable source data loss (e.g. truncated WAL or expired event retention), it declares an explicit gap:

```json
{
  "instance_id": "srv-12345678-1234-1234-1234-123456789abc",
  "graph_id": "default",
  "generation": 1,
  "feeder_session_id": "feeder-session-1",
  "feeder_epoch": 1,
  "failed_delivery_sequence": 1500,
  "reason": "PostgreSQL replication slot WAL removed"
}
```

- Returns HTTP 200 `{"result": "gap_acknowledged", "status": "desynchronized"}`.
- Transitions sync status to `desynchronized`.
- Subsequent queries return HTTP 503 `desynchronized`.
- Feeder heartbeats renew session lease but probe reports `desynchronized`.
- Live graph state remains intact in memory for diagnostics; recovery requires an atomic graph replacement via `POST /v1/feeder/import`.

### Synchronization barrier verification (`POST /v1/feeder/barrier`)

In source-managed mode, the feeder declares synchronization completion at barrier position $B$ ($D_{barrier}, P_{barrier}$) via `POST /v1/feeder/barrier`. The barrier is strictly verification-only:
- It **never** mutates graph topology.
- It **never** advances `applied_source_position` or `delivery_sequence`.
- It asserts under the graph lock that Knotrel has ingested and applied all events up to sequence $D_B$ and cursor $P_B$.

#### Request envelope schema

```json
{
  "instance_id": "srv-12345678-1234-1234-1234-123456789abc",
  "graph_id": "default",
  "generation": 1,
  "feeder_session_id": "feeder-session-1",
  "feeder_epoch": 1,
  "barrier_delivery_sequence": 102,
  "barrier_source_position": "0/16B3800"
}
```

- **Headers:** `Content-Type: application/json` and mandatory `X-Knotrel-Instance-Id: <instance_id>`.
- `barrier_delivery_sequence`: required unsigned 64-bit integer ($D_B$).
- `barrier_source_position`: optional string cursor ($P_B$), 1 to 256 bytes of UTF-8 when present (otherwise 422 `invalid_request`). If omitted, only delivery sequence $D_B$ is validated.

#### Precondition checks (Evaluated under graph lock)

1. **Operating mode:** Standalone servers reject the request with HTTP 409 `mode_conflict`.
2. **Instance identity:** Request `instance_id` must match live server incarnation; mismatch returns HTTP 409 `stale_instance_id`.
3. **Graph identity:** `graph_id` must equal `"default"`; any other ID returns HTTP 400 `invalid_graph_id`.
4. **Feeder ownership & fencing:** `feeder_session_id` and `feeder_epoch` must match the active registered lease. Mismatches return HTTP 409 `fenced_feeder_session`.
5. **Monotonic lease expiry:** Current monotonic time must not exceed `lease_deadline`. Expired lease returns HTTP 409 `lease_expired`.
6. **Generation check:** Request `generation` must match live published generation; mismatch returns HTTP 409 `stale_generation`.
7. **Worker health:** Permanent worker failure returns HTTP 503 `unavailable`.
8. **Recovery fence:** after a lease expiry, a barrier under `feeder_epoch <= last_expired_epoch` returns HTTP 409 `fenced_feeder_session`, whatever its sequence and position (see below).

#### Error precedence

When a barrier meets several rejection conditions, the first in this order
decides the response. Every rejection leaves the graph, the applied sequence
and position, the synchronization status and `/ready` unchanged.

1. Operating mode: `409 mode_conflict`.
2. `X-Knotrel-Instance-Id` header, then (after the body is parsed) body
   `instance_id`: `409 stale_instance_id`.
3. `graph_id`: `400 invalid_graph_id`.
4. Service availability and the feeder data lane: `503 unavailable`, `503 busy`.
5. Permanent worker failure (B6): `503 unavailable`.
6. Session and lease: `409 session_required`, then `409 fenced_feeder_session`
   (session or epoch mismatch), then `409 lease_expired`.
7. Generation: `409 stale_generation`.
8. Uninitialized or initial loading (B3, B4): `409 graph_uninitialized`.
9. Desynchronized (B5): `409 graph_desynchronized`.
10. Recovery fence (`feeder_epoch <= last_expired_epoch`): `409 fenced_feeder_session`.
11. `barrier_source_position` outside 1 to 256 bytes: `422 invalid_request`.
12. Premature sequence (B8): `409 barrier_not_reached`.
13. Older sequence (B9): `409 superseded_barrier`.
14. Position mismatch at equal sequence (B7): `409 barrier_position_mismatch`.
15. Exact match (B1, B2): `200`.

Before v1.0.0 the recovery fence came after B8, B9 and B7, so a fenced
barrier with a wrong sequence or position got `barrier_not_reached`,
`superseded_barrier` or `barrier_position_mismatch`. The reorder is an
approved v1.0.0 exception
([compatibility.md](compatibility.md#3-what-compatible-means)).

#### Barrier Decision Table (B1 through B9)

Under the graph mutex, $(D_B, P_B)$ is matched against live frontier $(D_{applied}, P_{applied})$:

| Case | Sequence Condition | Position Condition | Current Sync State | Outcome & HTTP Response | Resulting Sync State |
|---|---|---|---|---|---|
| **B1: Exact Match (Restores Ready)** | $D_B == D_{applied}$ | $P_B == P_{applied}$ | `CatchingUp` or `Stale` (published $g > 0$) | **`200 OK`** (`result: "synchronized"`, `status: "ready"`) | Transitions to **`Ready`** |
| **B2: Exact Match (Affirms Ready)** | $D_B == D_{applied}$ | $P_B == P_{applied}$ | `Ready` (published $g > 0$) | **`200 OK`** (`result: "already_synchronized"`, `status: "ready"`) | Remains **`Ready`** |
| **B3: Exact Match While Uninitialized** | $D_B == D_{applied}$ | $P_B == P_{applied}$ | `Uninitialized` ($g == 0$) | **`409 Conflict`** (`code: "graph_uninitialized"`) | Remains **`Uninitialized`** |
| **B4: Exact Match While Initial Loading** | $D_B == D_{applied}$ | $P_B == P_{applied}$ | `Loading` (initial baseline, $g == 0$) | **`409 Conflict`** (`code: "graph_uninitialized"`) | Remains **`Loading`** |
| **B5: Exact Match While Desynchronized** | $D_B == D_{applied}$ | $P_B == P_{applied}$ | `Desynchronized` | **`409 Conflict`** (`code: "graph_desynchronized"`) | Remains **`Desynchronized`** |
| **B6: Exact Match While Failed** | $D_B == D_{applied}$ | $P_B == P_{applied}$ | `Failed` | **`503 Service Unavailable`** (`code: "unavailable"`) | Remains **`Failed`** |
| **B7: Position Mismatch at Equal Sequence** | $D_B == D_{applied}$ | $P_B \ne P_{applied}$ | Any | **`409 Conflict`** (`code: "barrier_position_mismatch"`) | **Unchanged** |
| **B8: Premature Sequence** | $D_B > D_{applied}$ | Any | Any | **`409 Conflict`** (`code: "barrier_not_reached"`) | **Unchanged** |
| **B9: Older Sequence (Conservative Rejection)** | $D_B < D_{applied}$ | Any | Any | **`409 Conflict`** (`code: "superseded_barrier"`) | **Unchanged** |

#### Heartbeat lease renewal versus synchronization proof

- When a feeder lease expires, Knotrel transitions to `Stale`.
- A subsequent heartbeat (`POST /v1/feeder/heartbeat`) extends the monotonic lease deadline and returns HTTP 200, but **does not restore `Ready`**. The server remains in `Stale`.
- Readiness returns to `Ready` **only** upon a successful barrier declaration (Case B1).
- Heartbeats **never** clear `Desynchronized`, `Uninitialized`, `Loading`, `CatchingUp`, or `Failed` states.

#### Recovery fencing across lease expiry and session takeover

In-flight barriers from a superseded, disconnected, or expired feeder session cannot corrupt live synchronization state:
- **Recovery fencing across lease expiry:** If a lease expired, Knotrel records the expired epoch (`last_expired_epoch`). Even if the same feeder re-extends the lease via heartbeat, any barrier submitted under `feeder_epoch <= last_expired_epoch` is rejected with HTTP 409 `fenced_feeder_session`, whatever its sequence and position (the fence precedes B8, B9 and B7). Readiness recovery from `Stale` strictly requires registering a newly incremented epoch (`POST /v1/feeder/session` with `feeder_epoch > last_expired_epoch`) and submitting fresh barrier verification proof.
- **Session takeover fencing:** If a session takeover occurred, incoming barrier requests bearing an older `feeder_epoch` fail precondition checks with HTTP 409 `fenced_feeder_session`.
- **Superseded sequence:** If new events were ingested by the active session, the applied delivery sequence has advanced ($D_{applied} > D_B$), causing older barriers to be conservatively rejected under Case B9 with HTTP 409 `superseded_barrier`.
- In all cases, live graph topology, sequence, cursor, and synchronization status remain strictly untouched.

## External feeder operational lifecycle and recovery

### Operational monitoring

Operators and feeder processes monitor Knotrel instances through four primary HTTP endpoints:
1. **Liveness (`GET /health`):** Returns HTTP 200 `OK` as long as the HTTP listener and background worker threads are running. Liveness probes should not restart instances merely because synchronization is in progress.
2. **Readiness (`GET /ready`):** Returns HTTP 200 when `status == "ready"` (or standalone server is initialized). Returns HTTP 503 during `uninitialized`, `loading`, `catching_up`, `stale`, `desynchronized`, `draining`, or `unavailable`. Load balancers and service meshes must direct query traffic only to ready instances.
3. **Instance Discovery (`GET /v1/info`):** In source-managed mode returns `instance_id` and `mode: "source_managed"` in addition to the effective settings (both fields are absent in standalone mode). No endpoint reports the server software version. Feeders poll `/v1/info` to discover ephemeral server instance IDs and detect process restarts.
4. **Live Statistics (`GET /v1/stats`):** Returns live topology cardinality (`node_count`, `edge_count`, and with lifecycle support `active_node_count`, `enabled_edge_count`, `effective_edge_count`), graph limits, and current synchronization metadata (`generation`, `state_version`, `source_position`, `sync_status`). The `ETag` header exposes the exact `<generation>.<state_version>.<percent_encoded_source_position>` token required for optimistic concurrency on replacement imports (`mode: "replace"`).

### Standard synchronization lifecycle

A protocol-compliant feeder coordinates synchronization using the following sequence:
```
1. Discover:    GET /v1/info                     -> Read ephemeral instance_id
2. Lease:       POST /v1/feeder/session          -> Acquire session lease (epoch 1)
3. Keepalive:   POST /v1/feeder/heartbeat        -> Background worker ticks at lease_duration / 3
4. Baseline:    POST /v1/feeder/import           -> Upload snapshot S (mode "create_only")
5. Stream:      POST /v1/feeder/events           -> Stream ordered updates (D = 1..N)
6. Promote:     POST /v1/feeder/barrier          -> Assert high-water mark B (status -> "ready")
7. Incremental: POST /v1/feeder/events           -> Continuous steady-state updates
```

### Recovery procedures

Because Knotrel maintains volatile, in-memory graph state without local persistent storage:
1. **Server restart or process crash:**
   - The newly started Knotrel instance generates a fresh `instance_id` and starts with `sync_status: "uninitialized"`.
   - Existing feeder connections receive HTTP 409 `stale_instance_id`.
   - The feeder must rediscover the new `instance_id` via `GET /v1/info` and perform a clean initial rebuild (`mode: "create_only"`).
2. **Feeder lease expiry:**
   - When a network partition or feeder pause causes the lease deadline to pass, Knotrel transitions to `stale` (and `/ready` returns HTTP 503).
   - Feeder heartbeats renew the lease deadline but keep status `stale`.
   - To restore `ready`, the feeder must register a bumped `feeder_epoch > last_expired_epoch` and declare barrier proof matching the current source position.
3. **Declared gap or unrecoverable desynchronization:**
   - When source history is lost (or after declaring `POST /v1/feeder/gap`), Knotrel enters `desynchronized`.
   - To recover, the feeder reads the current `ETag` via `GET /v1/stats` and submits an atomic replacement import via `POST /v1/feeder/import` (`mode: "replace"`, `If-Match: "<etag>"`).
   - Once the replacement snapshot is published, the feeder replays contiguous events and declares a fresh barrier to restore `ready`.

### Executable examples and tooling

- **Reference Feeder:** Build and execute the full integration lifecycle against a real child server process:
  ```bash
  cargo build --bin knotrel-server --example external_feeder
  cargo run --example external_feeder -- --spawn-server
  ```
  Exercises server discovery, observable heartbeat lease renewals, baseline snapshot import, post-snapshot catch-up event streaming, barrier promotion, independent oracle verification, local fault proxy response drop recovery, and crash/rebuild recovery.
- **Reproducible Measurements:** Run automated end-to-end benchmarks with separated pure query timing, independent BFS ground-truth verification, sampled maximum process RSS (polled every 25ms; brief transient allocations between sampling intervals may not be captured) alongside final sampled process RSS, and statistical aggregation across repeated runs:
  ```bash
  cargo build --bin knotrel-server --example measure_e2e
  ./scripts/measure-e2e.sh small
  # For release performance benchmarks with repeated runs:
  ./scripts/measure-e2e.sh --release --runs 3 medium
  ```
  Individual measurement reports are retained with timestamps in `target/measurements/` without overwriting prior evidence.

## Graph resources (experimental, new in 1.3)

Implemented by [#155](https://github.com/knotrel/knotrel/issues/155) (first
part: the resource routes) under
[ADR 0015](architecture/0015-graph-runtime-and-registry.md) and
[ADR 0017](architecture/0017-authentication-and-trust-boundary.md). Experimental:
routes, schemas and codes may change in a minor release. The wire contract is
in [openapi.yaml](openapi.yaml) (tag `Graphs`).

A graph resource is a graph owned by one tenant, with a descriptive record. The
routes create, list, read, update and delete graph resources. From 1.4, the
[per-graph data routes](#per-graph-data-routes-experimental-new-in-14) read
and change a created graph's content (operations, batches, stats,
inspection), and the
[per-graph feeder routes](#per-graph-feeder-routes) synchronize a
`source_managed` graph from its source.
The single-graph routes keep acting on the default graph, and their contract
is unchanged.

| Route | Role | Success |
| --- | --- | --- |
| `POST /v1/graphs` | `graph-admin` | 201, the resource, `Location`, `ETag` |
| `GET /v1/graphs?limit=&after=` | `read` | 200 `{"graphs": [...], "next_after": "g_…" \| null}` |
| `GET /v1/graphs/{graph_id}` | `read` | 200, the resource, `ETag` |
| `PATCH /v1/graphs/{graph_id}` | `graph-admin` | 200, the resource, `ETag` |
| `DELETE /v1/graphs/{graph_id}` | `graph-admin` | 204 removed, or 202 `{"status": "deleting"}` |

Every response carries `Cache-Control: no-store`. Without `KNOTREL_DATA_DIR`,
records live in memory, like graphs: **they are lost on restart**. With it,
the records of `source_managed` graphs survive restarts
([persisted graphs](#persisted-graphs-experimental-new-in-14)).

### The resource

```json
{
  "id": "g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90",
  "object": "graph",
  "tenant": "acme",
  "created_at": "2026-11-30T10:15:00Z",
  "revision": "1",
  "engine": "compact-bfs",
  "mode": "standalone",
  "authority": "direct",
  "persistence": "none",
  "status": "active",
  "name": "billing",
  "description": null,
  "environment": "staging",
  "metadata": {"team": "payments"}
}
```

| Field | Set by | Rules |
| --- | --- | --- |
| `id` | server | **Graph ID format (decision Q6):** the prefix `g_` followed by a lowercase, hyphenated UUID v4. The server generates it; clients cannot choose it and must treat it as opaque (no parsing, no ordering) |
| `object` | server | always `"graph"` |
| `tenant` | server | the owning tenant, from the authenticated identity; `null` for the local tenant (no authentication). Never taken from the request |
| `created_at` | server | RFC 3339 UTC, whole seconds; immutable |
| `revision` | server | revision of the record as a decimal string: `"1"` at creation, incremented by every change; a patch that changes nothing keeps it. Not the graph's state version |
| `engine`, `mode` | request (optional) | default to `KNOTREL_ENGINE` and `KNOTREL_MODE`; immutable. `engine` is `compact-bfs`, `ett`, `hdt` or `cluster-forest` (only the first and last with `KNOTREL_TOPOLOGY_LIFECYCLE=true`); `mode` is `standalone`, `source_managed` or `durable` (experimental, new in 1.4; [durable graphs](#durable-graphs-experimental-new-in-14)) |
| `authority` | server | experimental, new in 1.4: `direct` for a `standalone` graph, `external` for a `source_managed` one, `knotrel` for a `durable` one; immutable |
| `persistence` | request (optional) | experimental, new in 1.4: `none`, `snapshot` or `wal`, immutable. For `source_managed`, default `snapshot` with `KNOTREL_DATA_DIR` and `none` without; `snapshot` without `KNOTREL_DATA_DIR` is 409 `persistence_unavailable`. For `standalone`, only `none`. For `durable`, only `wal` (the default), and without `KNOTREL_DATA_DIR` 409 `persistence_unavailable`. Any other value is 422 `invalid_request` |
| `status` | server | `loading`, `active`, `failed` or `deleting` |
| `name` | request (optional) | UTF-8 without control characters, at most 128 bytes |
| `description` | request (optional) | UTF-8 without control characters, at most 256 bytes |
| `environment` | request (optional) | `^[a-z0-9][a-z0-9-]{0,31}$`. **Descriptive only:** it grants and isolates nothing. Isolate production with separate deployments and credentials, not with tenants or environments |
| `metadata` | request (optional) | string map, below |

Graph limits, topology lifecycle, inspection, admission lanes and the
deduplication window of a new graph follow the server configuration.

**Metadata.** At most 16 entries; keys match `^[a-z0-9][a-z0-9._-]*$` with at
most 64 bytes; values are UTF-8 without control characters, at most 256 bytes;
keys and values total at most 4096 bytes. Keys starting with `knotrel.` are
reserved and refused. Metadata is returned to every principal that may read
the graph: **do not store secrets in it**. It is not indexed: there is no
filtering by metadata (it would scan every graph of the tenant per request).
The bounds fit the snapshot format of `knotrel-storage`, so every record can
be kept in a snapshot once graph resources are snapshotted.

A violated bound answers 422 `invalid_request` with a message that names the
rule, never the value; nothing is created or changed.

### Tenant scope and authorization

The tenant that owns the graphs of a request always comes from the
authenticated principal, never from a body field, metadata or a client header:

| Situation | Tenant |
| --- | --- |
| `KNOTREL_AUTH=none` (default) | the local tenant; identity headers are ignored as everywhere |
| Principal with `X-Knotrel-Auth-Tenant: T` | `T` |
| Principal without a tenant | none: 403 `forbidden` on every graph resource route |
| `?tenant=T` from a principal holding `tenant-admin` | `T` (administrative selection, logged without identity) |
| `?tenant=T` from any other principal | 403 `forbidden`; without authentication, 422 `invalid_request` |

Order of checks: authentication (as on every route), then the operation's role
on the resolved tenant (403), then the lookup in that tenant's scope only.
**Another tenant's graph, a graph being deleted, an unknown and a malformed
identifier all answer the same 404 `graph_not_found`** with the same body, and
a missing role answers 403 whether or not the graph exists, so neither reveals
other tenants' graphs. Lists only ever show the resolved tenant's graphs.
Feeder and data roles (`feeder-control`, `feeder-data`, `import`, `mutate`,
`inspect`) grant nothing on these routes. Unlike the other routes, the graph
resource routes check the role in the handler, after the (at most 1 MiB) body
is read and before it is validated; they never take an admission slot.

### Creating

`POST /v1/graphs` with a JSON object body whose members are all optional
(`name`, `description`, `environment`, `metadata`, `engine`, `mode`,
`persistence`; any other member is 422) creates an empty graph; `{}` takes every default. A body that is
not a JSON object, such as `[]`, `null` or a string, is 422 `invalid_request`
and creates nothing. It does not wait for any graph job.

**Quotas.** Each tenant may own at most `KNOTREL_TENANT_MAX_GRAPHS` graphs
(default 16; a graph being deleted counts until it is removed), else 409
`graph_quota_exceeded`. The local tenant's graphs count too; only the default
graph is exempt. `KNOTREL_TENANT_MAX_PENDING_JOBS` and
`KNOTREL_TENANT_MAX_EXECUTING_JOBS` bound the jobs of a tenant over all its
graphs on the [per-graph data routes](#per-graph-data-routes-experimental-new-in-14).

**Idempotency.** With an `Idempotency-Key` header (1 to 64 printable ASCII
bytes, once), a retry with the same key and the same body by the same tenant
within 24 hours answers 201 with the graph the first request created (its
current record), or 404 `graph_not_found` if it was deleted since. The same key
with a different body answers 422 `idempotency_key_reused`. Failed creations
are not remembered. For a persisted graph the key is stored in the catalog with
the graph's record ([persisted graphs](#persisted-graphs-experimental-new-in-14)).
For any other graph, keys are kept in memory, at most 256 per tenant (oldest
evicted first), and lost on restart.

### Listing

`GET /v1/graphs` lists the tenant's graphs ordered by identifier text, `limit`
from 1 to 100 (default 50). Pass the previous page's `next_after` as `after`
to continue; `null` means the list is complete. `after` must be a well-formed
graph ID (422 `invalid_cursor` otherwise) but need not exist. A page reflects
the registry at one instant; graphs created or deleted between pages may or may
not appear. The default graph is never listed, nor is a graph being deleted.
A page reads graph records only, never a graph lock; it scans the registry, so
its cost grows with the number of registered graphs (bounded by tenant quotas).

### Updating

`PATCH /v1/graphs/{graph_id}` takes a JSON Merge Patch (RFC 7396,
`application/merge-patch+json` or `application/json`) of `name`, `description`,
`environment` and `metadata`. A string sets a field and `null` removes it;
inside `metadata`, a string sets a key and `null` removes it; `"metadata":
null` removes every key. In cluster mode, `replication` sets the graph's replicas
([below](#replicating-a-graph-cluster-mode-experimental-new-in-19)). Any other
member, such as `id` or `revision`, is 422.

### Replicating a graph (cluster mode, experimental, new in 1.9)

A replicated graph has copies on one or two other nodes, which follow its
owner. Its `replication` is set when the graph is created, as a member of the
body of `POST /v1/graphs`, or later with `PATCH /v1/graphs/{graph_id}`, in a
request that changes nothing else:

```json
{"replication": {"replicas": 1, "ack": "in_sync", "min_in_sync": 2}}
```

| Member | Values | Default |
| --- | --- | --- |
| `replicas` | `0`, `1` or `2` copies besides the owner's; `0`, like `"replication": null`, turns replication off | `0` |
| `ack` | `in_sync`: a write is answered once every copy in sync has it on disk. `leader`: once the owner has it on disk; losing the owner then loses the newest writes | `in_sync` |
| `min_in_sync` | from 2 to `replicas` + 1, only with `in_sync`: how many copies, the owner's included, must be in sync for the graph to take writes | `2` |

A member left out keeps its value. The resource of a replicated graph shows
`replication` with these members; the resource of any other graph does not have
it. `revision` and the `ETag` do not change with it.

- **The first copy.** Replication is on as soon as the request is answered. At
  `in_sync`, writes get 503 `replication_unavailable` until enough replicas have
  copied the graph; reads go on.
- **At creation.** The graph is created with its replicas, on the node that
  receives the request, or not at all. At `in_sync` no write is ever
  acknowledged by one copy alone. A retry with the same `Idempotency-Key`
  answers the graph it created, also if the replicas would have no place now.
  Create a graph that you want to import in bulk without replicas, and
  replicate it afterwards.
- **Losing replicas.** A replica that falls behind for longer than
  `KNOTREL_CLUSTER_REPLICA_LAG_TIMEOUT_MS` no longer counts as in sync, until it
  has caught up. Below `min_in_sync`, writes get 503 `replication_unavailable`.
  To go on without replicas, turn replication off.
- **At level `leader`**, writes get 503 `replication_lagging` while the replicas
  are at one of the limits `KNOTREL_CLUSTER_REPLICA_MAX_LAG_*`.
- **Losing the owner.** The graph is unavailable until its owner returns, or
  until the operator [makes a replica the owner](#making-a-replica-the-owner).
  Nothing does that automatically.
- **Memory.** A replica keeps the graph in memory, under the same budgets as the
  graphs that its node owns. Without room it goes on storing and confirming
  every write on disk, and reads the graph into memory again once there is room.
  The replicas of `bounded` graphs are the first to leave memory. A node without
  memory for a replica never slows the owner down.
- **Import and replace** of a replicated graph answer 409 `graph_replicated`.
  Load the graph first, and replicate it afterwards.
- **Moves.** The graph [moves](#moving-a-replicated-graph) only to one of its
  replicas.

Nothing changes, and no graph is created, when the request is refused:

| Status and code | When |
| --- | --- |
| 409 `mode_conflict` | the graph is not `durable` |
| 409 `replication_unsupported` | the server is not in cluster mode, the cluster is not on [control-plane layout 2](cluster-deployment.md#control-plane-layout-2), or a node runs an earlier release or without `KNOTREL_CLUSTER_ETCD_AUTH=password`; the message says which |
| 409 `replication_requires_mutual_tls` | the owner runs without [internal mutual TLS](cluster-deployment.md#internal-mutual-tls) |
| 409 `replication_no_placement` | too few other nodes have room, or `KNOTREL_CLUSTER_REPLICA_ZONES=required` cannot be met |
| 421 `graph_not_owned` | another node owns the graph; send the request to `owner.url` |
| 422 `invalid_request` | a value is not one of those above, or the request changes something else too |
| 503 `graph_moving` | the graph is moving to another node |

503 `unavailable` means that the outcome may not be known: read the graph, then
repeat the request if needed.

#### Moving a replicated graph

To change the owner of a replicated graph while it runs, for example before
maintenance, [request a move](#cluster-administration-cluster-mode-experimental)
to a node whose replica is in sync. Any other destination is refused with 409
`move_refused`. A [drained](#cluster-administration-cluster-mode-experimental)
node requests these moves on its own.

- **Nothing is copied,** and no acknowledged write is lost, at either `ack`
  level.
- **Writes** get 503 `graph_moving` while the replica receives the last ones and
  reads the graph from its disk. The old owner answers reads meanwhile. If this
  takes longer than `KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS` (5 s by default), the
  move fails and the old owner takes writes again: for a large graph, raise the
  setting on every node.
- **Afterwards** the old owner is a replica. At `ack` `in_sync`, writes wait
  until `min_in_sync` copies are in sync with the new owner, usually within a
  second.

#### Making a replica the owner

When the owner of a replicated graph is lost, an operator can make one of the
replicas the owner:

1. Read the graph with `GET /v1/cluster/graphs/{graph_id}`: its `epoch`, its
   replicas, and which of them are in sync.
2. Assign the promotion with the operator tool
   ([cluster operations](cluster-operations.md#assign-promotion-graph-node---accept-data-loss---yes----dry-run)).
   It is refused while the owner runs or its lease has not expired, about ten
   seconds after it stopped. If the owner must not come back, exclude it first.
3. Send the request to the node of that replica, with the role `cluster-admin`:

```bash
curl -X POST http://n2.example:8080/v1/cluster/graphs/g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90/promote \
  -H 'content-type: application/json' -d '{"node":"n2","expected_epoch":"3"}'
```

```json
{"id":"g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90","owner":"n2","epoch":"4","position":"1287","data_loss_possible":false}
```

- **No acknowledged write is lost** if the graph has `ack` `in_sync` and the
  replica is in sync. Any other replica may lack the newest writes: promoting it
  needs `"accept_data_loss": true` in the request and `--accept-data-loss` in
  the assignment, and the answer has `data_loss_possible` `true`.
- **Until the graph answers.** It gets 503 `replication_unavailable` while its
  last writes may not be on enough copies, and writes wait for `min_in_sync`
  copies in sync. To serve the graph from the promoted copy alone, turn
  replication off.
- **The old owner's return.** When the old owner starts again, its files become a
  replica of the new owner's graph, and it fetches only what it lacks. There is
  nothing to do.
- **Writes that only the old owner had** are not in the graph, and are never
  applied again. If they may have been acknowledged, the node counts them in
  `knotrel_cluster_lost_acknowledged_writes_total` and reports them in its log,
  which says where they are kept: in a `diverged-*` file of the replica, or, if
  the old owner had already written them to a snapshot, as a
  [quarantined copy](#cluster-administration-cluster-mode-experimental) of the
  whole graph. While a node keeps such a copy, its replica cannot be made the
  owner: delete it once you do not need it.
- **Another replica may know more writes** than the one you promote with
  `accept_data_loss`. At `ack` `leader` it keeps its files under
  `replicas/<graph_id>.lost-*` in its data directory and copies the graph again;
  delete that directory once you do not need it. At `in_sync` it stops and keeps
  its files; to start it again, turn replication off and on, which deletes them.
- **Refusals** answer 409 `promotion_refused`, or `promotion_not_assigned`
  without the operator's assignment, and change nothing. One reason is that this
  node's [internal listener is not open](#cluster-readiness-cluster-mode-experimental):
  no replica could follow the graph there.

### Conditional requests (`ETag` and `If-Match`)

A graph resource's `ETag` is the strong tag `"<revision>"`. It is unrelated to
the graph state `ETag` of the single-graph routes. `If-Match` is optional on
`PATCH` and `DELETE`; with it, the request applies only if one of its strong
tags equals the current revision (`*` matches any existing graph), compared
atomically with the change. Otherwise the answer is 412 `precondition_failed`
and nothing changes. Weak tags (`W/"…"`) never match.

### Deleting

`DELETE /v1/graphs/{graph_id}` makes the graph unfindable and refuses new work
at once; admitted work finishes undisturbed. The request waits up to half of
`KNOTREL_REQUEST_TIMEOUT_MS` (at most 30 s) and answers 204 when the graph is
removed, or 202 `{"status": "deleting"}` while work still drains. Either way
the graph then answers 404, and its quota slot frees when the drain completes.
There is no soft delete or undelete. The default graph cannot be deleted (it is
not a graph resource).

### Logs and metrics

Each create, effective update and delete logs one `info` line
(`event = graph_created | graph_updated | graph_deleted`, the graph ID and the
resulting revision), without subject or tenant. A full audit stream with the
actor's identity is not part of this release. Metrics add the new route
templates to the HTTP metrics; no metric carries a graph or tenant label.

## Per-graph data routes (experimental, new in 1.4)

Implemented by [#155](https://github.com/knotrel/knotrel/issues/155) (second
part, G2). Experimental: routes, schemas and codes may change in a minor
release. The wire contract is in [openapi.yaml](openapi.yaml) (tag `Graphs`).

| Route | Role | Same contract as |
| --- | --- | --- |
| `POST /v1/graphs/{graph_id}/operations` | `read`, plus `mutate` for a non-query | `POST /v1/operations` |
| `POST /v1/graphs/{graph_id}/batch` | `read`, plus `mutate` if any operation is not a query | `POST /v1/batch` |
| `GET /v1/graphs/{graph_id}/stats` | `read` | `GET /v1/stats` |
| `GET /v1/graphs/{graph_id}/nodes` | `inspect` | `GET /v1/nodes` |
| `GET /v1/graphs/{graph_id}/nodes/{node}` | `inspect` | `GET /v1/nodes/{node}` |
| `GET /v1/graphs/{graph_id}/nodes/{node}/edges` | `inspect` | `GET /v1/nodes/{node}/edges` |
| `GET /v1/graphs/{graph_id}/edges` | `inspect` | `GET /v1/edges` |
| `POST /v1/graphs/{graph_id}/import` (`durable` graphs, new in 1.8) | `mutate` | `POST /v1/import` ([bulk import](#bulk-import-experimental-new-in-18)) |
| `POST /v1/graphs/{graph_id}/snapshots` (persistence `snapshot`, [persisted graphs](#persisted-graphs-experimental-new-in-14)) | `graph-admin` | `POST /v1/snapshots` |

Each route acts on the graph `graph_id` created through `POST /v1/graphs`,
with the request bodies, responses, headers, limits, validation order and
error codes of the single-graph route it mirrors. The differences:

- **Tenant scope.** The tenant is resolved and the route's role authorized on
  it exactly as on the [graph resource routes](#tenant-scope-and-authorization),
  `tenant` parameter included, before the graph is looked up. Another
  tenant's graph, a graph being deleted, an unknown, a malformed and the
  `default` identifier all answer the same 404 `graph_not_found`, and a
  missing role answers 403 whether or not the graph exists. The roles are
  tenant-bound: a principal of tenant A gets 404 on tenant B's graphs.
- **Mutations.** A request containing an operation that is not a query also
  needs `mutate` on the tenant, checked after parsing and before admission,
  so no operation of a refused batch is applied. The graph's own `mode`
  (recorded at creation, defaulting to `KNOTREL_MODE`) decides whether
  mutations are accepted: a `source_managed` graph answers 409
  `direct_mutation_disabled`, and its queries answer like the source-managed
  default graph's (503 `uninitialized` until a baseline is imported through
  the [per-graph feeder routes](#per-graph-feeder-routes)). A `standalone` graph
  accepts mutations on a source-managed server.
- **Query parameters.** `tenant` is the only parameter read by operations,
  batch and stats (others are ignored, as on the single-graph routes); the
  inspection routes take `tenant` out and validate the rest as their
  single-graph routes do. A repeated `tenant` answers 422 `invalid_request`.
- **Headers.** `X-Knotrel-Graph-Id` is the graph's identifier. The state
  `ETag`, generation, state version, source position and sync status are the
  graph's own; a created graph's state version starts at 0. They are
  unrelated to the resource's record `ETag`.
- **Readiness.** `/ready` keeps describing the default graph. A created
  graph's readiness is its resource `status` plus, in a `source_managed`
  graph, the synchronization fields of its stats.
- **Per-graph fail-stop.** A worker panic fails only that graph: it then
  answers 409 `graph_unavailable` on these routes (and `status: failed` on
  its resource) until it is deleted, while the server, the default graph and
  the other graphs keep serving. The default graph's routes keep answering
  503 `unavailable` after a failure of the default graph.
- **Admission and tenant quotas.** Each created graph has its own admission
  lanes and query limiter, sized like the default graph's
  (`KNOTREL_MAX_PENDING_JOBS`, `KNOTREL_MAX_CONCURRENT_QUERIES`). A job also
  takes one of the tenant's `KNOTREL_TENANT_MAX_PENDING_JOBS` slots over all
  its graphs; a tenant at that quota is answered 503 `busy`, like a full lane,
  and nothing runs. Started jobs then wait for one of the tenant's
  `KNOTREL_TENANT_MAX_EXECUTING_JOBS` slots, first come first served; the
  wait counts toward the request timeout.
- **Settings.** Topology lifecycle, inspection, graph limits and the
  deduplication window follow the server configuration, as at creation.

The single-graph routes never look a graph up in the registry; their contract,
cost and readiness are unchanged.

**Metrics.** The HTTP metrics carry the route templates above (for example
`route="/v1/graphs/{graph_id}/stats"`), never a graph identifier. Operation
and job-phase observations of created graphs go into the same unlabeled
series as the default graph's; the series set follows the server's mode, so
an observation of a created graph whose mode differs from the server's is
recorded only where the server's mode has that series. A job refused by the
tenant quota is counted as
`knotrel_requests_rejected_total{reason="tenant_quota",lane="none"}`, with no
graph or tenant label, so the series count stays bounded. The graph size
gauges (`knotrel_graph_nodes`, `knotrel_graph_edges`) keep describing the
default graph.

### Per-graph feeder routes

Implemented by [#155](https://github.com/knotrel/knotrel/issues/155) (third
part, G3). Experimental, like the data routes above.

| Route | Role | Same contract as |
| --- | --- | --- |
| `POST /v1/graphs/{graph_id}/feeder/session` | `feeder-control` | `POST /v1/feeder/session` |
| `POST /v1/graphs/{graph_id}/feeder/heartbeat` | `feeder-control` | `POST /v1/feeder/heartbeat` |
| `POST /v1/graphs/{graph_id}/feeder/import` | `import` | `POST /v1/feeder/import` |
| `POST /v1/graphs/{graph_id}/feeder/events` | `feeder-data` | `POST /v1/feeder/events` |
| `POST /v1/graphs/{graph_id}/feeder/barrier` | `feeder-control` | `POST /v1/feeder/barrier` |
| `POST /v1/graphs/{graph_id}/feeder/gap` | `feeder-control` | `POST /v1/feeder/gap` |

Each route feeds the `source_managed` graph `graph_id` with the request
bodies, headers, responses, validation order, error codes and
synchronization rules of the feeder route it mirrors. Tenant scope, the 404
for every graph outside it, the per-graph fail-stop (409
`graph_unavailable`), admission and tenant quotas are those of the data
routes above. In addition:

- **Graph identifier.** The `graph_id` field of an import, events, barrier
  and gap body must equal the graph in the path, else 400
  `invalid_graph_id`; the single-graph feeder routes keep accepting only
  `default`. Responses carry the graph's identifier in `X-Knotrel-Graph-Id`
  and in the barrier response's `graph_id`.
- **Mode.** The graph's recorded mode decides: a `standalone` graph answers
  409 `mode_conflict` whatever the server's mode, and a `source_managed`
  graph accepts feeder requests on a standalone server too.
  `X-Knotrel-Instance-Id` and the body's `instance_id` are the server's
  instance, as on the single-graph routes.
- **State per graph.** Each graph has its own feeder session, lease,
  generation, delivery sequence, deduplication window and synchronization
  status; a gap or an expired lease on one graph leaves the others as they
  are.
- **Imports.** The tenant is authorized and the graph looked up before the
  import permit is taken and before any body byte is read. There is one
  import permit per server, shared by all graphs: a second concurrent import
  answers 503 `import_in_progress` whichever graph it targets. The body
  limit is `KNOTREL_MAX_IMPORT_BODY_BYTES`. A created graph's first import
  does not move `/ready` or the server's lifecycle: `/ready` keeps
  describing the default graph only.
- **Metrics.** The HTTP metrics carry these route templates. Feeder
  observations of created graphs go into the same unlabeled series as the
  default graph's; the synchronization gauges (`knotrel_sync_status`,
  last-applied age, catch-up duration) and the graph size gauges keep
  describing the default graph.
