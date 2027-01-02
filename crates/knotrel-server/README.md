# knotrel-server

HTTP API for the Knotrel dynamic connectivity engine.

[![License: ELv2](https://img.shields.io/badge/License-Elastic%202.0-blue.svg)](LICENSE.md)

`knotrel-server` provides an Axum-based HTTP transport and standalone executable for
the Knotrel in-memory dynamic graph connectivity engine ([`knotrel-core`](https://crates.io/crates/knotrel-core)).

## Features

- **Dynamic graph mutations**: Insert (`link`) and delete (`cut`) edges dynamically.
- **Exact reachability queries**: Query whether two vertices are connected (`connected`).
- **Batch execution**: Isolated batch processing via `/v1/batch` (1–1024 operations). Batch operations execute sequentially in input order under one graph-lock acquisition without concurrent interleaving: exclusive when the batch contains a mutation, shared when every operation is a query, so query-only requests can run in parallel. If an operation fails, previously completed operations are retained in graph state (no transactional rollback is provided).
- **Node and edge lifecycle (opt-in, `compact-bfs`; `cluster-forest` from 1.1)**: With `KNOTREL_TOPOLOGY_LIFECYCLE=true` (which requires `KNOTREL_ENGINE=compact-bfs` or `cluster-forest`; the server refuses to start with `ett` or `hdt`), deactivate and reactivate nodes, disable and re-enable edges without deleting them, remove nodes permanently, and inspect node and edge state. Connectivity uses only enabled edges between active nodes.
- **Inspection (opt-in, since 0.8)**: With `KNOTREL_INSPECTION=true`, read-only routes list nodes and edges with cursor paging and state filters (`GET /v1/nodes`, `/v1/nodes/{node}`, `/v1/nodes/{node}/edges`, `/v1/edges`), bounded per page and independent of graph size. They power the Knotrel console's data browser. When off (the default) the server keeps no extra state.
- **Engine selection**: Built on `knotrel-core`, configurable with Compact BFS (default), experimental Euler Tour Trees (`ett`), experimental Holm–de Lichtenberg–Thorup (`hdt`), or, from 1.1, the experimental cluster forest (`cluster-forest`).
- **Graph resources (new in 1.3, experimental)**: `/v1/graphs` creates, lists, reads, updates (JSON Merge Patch, `If-Match`) and deletes graphs owned by the caller's tenant, with bounded descriptive metadata and per-tenant quotas (`KNOTREL_TENANT_MAX_GRAPHS`). The tenant comes only from the authenticated identity; another tenant's graph answers like a missing one ([graph resources](https://github.com/knotrel/knotrel/blob/main/docs/http-api.md#graph-resources-experimental-new-in-13)). The existing routes keep acting on the default graph; from 1.4 the per-graph routes below populate and query a created graph. Records survive a restart only for graphs persisted with `KNOTREL_DATA_DIR`; `standalone` graphs stay ephemeral.
- **Snapshots (new in 1.3, experimental, source-managed mode)**: With `KNOTREL_SNAPSHOT_DIR`, `POST /v1/snapshots` writes a checksummed snapshot of the default graph and its source progress, and at startup the server restores the newest valid one in the background; the graph becomes ready only after the feeder catches up ([snapshots](https://github.com/knotrel/knotrel/blob/main/docs/http-api.md#snapshots-opt-in)).
- **Per-graph data and feeder routes (new in 1.4, experimental)**: `/v1/graphs/{graph_id}/operations`, `/batch`, `/stats`, the inspection routes and `/feeder/*` act on a created graph with the contract of the single-graph route each one mirrors; another tenant's graph answers `404 graph_not_found` ([per-graph data routes](https://github.com/knotrel/knotrel/blob/main/docs/http-api.md#per-graph-data-routes-experimental-new-in-14)).
- **Persisted and durable graphs (new in 1.4, experimental)**: With `KNOTREL_DATA_DIR`, created `source_managed` and durable graphs are kept in a catalog across restarts. `mode: durable` (or `KNOTREL_MODE=durable` for the default graph) keeps a write-ahead log: a mutation is acknowledged only once synced to disk, with optional `Idempotency-Key`, background checkpoints (`KNOTREL_WAL_CHECKPOINT_BYTES`) and recovery at startup ([persisted graphs](https://github.com/knotrel/knotrel/blob/main/docs/http-api.md#persisted-graphs-experimental-new-in-14), [durable graphs](https://github.com/knotrel/knotrel/blob/main/docs/http-api.md#durable-graphs-experimental-new-in-14)).
- **Backup and restore (new in 1.4, experimental)**: With `KNOTREL_BACKUP_DIR`, back up a durable or snapshot graph, list backups, restore one into a new graph after verifying every file, or replace a durable graph in place, and from 1.5 an `external/snapshot` graph ([backup and restore](https://github.com/knotrel/knotrel/blob/main/docs/http-api.md#backup-and-restore-experimental-new-in-14)).
- **Memory budgets and residency (new in 1.4, experimental, off by default)**: `KNOTREL_MEMORY_BUDGET` with tenant and graph budgets bounds accounted bytes (not RSS); growing work is refused before any change when it does not fit, and inactive `bounded` graphs are unloaded and loaded on demand. On `hdt` and `cluster-forest` a graph can exceed a budget ([memory budgets and residency](https://github.com/knotrel/knotrel/blob/main/docs/http-api.md#memory-budgets-and-residency-experimental-new-in-14)).
- **Rate limits and audit output (new in 1.4, experimental)**: With an authenticated identity, `KNOTREL_RATE_LIMIT` limits requests per identity (`429 rate_limited`) and `KNOTREL_AUDIT` writes structured audit events ([rate limits](https://github.com/knotrel/knotrel/blob/main/docs/http-api.md#rate-limits)).
- **Cluster mode (new in 1.5, experimental, off by default)**: With `KNOTREL_CLUSTER=true`, a data directory and an etcd 3.5 or later control plane, created graphs are spread over several nodes, each graph whole on one owner. Another node answers `421 graph_not_owned` with the owner's URL and never forwards a request; ownership is fenced by leases and epochs. Routes under `/v1/cluster/` (role `cluster-admin`) move a graph, drain a node and adopt a lost owner's graphs. There is no automatic failover ([cluster mode](https://github.com/knotrel/knotrel/blob/main/docs/http-api.md#cluster-mode-experimental-new-in-15), [cluster deployment](https://github.com/knotrel/knotrel/blob/main/docs/cluster-deployment.md)). New in 1.8: on control-plane layout 2 each node can write only its own etcd keys, and the experimental operator commands `knotrel-server cluster init|provision|exclude|assign-adoption|generate-key|upgrade-layout` set it up, upgrade a cluster from layout 1 and exclude a compromised node ([cluster operations](https://github.com/knotrel/knotrel/blob/main/docs/cluster-operations.md)).
- **Replicated graphs (new in 1.9, experimental, off by default)**: In a cluster on layout 2, a durable graph can have one or two replicas on other nodes. At level `in_sync` a write is acknowledged once every replica in sync has it on disk. When the owner is lost, an operator makes a replica the owner; nothing does it automatically ([replicated graphs](https://github.com/knotrel/knotrel/blob/main/docs/cluster-deployment.md#replicated-graphs)).
- **TLS on the client listener (new in 1.9, experimental, off by default)**: `KNOTREL_TLS=server` accepts only TLS, and `KNOTREL_AUTH=client-certificate` identifies each client by its certificate, without a gateway ([guide](https://github.com/knotrel/knotrel/blob/main/docs/deployment.md#tls-on-the-client-listener)).
- **Storage format upgrade (new in 1.5, experimental)**: A data directory that needs a newer storage format is rewritten only with `KNOTREL_STORAGE_FORMAT_UPGRADE=true`; otherwise the server refuses to start and names both versions. Without cluster mode, 1.5 writes the formats 1.4 wrote ([storage format versions](https://github.com/knotrel/knotrel/blob/main/docs/compatibility.md#71-storage-format-versions)).
- **Telemetry and lifecycle**: Clean liveness (`/health`), readiness (`/ready`), instance configuration (`/v1/info`), and live graph snapshot stats (`/v1/stats`).
- **Safe defaults**: Loopback-only binding by default, bounded request timeout, configurable queue limits, and graceful drain.

## Installation and Usage

### Standalone executable

#### 1. From local source checkout

```sh
cargo run --release --locked -p knotrel-server
```

#### 2. From crates.io (available after release publication)

```sh
cargo install knotrel-server --locked
knotrel-server
```

By default, the server binds to `127.0.0.1:8080`.

#### Environment Configuration

| Variable | Default | Meaning |
| --- | --- | --- |
| `KNOTREL_ADDR` | `127.0.0.1:8080` | IP address and port to bind to |
| `KNOTREL_ALLOW_NON_LOOPBACK` | `false` | Set to `true` to permit non-loopback bind |
| `KNOTREL_ENGINE` | `compact-bfs` | Dynamic connectivity engine (`compact-bfs`, `ett`, `hdt`, or `cluster-forest` from 1.1) |
| `KNOTREL_MAX_PENDING_JOBS` | `32` | Maximum queued and concurrent graph operations |
| `KNOTREL_MAX_CONCURRENT_QUERIES` | unset | Experimental (from 1.2): at most that many all-query requests run at once, to leave CPU to a feeder catching up; unset is recommended; it can reduce query throughput ([bounded query concurrency](https://github.com/knotrel/knotrel/blob/main/docs/http-api.md#bounded-query-concurrency-experimental-new-in-12)) |
| `KNOTREL_AUTH` | `none` | Experimental (from 1.3): `gateway-identity` authenticates every request from identity headers set by a trusted gateway ([authentication](https://github.com/knotrel/knotrel/blob/main/docs/http-api.md#authentication-opt-in)); `client-certificate` (from 1.9) identifies clients by their certificate |
| `KNOTREL_TLS` | `off` | Experimental (from 1.9): `server` makes the listener accept only TLS, with `KNOTREL_TLS_CERT_FILE` and `KNOTREL_TLS_KEY_FILE` |
| `KNOTREL_TENANT_MAX_GRAPHS` | `16` | Experimental (from 1.3): graphs a tenant may own through `/v1/graphs` |
| `KNOTREL_SNAPSHOT_DIR` | unset | Experimental (from 1.3), source-managed mode: directory for snapshots of the default graph |
| `KNOTREL_DATA_DIR` | unset | Experimental (from 1.4): data directory for persisted and durable graphs |
| `KNOTREL_BACKUP_DIR` | unset | Experimental (from 1.4): backup directory, outside the data directory |
| `KNOTREL_BACKUP_STALL_TIMEOUT_MS` | `30000` | Experimental (from 1.9): longest time one file operation on the backup directory may take |
| `KNOTREL_MEMORY_BUDGET` | unset | Experimental (from 1.4): global budget of accounted bytes (not an RSS limit); unset turns memory accounting off |
| `KNOTREL_RATE_LIMIT` | `off` | Experimental (from 1.4): `<n>/s` or `<n>/min` per authenticated identity; requires `KNOTREL_AUTH=gateway-identity` or `client-certificate` |
| `KNOTREL_FEEDER_RESERVED_JOBS` | `4` | Source-managed mode: admission permits reserved for feeder events, barriers and gaps, which queries never use (since 0.9) |
| `KNOTREL_MAX_NODES` | `100000` | Maximum registered node count (`unlimited` to remove ceiling) |
| `KNOTREL_MAX_EDGES` | `500000` | Maximum registered edge count (`unlimited` to remove ceiling) |
| `KNOTREL_TOPOLOGY_LIFECYCLE` | `false` | `true` enables node and edge lifecycle operations (requires `KNOTREL_ENGINE=compact-bfs`, or `cluster-forest` from 1.1); inactive nodes and disabled edges count against the limits |

### Library Usage

You can also embed `knotrel-server`'s Axum router into your own application:

```rust
use knotrel_core::{ConnectivityGraph, EngineConfig};
use knotrel_server::{ServerConfig, router_with_config};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = ServerConfig::default();
    let app = router_with_config(config);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:8080").await?;
    axum::serve(listener, app).await?;
    Ok(())
}
```

`router_with_config` owns a lifecycle that is always ready. To make `/ready`
follow startup and the graceful drain, as the standalone executable does,
build the router with `router_with_lifecycle` and serve it with
`knotrel_server::serve`, which bounds connections and timeouts and drains on
shutdown:

```rust
use knotrel_server::{Lifecycle, ServerConfig, router_with_lifecycle, serve};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = ServerConfig::default();
    let lifecycle = Lifecycle::new();
    let app = router_with_lifecycle(config.clone(), lifecycle.clone());
    let listener = tokio::net::TcpListener::bind(config.address()).await?;
    let shutdown = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    // While draining, `/ready` answers 503 `draining`, probes stay answerable
    // and other routes answer 503 `shutting_down`.
    let _outcome = serve(listener, app, &config, &lifecycle, shutdown).await;
    Ok(())
}
```

Both functions return an `axum::Router` (axum 0.8) and `serve` takes a
`tokio::net::TcpListener` (tokio 1): these two dependencies are part of the
stable API ([stability classification](https://github.com/knotrel/knotrel/blob/main/docs/stability.md)).

## Security Notice

By default Knotrel has no TLS, authentication or authorization. The service
is intended for trusted internal networks or local process communication. Since 1.3
(experimental): an optional authentication extension (module `auth`,
`KNOTREL_AUTH=gateway-identity`) trusts an identity verified and forwarded by a gateway; it is
safe only when the gateway overwrites the `X-Knotrel-Auth-*` headers on every request and only
the gateway can reach the listener, and it does not make untrusted exposure supported
([HTTP API](https://github.com/knotrel/knotrel/blob/main/docs/http-api.md#authentication-opt-in)). Since 1.9 (experimental): `KNOTREL_TLS=server`
encrypts the listener, and `KNOTREL_AUTH=client-certificate` identifies known clients without a
gateway. The standalone server enforces
loopback-only binding (`127.0.0.1`) by default and will refuse to start on non-loopback addresses
unless `KNOTREL_ALLOW_NON_LOOPBACK=true` is explicitly configured.

## License

Licensed under the [Elastic License 2.0 (ELv2)](LICENSE.md).
