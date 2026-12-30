# Stability classification

**Status: APPROVED by the maintainer on 2026-11-21 (roadmap item 0.9.4);
applies from v0.9.0.** Classes and rules: [compatibility.md](compatibility.md). This list
covers every public surface on `main` as of 2026-11-21; a surface not listed
is internal.

**Corrections of 2026-11-22** (v1.0 contract freeze, maintainer decisions 1,
2, 3 and 8 of the [freeze review](releases/v1.0-contract-freeze-review.md#7-maintainer-decisions-2026-11-22)):
`#[non_exhaustive]` on five types, `router_with_lifecycle` Stable, the public
dependencies of `knotrel-server`, and the classification corrections R6–R8,
H8, C1, C2 and M2. Every item that moves from Stable to Experimental is listed
in [Reclassified from Stable to Experimental](#reclassified-from-stable-to-experimental);
nothing else was narrowed.

**Later decisions of 2026-11-22** ([freeze review, section 7.1](releases/v1.0-contract-freeze-review.md#71-later-maintainer-decisions-2026-11-22)):
`LifecycleGraph::storage_stats` stays Stable and `LifecycleStorage` becomes
Stable with it; every public ETT and HDT interface becomes Stable as a
*stable interface of an experimental engine*
([compatibility.md](compatibility.md#22-stable-interface-experimental-engine)).
Both are widenings: nothing was narrowed. For the diagnostic structs, the
fields, units and the properties documented as guaranteed are stable and the
exact values are implementation-dependent
([compatibility.md](compatibility.md#3-what-compatible-means), *Diagnostic
values*).

## How the Rust tables are checked

The Rust tables below are checked in CI (job `public API`,
`scripts/public-api.py`) against the committed public API snapshot
(`docs/api/public-api-knotrel-client.txt`,
`docs/api/public-api-knotrel-cluster.txt`, `docs/api/public-api-knotrel-core.txt`,
`docs/api/public-api-knotrel-runtime.txt`,
`docs/api/public-api-knotrel-server.txt`, `docs/api/public-api-knotrel-storage.txt`,
generated from rustdoc JSON) and the per-item classification
`docs/api/public-api-classification.txt`, which is the machine-readable
source of truth:

- the snapshot must equal the code, and every public item must have exactly
  one class (`stable`, `experimental` or `internal`) in the classification
  file, so a new public item fails CI until it is classified;
- each row has exactly one class, and names only real items in its first
  column (relative to the crate; `*` matches within one path segment);
- a type's row covers its members (methods, fields, variants, associated
  constants) unless a member has its own row; every crate-root item, and every
  member whose class differs from its type's, must have a row, with the same
  class as in the classification file.
- trait implementations are classified in the classification file, not in
  these tables: each has the class of its type, except that implementations of
  unstable traits (`Freeze`, `UnsafeUnpin`, `StructuralPartialEq`,
  `TrivialClone`) and of `test-support` items are internal;
- `#[non_exhaustive]` may appear only on the items approved in
  `docs/api/public-api-policy.toml`, and a stable item may become
  experimental, internal or be removed only with an approved narrowing entry
  there (see [Reclassified from Stable to Experimental](#reclassified-from-stable-to-experimental)).

Editing this document alone cannot satisfy the check: it can only make it
fail when it disagrees with the classification file.

## Rust: `knotrel-core`

| Item | Class | Notes |
| --- | --- | --- |
| `NodeId`, `Graph`, `BfsWorkspace` | Stable | `Graph`: `new`, `add_node`, `link`, `cut`, `connected`, `connected_with_workspace`, `node_count`, `edge_count`; `degree`, `neighbors_after` and `enable_neighbor_listing` added in 0.8.0. Limits live on `ConnectivityGraph` and `LifecycleGraph`, not on `Graph` |
| `IncidenceError` | Stable | Added in 0.8.0; `#[non_exhaustive]` from 1.0 |
| `GraphError` | Stable | `#[non_exhaustive]` from 1.0 |
| `GraphLimits` | Stable | Frozen as is: public fields, built with a struct literal; a new field requires a major release |
| `ConnectivityGraph`, `ConnectivityGraph::new`, `ConnectivityGraph::with_limits`, `ConnectivityGraph::try_from_edges`, `ConnectivityGraph::limits`, `ConnectivityGraph::engine`, `ConnectivityGraph::contains_node` | Stable | Every other method too, including `From<Graph>` |
| `ConnectivityGraph::as_compact`, `ConnectivityGraph::enable_neighbor_listing` | Stable | Added in 0.8.0 |
| `EngineConfig`, `EngineConfig::CompactBfs`, `EngineConfig::as_str` | Stable | `#[non_exhaustive]` from 1.0. `as_str` returns the stable `KNOTREL_ENGINE` values |
| `EngineConfig::EulerTour` | Stable | Stable interface, experimental engine ([compatibility.md](compatibility.md#22-stable-interface-experimental-engine)): the ETT variant and its `as_str` value `ett` are kept for 1.x; `#[non_exhaustive]` does not authorize removing it. Experimental only as to performance, maturity and usage recommendation. Experimental before the later decisions of 2026-11-22; before the first corrections of that day this row named `EngineConfig::Ett`, which does not exist (R7) |
| `ForestGraph`, `ForestStats` | Stable | Stable interface, experimental engine: every method, field and trait implementation. `ForestStats` is frozen exhaustive; its fields, units and the properties its rustdoc lists as guaranteed are stable, the exact counter values are implementation-dependent. Experimental before the later decisions of 2026-11-22 |
| `EngineConfig::Hdt` | Stable | Stable interface, experimental engine ([compatibility.md](compatibility.md#22-stable-interface-experimental-engine)): the variant and its `as_str` value `hdt` are kept for 1.x; `#[non_exhaustive]` does not authorize removing it. Experimental only as to performance, maturity and usage recommendation. Experimental before the later decisions of 2026-11-22 |
| `EngineConfig::ClusterForest` | Stable | New in 1.1. Stable interface, experimental engine ([compatibility.md](compatibility.md#22-stable-interface-experimental-engine)), like `EulerTour` and `Hdt`: the variant and its `as_str` value `cluster-forest` are kept for 1.x; `#[non_exhaustive]` does not authorize removing it. Experimental only as to performance, maturity and usage recommendation. The backend type and its statistics are internal (not exported); the engine is reached through `ConnectivityGraph` and `LifecycleGraph` (ADR 0014, decision D2) |
| `EngineConfig::is_experimental` | Stable | Reports the *experimental engine* qualification, not the stability class: `false` for `CompactBfs`, `true` for `EulerTour`, `Hdt` and `ClusterForest`; the value for the experimental engines may stay `true` for 1.x and becomes `false` only on a recorded promotion. Experimental before the later decisions of 2026-11-22 |
| `HdtGraph`, `HdtStats`, `HdtStorageStats`, `HdtLevelStorage` | Stable | Stable interface, experimental engine: every method, field and trait implementation. `HdtStats`, `HdtStorageStats` and `HdtLevelStorage` are frozen exhaustive; their fields, units and the properties their rustdoc lists as guaranteed are stable, the exact counter and storage values are implementation-dependent. Experimental before the later decisions of 2026-11-22 |
| `LifecycleGraph`, `LifecycleError`, `NodeSpec`, `EdgeSpec` | Stable | Lifecycle on `compact-bfs` and, from 1.1, `cluster-forest` ([topology-lifecycle.md](topology-lifecycle.md)). `NodeSpec` and `EdgeSpec` are frozen as is (struct literals; a new field requires a major release); `LifecycleError` is `#[non_exhaustive]` |
| `LifecycleGraph::degree`, `LifecycleGraph::incident_after` | Stable | Added in 0.8.0 |
| `ConnectivityGraph::for_each_node`, `ConnectivityGraph::for_each_edge`, `LifecycleGraph::for_each_node`, `LifecycleGraph::for_each_edge` | Experimental | New in 1.3: bulk listing of every vertex and edge (with flags on the lifecycle facade), on every engine, in unspecified order, for snapshots ([ADR 0016](architecture/0016-authority-snapshots-and-restore.md)) |
| `BatchPlanner`, `Plannable` | Experimental | New in 1.9: computes what a series of `add_node`, `link` and `cut` would answer on a `ConnectivityGraph` or a `LifecycleGraph`, and the memory they may need, without changing the graph ([ADR 0049](architecture/0049-reads-during-a-durable-commit.md), #446). `Plannable` is sealed |
| `ConnectivityGraph::allocated_bytes`, `ConnectivityGraph::growth_bound`, `LifecycleGraph::allocated_bytes`, `LifecycleGraph::growth_bound`, `GrowthBound`, `BatchOp` | Experimental | New in 1.4: estimated heap bytes of an engine's containers, readable without a traversal, and a batch's upfront growth bound with whether it can grow beyond it, for memory budgets ([ADR 0023](architecture/0023-growth-reservation-and-reconciliation.md), #159). Byte values are estimates and may change in any release. `BatchOp` is `#[non_exhaustive]` |
| `EdgeState`, `EdgeState::new` | Stable | `#[non_exhaustive]` from 1.0; `EdgeState::new` (new in 1.0) builds expected values outside the crate |
| `LifecycleStorage` | Stable | Storage introspection, returned by `LifecycleGraph::storage_stats` (Stable under the `LifecycleGraph` row, maintainer decision of 2026-11-22). `#[non_exhaustive]`: fields may be added. Guaranteed: the fields, their unit (element counts, never bytes), that values are computed at the call, and the relations listed in its rustdoc (`catalog_nodes == node_count()`, `engine_vertices == catalog_nodes + retired_vertices`, `incident_entries == 2 × edge_count()`, capacities at least the logical sizes, `engine_vertices <= 2 × catalog_nodes + 1024`). Implementation-dependent: capacity values and growth, retention after removals, when retired slots are compacted below that bound. Experimental before the later decisions of 2026-11-22 |
| `ReferenceGraph` | Internal | Test oracle; public for the test suites and benchmarks, no promise |

## Rust: `knotrel-server`

| Item | Class | Notes |
| --- | --- | --- |
| `serve`, `ShutdownOutcome` | Stable | `ShutdownOutcome` is frozen exhaustive: a new outcome requires a major release |
| `router`, `router_with_config` | Stable | |
| `router_with_lifecycle` | Stable | Internal before 1.0. Stable including its readiness behavior during the drain: `/ready` follows the supplied `Lifecycle` (503 `starting`; 200 `ready`, or the synchronization status in source-managed mode; 503 `draining` from the start of the drain, whatever the synchronization status), `GET`/`HEAD` probes and `/metrics` scrapes stay answerable while draining, every other request (including another method on those paths) gets 503 `shutting_down`, all with `Connection: close` ([rustdoc](https://docs.rs/knotrel-server/latest/knotrel_server/fn.router_with_lifecycle.html), [http-api.md](http-api.md#readiness-evaluation-precedence)) |
| `ServerConfig`, `ServerConfig::DEFAULT_*`, `ServerConfig::MAX_*`, `ServerMode`, `ConfigError` | Stable | Constructors, `from_env`, `with_*` builders, accessors and constants, except the rows below. `ServerMode` is frozen exhaustive |
| `ServerConfig::with_inspection`, `ServerConfig::inspection` | Experimental | With `KNOTREL_INSPECTION` and the inspection routes (R6; [reclassified](#reclassified-from-stable-to-experimental)) |
| `ServerConfig::with_feeder_reserved_jobs`, `ServerConfig::feeder_reserved_jobs` | Experimental | New in 0.9.0, with `KNOTREL_FEEDER_RESERVED_JOBS` |
| `ServerConfig::with_backup_stall_timeout`, `ServerConfig::backup_stall_timeout`, `ServerConfig::DEFAULT_BACKUP_STALL_TIMEOUT` | Experimental | New in 1.9, with `KNOTREL_BACKUP_STALL_TIMEOUT_MS` ([ADR 0054](architecture/0054-shared-backup-directory.md)) |
| `ServerConfig::with_import_stall_timeout`, `ServerConfig::import_stall_timeout`, `ServerConfig::DEFAULT_IMPORT_STALL_TIMEOUT` | Experimental | New in 1.8, with `KNOTREL_IMPORT_STALL_TIMEOUT_MS` and the bulk import routes ([ADR 0048](architecture/0048-bulk-import-of-durable-graphs.md)) |
| `run_operator_command` | Experimental | New in 1.9: the operator commands behind `knotrel-server cluster ...`, those of `knotrel-cluster` and the two that work on a stopped node's data directory, `inventory` and `repin` ([ADR 0053](architecture/0053-rebuilding-the-catalog-and-releasing-copies.md), [cluster operations guide](cluster-operations.md)) |
| `ServerConfig::with_tls`, `ServerConfig::tls` | Experimental | New in 1.9, with `KNOTREL_TLS`: TLS on the client listener ([ADR 0036](architecture/0036-client-listener-tls.md)). Call `with_tls` after `with_authentication`; the routers panic if gateway identity is selected afterwards |
| `auth::ClientCertificates`, `auth::Authentication::client_certificate` | Experimental | New in 1.9, with `KNOTREL_AUTH=client-certificate` ([ADR 0055](architecture/0055-client-certificate-identity.md)). The routers panic if it is selected without `ServerConfig::with_tls` |
| `ServerConfig::with_max_concurrent_queries`, `ServerConfig::max_concurrent_queries` | Experimental | New in 1.2, with `KNOTREL_MAX_CONCURRENT_QUERIES` (B2) |
| `ServerConfig::with_authentication`, `ServerConfig::authentication` | Experimental | New in 1.3, with `KNOTREL_AUTH` ([ADR 0017](architecture/0017-authentication-and-trust-boundary.md)) |
| `ServerConfig::with_tenant_quotas`, `ServerConfig::tenant_max_graphs`, `ServerConfig::tenant_max_pending_jobs`, `ServerConfig::tenant_max_executing_jobs` | Experimental | New in 1.3, with `KNOTREL_TENANT_MAX_*` and the graph resource routes ([#155](https://github.com/knotrel/knotrel/issues/155)) |
| `ServerConfig::with_snapshot_dir`, `ServerConfig::snapshot_dir` | Experimental | New in 1.3, with `KNOTREL_SNAPSHOT_DIR` and `POST /v1/snapshots` ([ADR 0016](architecture/0016-authority-snapshots-and-restore.md)). `with_snapshot_dir` opens and locks the directory, and is accepted only in source-managed mode |
| `ServerConfig::with_data_dir`, `ServerConfig::data_dir`, `ServerConfig::with_max_graphs`, `ServerConfig::max_graphs`, `ServerConfig::DEFAULT_MAX_GRAPHS`, `ServerConfig::MAX_GRAPHS_LIMIT` | Experimental | New in 1.4, with `KNOTREL_DATA_DIR` and `KNOTREL_MAX_GRAPHS` ([ADR 0022](architecture/0022-persistent-catalog-and-idempotent-creation.md)). `with_data_dir` opens, locks and recovers the data directory; it cannot be combined with `with_snapshot_dir` |
| `ServerConfig::with_storage_format_upgrade`, `ServerConfig::storage_format_upgrade` | Experimental | New in 1.5, with `KNOTREL_STORAGE_FORMAT_UPGRADE`: the opt-in storage format upgrade of a data directory ([ADR 0021](architecture/0021-backup-restore-and-format-upgrade.md) decision 7, [#294](https://github.com/knotrel/knotrel/issues/294)). Call it before `with_data_dir` |
| `ServerConfig::with_cluster`, `ServerConfig::cluster`, `ServerConfig::verify_etcd_cluster`, `ClusterSettings` and its constants and methods | Experimental | New in 1.5, with `KNOTREL_CLUSTER` and the `KNOTREL_CLUSTER_*` settings: cluster mode, off by default ([ADR 0024](architecture/0024-whole-graph-distribution.md), [#161](https://github.com/knotrel/knotrel/issues/161)). Call `with_cluster` after `with_storage_format_upgrade` and `with_data_dir`, and `verify_etcd_cluster` at startup, before serving |
| `AntiAffinity` | Experimental | New in 1.5, with `KNOTREL_CLUSTER_ANTI_AFFINITY` (`ClusterSettings::with_anti_affinity`): how cluster placement spreads a tenant's new graphs over the nodes ([#161](https://github.com/knotrel/knotrel/issues/161)) |
| `ReplicationLimits` | Experimental | New in 1.9, with the `KNOTREL_CLUSTER_REPLICA_*` settings (`ClusterSettings::with_replication_limits`, `ClusterSettings::replication_limits`): how far the replicas of a graph may fall behind its leader ([#162](https://github.com/knotrel/knotrel/issues/162)) |
| `ReplicaZones` | Experimental | New in 1.9, with `KNOTREL_CLUSTER_REPLICA_ZONES`, `KNOTREL_CLUSTER_ZONE` and `KNOTREL_CLUSTER_MAX_REPLICAS` (`ClusterSettings::with_replica_zones`, `with_zone`, `with_max_replicas` and their getters): which nodes take the replicas of a graph ([#162](https://github.com/knotrel/knotrel/issues/162)) |
| `EtcdAuthMode` | Experimental | New in 1.8, with `KNOTREL_CLUSTER_ETCD_AUTH` and `KNOTREL_CLUSTER_ETCD_PASSWORD_FILE` (`ClusterSettings::with_etcd_auth`): per-node etcd authentication ([ADR 0035](architecture/0035-per-node-etcd-authentication.md), [#333](https://github.com/knotrel/knotrel/issues/333)) |
| `InternalTlsMode` | Experimental | New in 1.8, with `KNOTREL_CLUSTER_INTERNAL_TLS` and the `KNOTREL_CLUSTER_INTERNAL_*_FILE` settings (`ClusterSettings::with_internal_mutual_tls`, `ClusterSettings::internal_tls`): native mutual TLS on the internal listener ([ADR 0034](architecture/0034-internal-listener-mutual-tls.md), [#223](https://github.com/knotrel/knotrel/issues/223)) |
| `ServerConfig::with_backup_dir`, `ServerConfig::backup_dir` | Experimental | New in 1.4, with `KNOTREL_BACKUP_DIR` and the backup routes ([ADR 0021](architecture/0021-backup-restore-and-format-upgrade.md), #160). `with_backup_dir` needs a data directory, creates the backup directory and refuses one that overlaps the data directory |
| `ServerConfig::with_wal_checkpoint_bytes`, `ServerConfig::wal_checkpoint_bytes`, `ServerConfig::DEFAULT_WAL_CHECKPOINT_BYTES`, `ServerConfig::MIN_WAL_CHECKPOINT_BYTES`, `ServerConfig::MAX_WAL_CHECKPOINT_BYTES` | Experimental | New in 1.4, with `KNOTREL_WAL_CHECKPOINT_BYTES`: automatic checkpoints of durable graphs ([ADR 0019](architecture/0019-durable-writes.md), #158) |
| `ServerConfig::with_durable_default_graph`, `ServerConfig::durable_default_graph` | Experimental | New in 1.4, with `KNOTREL_MODE=durable`: a durable default graph ([ADR 0019](architecture/0019-durable-writes.md) decision 2, #158). `ServerMode` is unchanged: the server reports `standalone` |
| `ServerConfig::DEFAULT_MAX_CONCURRENT_LOADS`, `ServerConfig::DEFAULT_MAX_QUEUED_LOADS`, `ServerConfig::DEFAULT_MEMORY_HIGH_WATERMARK`, `ServerConfig::DEFAULT_MEMORY_LOW_WATERMARK`, `ServerConfig::DEFAULT_RESIDENCY_COOLDOWN`, `ServerConfig::MAX_CONCURRENT_LOADS_LIMIT`, `ServerConfig::MAX_QUEUED_LOADS_LIMIT`, `ServerConfig::graph_memory_budget`, `ServerConfig::max_concurrent_loads`, `ServerConfig::max_queued_loads`, `ServerConfig::memory_budget`, `ServerConfig::memory_watermarks`, `ServerConfig::residency_cooldown`, `ServerConfig::tenant_memory_budget`, `ServerConfig::with_graph_loads`, `ServerConfig::with_graph_memory_budget`, `ServerConfig::with_memory_budget`, `ServerConfig::with_memory_watermarks`, `ServerConfig::with_residency_cooldown`, `ServerConfig::with_tenant_memory_budget` | Experimental | New in 1.4, with `KNOTREL_MEMORY_BUDGET` and the other memory settings ([memory budgets](http-api.md#memory-budgets-and-residency-experimental-new-in-14), [ADR 0020](architecture/0020-memory-budgets-and-whole-graph-residency.md), #159). Defaults are the initial values approved on #159; the getters of the tenant and graph budgets return the effective, inherited budget. The load, cooldown and watermark settings govern the eviction and on-demand loading of `bounded` graphs (with a data directory) |
| `auth` (module), `auth::Action`, `auth::Authentication`, `auth::Authenticator`, `auth::Authorizer`, `auth::Forbidden`, `auth::GatewayIdentity`, `auth::IdentityError`, `auth::PeerRange`, `auth::Principal`, `auth::RequestHead`, `auth::Resource`, `auth::RoleAuthorizer`, `auth::TenantId`, `auth::Unauthenticated`, `auth::IDENTITY_HEADER_PREFIX`, `auth::SUBJECT_HEADER`, `auth::TENANT_HEADER`, `auth::ROLES_HEADER` | Experimental | New in 1.3: optional authentication extension and gateway-verified identity ([ADR 0017](architecture/0017-authentication-and-trust-boundary.md), [http-api.md](http-api.md#authentication-opt-in)). `Action` and `Resource` are `#[non_exhaustive]`. `Action::ClusterAdmin` (role `cluster-admin`) and `Resource::Cluster` are new in 1.5, for the cluster administration routes. The role `cluster-admin` exists only in cluster mode: without it `GatewayIdentity` treats it as an unknown role (401 `unauthenticated`, as in 1.4) |
| `auth::RateLimit`, `auth::RatePeriod`, `auth::AuditLevel`, `auth::ControlError` | Experimental | New in 1.4: rate limits per authenticated identity and audit output (with the `Authentication` methods `with_rate_limit`, `rate_limit`, `with_audit`, `audit`) (issue #185, [rate limits](http-api.md#rate-limits), [audit output](http-api.md#audit-output)). `RatePeriod` and `AuditLevel` are `#[non_exhaustive]` |
| `ServerConfig::DEFAULT_FEEDER_RESERVED_JOBS`, `ServerConfig::MAX_FEEDER_RESERVED_JOBS` | Experimental | With `KNOTREL_FEEDER_RESERVED_JOBS` (R6; [reclassified](#reclassified-from-stable-to-experimental)) |
| `Lifecycle`, `Phase` | Stable | `Phase` is `#[non_exhaustive]` from 1.0 |
| `router_with_seeded_version`, `router_with_seeded_state`, `GateDecision`, `WorkerPauseHandle`, `advance_clock`, `lock_clock_for_test`, `reset_clock`, `percent_decode_position`, `percent_encode_position` | Internal | Behind the `test-support` feature: test instrumentation, unsupported in production |
| `ServerConfig::with_data_dir_and_clock_for_test` | Internal | Behind the `test-support` feature: replaces the wall clock of creation keys in tests |
| `ClusterSettings::with_control_plane_for_test` | Internal | Behind the `test-support` feature: runs a cluster node on a test control plane instead of etcd, so cluster tests run several nodes in one process |
| `ServerConfig::with_load_delay_for_test` | Internal | Behind the `test-support` feature: delays every load of an unloaded `bounded` graph, so tests can overlap requests with a load |
| `Lifecycle::pause_next_worker`, `Lifecycle::pause_next_worker_after_lock`, `Lifecycle::pause_next_lock_request`, `Lifecycle::pause_next_ready_probe`, `Lifecycle::on_drain_loop`, `Lifecycle::on_gate` | Internal | Behind the `test-support` feature |

## Public dependencies of `knotrel-server`

The stable Rust API of `knotrel-server` exposes types of two other crates,
which are therefore part of that stable API:

| Dependency | Exposed in | Class |
| --- | --- | --- |
| axum 0.8 | `axum::Router`, returned by `router`, `router_with_config` and `router_with_lifecycle` and accepted by `serve` | Stable |
| tokio 1 | `tokio::net::TcpListener`, accepted by `serve`; `serve` and request handling require a Tokio runtime | Stable |

An embedder passes these values only with the same major versions (axum 0.8,
tokio 1). Upgrading either to an incompatible version (axum 0.9, tokio 2)
changes these signatures, so it requires a SemVer assessment of Knotrel,
recorded in the release notes: it is released as a major version from 1.0
unless the assessment shows that the public API is unchanged. Compatible
upgrades (axum 0.8.x, tokio 1.x) are ordinary dependency updates. No other
dependency appears in a public signature; the snapshot in
`docs/api/public-api-knotrel-server.txt` shows every foreign type used.

## Rust: `knotrel-storage`

**First published with v1.3.0** (with `knotrel-runtime`; the
server and the runtime depend on it). Engine-neutral graph snapshots
([ADR 0016](architecture/0016-authority-snapshots-and-restore.md); format and
store details on [#157](https://github.com/knotrel/knotrel/issues/157)). The
whole public API is **Experimental** (decision Q7 of 2026-11-29): it may
change in a minor release. Stability is re-evaluated after experience with WAL
and bounded residency (v1.4.0); promoting any item to Stable requires an
explicit maintainer decision recorded on this page. The crate has no
dependencies, so no foreign type appears in its API.

| Item | Class | Notes |
| --- | --- | --- |
| `GraphIdentity`, `GraphConfig`, `SourceProgress`, `ImageHeader`, `NodeRecord`, `EdgeRecord` | Experimental | The logical image's content: public fields, built with struct literals |
| `ImageSource`, `ImageSink`, `ImageError` | Experimental | Streaming publication and restore; a sink receives `finish` only after the checksum verified |
| `LogicalImage`, `ImageCollector` | Experimental | In-memory image in canonical order (same content, same bytes) |
| `sha256` | Experimental | New in 1.4: the digest function of request digests in idempotency entries (catalog creation entries, log mutation keys). Detects a changed request, not tampering |
| `encode`, `decode`, `ImageLimits`, `FORMAT_VERSION`, `MAX_TEXT_BYTES`, `MAX_TOKEN_BYTES`, `MAX_METADATA_ENTRIES`, `MAX_METADATA_KEY_BYTES` | Experimental | Snapshot format version 1 (`encode` writes it; `decode` also reads checkpoints, version 2). The byte format itself is versioned separately: a reader rejects unknown versions, and migration is forward-only ([#160](https://github.com/knotrel/knotrel/issues/160)) |
| `SnapshotStore`, `SnapshotId`, `SnapshotInfo`, `PublishReport` | Experimental | Store interface |
| `LocalStore`, `LocalStoreOptions`, `DEFAULT_KEEP` | Experimental | Local filesystem store: OS advisory lock, atomic publication, retention (default keep 2) |
| `StoreError`, `CorruptKind`, `Limit`, `IoOp` | Experimental | Typed errors; the enums are exhaustive, and adding a variant is allowed because the class is Experimental |
| `wal`, `wal::*` | Experimental | Write-ahead log contract of v1.4.0 ([ADR 0019](architecture/0019-durable-writes.md), [integration specification](design/v1.4-durable-storage-integration.md) sections 2.2 and 2.4): log store interface, commit positions, segments, truncation holds, retention rule, idempotency window, local and in-memory stores, segment format version 1. New in 1.9 for replicated graphs ([ADR 0038](architecture/0038-per-graph-replication-protocol.md) decision 3, [ADR 0056](architecture/0056-replicated-commits-and-the-turn.md) decision 6), not used by the server yet: `LogRecord::epoch`, `LogStore::epochs`, `EpochHistory`, `EpochRun`, segment format version 2 (`EPOCH_SEGMENT_FORMAT_VERSION`), written only once a record has an epoch, `LocalLogStore::set_base_epoch`, `EpochHistory::from_runs`, and `LocalLogStore::set_aside_after` with `SetAside`, which moves the end of a replica's log to a file |
| `checkpoint`, `checkpoint::*` | Experimental | Durable checkpoint publication of v1.4.0 (integration specification section 2.3): checkpoint store interface (implemented by `LocalStore`), checkpoint state, snapshot format version 2 with `encode_checkpoint` and `decode_checkpoint`; version 1 snapshots stay readable |
| `catalog`, `catalog::*` | Experimental | Persistent catalog of v1.4.0 ([ADR 0022](architecture/0022-persistent-catalog-and-idempotent-creation.md), integration specification section 3): graph and creation entries, creation idempotency rule, catalog store interface, local and in-memory stores, catalog format version 1; version 2 in cluster mode (new in 1.5): ownership stamps and quarantined copies |
| `backup`, `backup::*` | Experimental | Backup sets of v1.4.0 ([ADR 0021](architecture/0021-backup-restore-and-format-upgrade.md), [#160](https://github.com/knotrel/knotrel/issues/160)): backup manifest format version 1, manifest publication last, file verification with SHA-256, taking and reading backups, and materializing a verified backup as a graph's files under a target identity (`materialize_durable_backup`, `materialize_snapshot_backup`). `BackupError` is exhaustive; adding a variant is allowed because the class is Experimental |
| `backup::BackupStorage`, `backup::FoundBackup` | Experimental | New in 1.9 ([ADR 0054](architecture/0054-shared-backup-directory.md)): the backup directory, possibly shared and on a network file system, with a time limit on every file operation |
| `HangingFs`, `backup::BackupStorage::hanging` | Internal | Only with the feature `test-support`, for Knotrel's own tests |
| `upgrade`, `upgrade::*` | Experimental | New in 1.5 ([ADR 0021](architecture/0021-backup-restore-and-format-upgrade.md), decision 7, [#294](https://github.com/knotrel/knotrel/issues/294)): `prepare_data_dir` checks a data directory's format versions before its catalog is opened, refuses one that needs an upgrade without the opt-in, and upgrades it crash-safely with an upgrade marker (format version 1). `UpgradeError` is exhaustive; adding a variant is allowed because the class is Experimental |
| `transfer`, `transfer::*` | Experimental | New in 1.5 ([ADR 0028](architecture/0028-planned-migration-and-bounded-cutover.md) decisions 2 and 3, [ADR 0031](architecture/0031-owner-loss-and-catalog-cleanup.md) decision 2, [#161](https://github.com/knotrel/knotrel/issues/161)): the storage side of moving a durable graph to another node. `TransferSource` pins the newest checkpoint with an in-memory truncation hold and writes it and the log records after a position (record chunks in the log segment format); `MigrationCopy` receives them under a migration mark (format version 1), reports a gap in the stream, and publishes the copy at the final position once every record verifies; `read_copy_mark`, `verify_migration_copy`, `claim_migration_copy` and `delete_migration_copy` handle a copy after a restart, a commit or an abort. A `source_managed` graph has no log: `MigrationCopy::receive_image` and `publish_image` receive its snapshot image and publish the copy in the `CopyState::Image` state (mark state 3). Transport-neutral: no network code. `TransferError` is exhaustive; adding a variant is allowed because the class is Experimental New in 1.9 for replicated graphs, and not used by the server yet: `ReplicaCopy`, `delete_replica_copy`, `write_record_chunk` and the replica mark ([ADR 0056](architecture/0056-replicated-commits-and-the-turn.md)) |
| `formats`, `formats::*` | Experimental | New in 1.4 ([ADR 0021](architecture/0021-backup-restore-and-format-upgrade.md), decision 7): `Format`, the versions each storage format is written and read in, and `restores_backups_of`, whether a backup's writer release may be restored. `Format` is exhaustive; adding a variant is allowed because the class is Experimental. The version matrix is in [compatibility.md](compatibility.md#71-storage-format-versions) |

## Exhaustiveness and `#[non_exhaustive]`

From 1.0, `EngineConfig`, `GraphError`, `IncidenceError` and `Phase` (enums)
and `EdgeState` (struct) are `#[non_exhaustive]`, like `LifecycleError` and
`LifecycleStorage` before them: Knotrel may add variants or fields in a minor
release, and code outside the crate must match them with a wildcard arm and
build `EdgeState` with `EdgeState::new`. This was a breaking change against
v0.9.0, approved by the maintainer without a deprecation window (none is
possible) and declared in the crates' `cargo-semver-checks` configuration.

`#[non_exhaustive]` only allows additions. It does **not** authorize removing
or renaming a public variant, field or engine: removing a stable one remains
a breaking change that requires deprecation and a major release
([compatibility.md](compatibility.md#3-what-compatible-means)), and an
experimental one follows the rules of [Experimental items](#experimental-items).

`ServerMode`, `ShutdownOutcome`, `GraphLimits`, `NodeSpec`, `EdgeSpec`,
`ForestStats`, `HdtStats`, `HdtStorageStats` and `HdtLevelStorage` are
frozen as they are:
exhaustive, so a new variant or field requires a major release.

## Experimental items

Every item classified Experimental here, in `docs/api/public-api-classification.txt`,
or with `x-knotrel-stability: experimental` in `docs/openapi.yaml` has these
guarantees ([compatibility.md](compatibility.md#21-guarantees-of-experimental-items)):

- it is documented, tested and supported in the release that contains it;
- it may change or be removed only in a minor (or major) release, never in a
  patch release, and every such change is listed in the release notes;
- removing an experimental Rust item still fails `cargo-semver-checks`; the
  removal is declared for that one release as a `[[semver_exception]]` in
  `docs/api/public-api-policy.toml` with the matching crate lint, and the
  public API check guards every stable item meanwhile and fails once the
  exception has outlived its release
  ([compatibility.md](compatibility.md#21-guarantees-of-experimental-items));
  removing an experimental HTTP field or error code that OpenAPI does not mark
  (see [HTTP API](#http-api)) is listed in `docs/api/approved-breaking-changes.yaml`;
- an experimental member never makes its stable parent experimental: for
  example, the experimental `/v1/info` field `inspection` does not make
  `GET /v1/info` experimental;
- promotion to Stable is recorded in the release notes and here.

An *experimental engine* is not an experimental item. The ETT and HDT
interfaces (`EngineConfig::EulerTour`, `ForestGraph`, `ForestStats`,
`EngineConfig::Hdt`, `HdtGraph`, `HdtStats`, `HdtStorageStats`,
`HdtLevelStorage`, `EngineConfig::is_experimental`, the `KNOTREL_ENGINE`
and `/v1/info` `engine` values `ett` and `hdt`, `engine="ett"` and
`engine="hdt"`) are Stable: none of them is
removed or changed incompatibly in a 1.x release, minor releases included,
and `#[non_exhaustive]` on `EngineConfig` does not change that. Only the
engine's performance, maturity and usage recommendation are experimental
([compatibility.md](compatibility.md#22-stable-interface-experimental-engine)).
`EngineConfig::is_experimental` and the `/v1/info` field `experimental`
report that qualification, not a stability class. Their value for an engine
may change from `true` to `false` in a minor release when the engine is
promoted, which the release notes and this page record, and never from
`false` to `true` for an existing engine.

## Rust: `knotrel-runtime`

**First published with v1.3.0.** `knotrel-runtime`
([ADR 0015](architecture/0015-graph-runtime-and-registry.md)). Its whole public API is **Experimental** (decision Q7 of 2026-11-29).
Stability is re-evaluated after experience with WAL and bounded residency
(v1.4.0); promoting any item to Stable requires an explicit maintainer
decision recorded on this page.

| Item | Class | Notes |
| --- | --- | --- |
| `Runtime`, `RuntimeConfig`, `GraphHandle`, `LoadingGraph`, `Admitted`, `Job`, `LockObserver` | Experimental | Registry, lifecycle, pinning and job execution; every method and trait implementation |
| `TenantId`, `GraphId`, `IdError` | Experimental | Graph identifier format of decision Q6 (`g_` and a lowercase UUID v4; `default` for the default graph) |
| `AdmissionLimits`, `Lane`, `LimitError` | Experimental | Per-graph lanes and query limiter (decision Q4) |
| `GraphStatus`, `AdmitError`, `GraphUnavailable`, `CreateError`, `LookupError`, `DeleteError`, `DeletedWhileLoading`, `ImportBusy`, `ImportPermit` | Experimental | `GraphStatus` and the error enums are `#[non_exhaustive]` |
| `Deletion`, `DrainOutcome` | Experimental | Deletion drain (30 s default deadline) |
| `TenantQuotas`, `TenantUsage` | Experimental | Per-tenant quotas over all of a tenant's graphs (decision Q4; defaults 16 graphs, 64 pending jobs, executing jobs = available CPUs, maintainer decision of 2026-11-29 on #156); the local default tenant has none |
| `GraphSync::begin_restored_generation`, `RestoreError` | Experimental | New with snapshots (#157): starts a generation from a restored snapshot exactly like an import; `RestoreError` is `#[non_exhaustive]` |
| `GraphSync::resume_moved_generation` | Experimental | New in 1.5 ([ADR 0028](architecture/0028-planned-migration-and-bounded-cutover.md) decision 3, #161): resumes a `source_managed` graph moved from another node from the snapshot taken at the cutover; unlike `begin_restored_generation`, its generation, state version, source position and applied delivery sequence carry over |
| `GraphSync::source_progress` | Experimental | New with snapshots (#157, [ADR 0016](architecture/0016-authority-snapshots-and-restore.md)): returns `knotrel_storage::SourceProgress`, so `knotrel-storage` is a public dependency of this crate, with the same version |
| `GraphSync`, `SyncStatus`, `ReadinessWord`, `StateVersion`, `CanonicalOp`, `DedupWindow`, `DedupEntry`, `DedupLookup`, `SessionError`, `GenerationExhausted` | Experimental | Per-graph synchronization state of a source-managed graph (WP-R PR 3 of #156): state version, generation and source cursor, feeder session and lease, status and readiness word, deduplication window; `SessionError` is `#[non_exhaustive]`. `SyncStatus` names and `ReadinessWord` layout follow the HTTP contract and the readiness probe |
| `GraphRecord`, `RecordPatch`, `RecordError`, `UpdateError`, `GraphEntry`, `GraphPage` | Experimental | Descriptive record of a graph resource and paged listing (WP-G of #155): creation time, record revision, engine and mode tokens, name, description, environment and bounded metadata; `RecordError` and `UpdateError` are `#[non_exhaustive]` |
| `MemoryBudgets`, `ResidencyConfig`, `BudgetError`, `BudgetScope`, `MemoryUsage`, `Reservation`, `Residency`, `ResidencyState`, `GraphKey`, `GraphLoader`, `Footprint`, `LoadError`, `ResidencyError`, `MemoryError`, `WriteError`, `EvictionReport`, `Growth`; `Runtime::with_residency`, `Runtime::create_bounded`, `Runtime::register_unloaded`, `Runtime::try_reserve`, `Runtime::evict_to_low_watermark` and the other residency accessors; `Job::ensure_resident`, `Job::write_reserving`; `CreateError::IdTaken`, `CreateError::NoLoader` | Experimental | New in 1.4: memory budgets and whole-graph residency ([ADR 0020](architecture/0020-memory-budgets-and-whole-graph-residency.md), #159). Default settings are those proposed on #159. `BudgetError`, `ResidencyState`, `ResidencyError`, `MemoryError` and `WriteError` are `#[non_exhaustive]`. `Growth` and the over-budget refusals of `Job::write_reserving` follow [ADR 0023](architecture/0023-growth-reservation-and-reconciliation.md). The loader is mocked in tests until the v1.4 storage integration |
| `GraphCatalog`, `CatalogTxn`, `CatalogOptions`, `CatalogClock`, `CatalogOpenError`, `CatalogWriteError`, `CataloguedGraph`, `CreationKey`, `DataLayout`, `GraphDirs`, `GraphKind`, `KindError`, `Authority`, `Persistence`, `StartupReport`; `Runtime::register_catalogued`, `Runtime::create_loading_with_record`, `GraphRecord::with_revision`, `GraphRecord::with_persistence`, `GraphRecord::persistence` | Experimental | New in 1.4: the persistent catalog of graphs in the runtime ([ADR 0022](architecture/0022-persistent-catalog-and-idempotent-creation.md), #155, #157): data directory layout, startup rules, durability points of creation, record updates and deletion, creation idempotency. In cluster mode, `CatalogTxn::publish_ownership` (new in 1.5) records the epoch a node is about to claim, and `CatalogTxn::publish_ownerships` (new in 1.6) records the epochs of many graphs in one publication ([ADR 0026](architecture/0026-ownership-epochs-and-fencing.md)). `Authority`, `Persistence`, `CatalogOptions`, `CatalogOpenError`, `CatalogWriteError`, `CataloguedGraph`, `GraphDirs` and `StartupReport` are `#[non_exhaustive]` |
| `DurableLog`, `DurableOptions`, `DurableStores`, `DurabilityError`, `CheckpointTicket`, `CheckpointReport`, `CheckpointError`, `recover`, `open_checkpointed`, `Recovered`, `RecoveryReport`, `RecoveryError`, `GroupCommit`, `GroupWriteError`; `Job::write_group`, `GraphSync::restore_version` | Experimental | New in 1.4: the durable commit path of `knotrel/wal` graphs ([ADR 0019](architecture/0019-durable-writes.md), #158): append and sync under the write lock before visibility, group commit, the mutation idempotency window, checkpoints with segment retention, and recovery from the newest checkpoint and the log. `CheckpointReport`, `CheckpointError`, `Recovered`, `RecoveryReport`, `RecoveryError` and `GroupWriteError` are `#[non_exhaustive]`. `open_checkpointed` is new in 1.9: it opens the files of a bulk import, one checkpoint and an empty log, without restoring the checkpoint |
| `GroupPlan`, `PlannedBatch`, `LogAppender`; `GroupCommit::plan_group`, `Job::write_planned_fenced`, `DurableLog::appender`, `DurableLog::adopt`, `DurabilityError::diverged` | Experimental | New in 1.9: commits a group of writes without holding the graph lock during the sync ([ADR 0049](architecture/0049-reads-during-a-durable-commit.md), #446). `GroupCommit::plan_group` has a default that keeps the previous behavior. |
| `CommitGate`, `Wait`, `Waiting`; `recover_committed`; `GroupCommit::accepts_writes`, `GroupCommit::replicate`, `GroupPlan::replicate`, `GroupPlan::is_replicated`, `GroupPlan::unconfirmed`, `DurableLog::replicate_through`, `DurableLog::replicate`, `DurableLog::accepts_writes`, `DurableLog::is_replicated`, `DurableLog::record_epoch`, `LogAppender::replicate`, `LogAppender::is_replicated`, `DurabilityError::unconfirmed`, `DurabilityError::is_unconfirmed`, `GraphHandle::withhold`, `GraphHandle::write_withheld`, `GraphHandle::rebuild_failed`, `Refusal::Unreplicated` | Experimental | New in 1.9: a commit that waits for the other nodes of a replicated graph. Used by [replicated graphs](http-api.md#replicating-a-graph-cluster-mode-experimental-new-in-19) ([ADR 0056](architecture/0056-replicated-commits-and-the-turn.md)) |
| `OwnershipProvider`, `Ownership`, `OwnershipLease`, `LeaseClock`, `SystemClock`, `Fencing`, `FencingError`, `Refusal`, `FencedError`; `Runtime::enable_fencing`, `Runtime::is_fencing_enabled`, `Runtime::quarantined`, `GraphHandle::quarantine`, `GraphHandle::is_quarantined`, `GraphHandle::is_fenced`, `Job::write_fenced`, `Job::write_reserving_fenced`, `Job::read_fenced`, `Job::write_group_fenced`, `GraphStatus::Quarantined`, `AdmitError::Fenced` | Experimental | New in 1.5: ownership fencing of created graphs for cluster mode ([ADR 0026](architecture/0026-ownership-epochs-and-fencing.md), #161). Without `Runtime::enable_fencing` and without a quarantined graph, nothing changes. `Ownership`, `Refusal`, `FencingError` and `FencedError` are `#[non_exhaustive]` |
| `GraphHandle::raw_write`, `GraphHandle::queued_writes`, `GraphHandle::raw_read`, `GraphHandle::try_raw_write`, `GraphHandle::try_raw_read`, `GraphHandle::set_failure_mark_for_test`, `GraphHandle::lane_semaphore_for_test`, `GraphHandle::query_limiter_for_test`, `GraphSync::fields_mut_for_test`, `GraphSyncFields` | Internal | Behind the `test-support` feature: test instrumentation for the server's unit tests, unsupported in production |

## Rust: `knotrel-cluster`

**New in 1.5: part of cluster mode**
([ADR 0025](architecture/0025-etcd-control-plane.md),
[#161](https://github.com/knotrel/knotrel/issues/161)). The control plane of
cluster mode: the catalog of created graphs, node registrations and
ownership claims bound to node leases, migration records, cluster-wide
creation idempotency entries, capacity reservations, move requests and transfer tokens. Every cluster surface
starts Experimental (maintainer decision of 2026-12-05,
[ADR 0024](architecture/0024-whole-graph-distribution.md)), so the whole
public API of this crate is **Experimental**: it may change in a minor
release. The crate depends on no other Knotrel crate, and no foreign type
appears in its API. The enums are exhaustive; adding a variant is allowed
because the class is Experimental.

| Item | Class | Notes |
| --- | --- | --- |
| `ControlPlane`, `Watcher`, `BoxFuture`, `ControlPlaneResult` | Experimental | The control-plane primitives as atomic transactions with stated preconditions, usable as `dyn ControlPlane` |
| `ControlPlaneError`, `Conflict` | Experimental | Errors that say whether a transaction may have applied (only `ControlPlaneError::OutcomeUnknown`) |
| `ClusterNodeId`, `GraphId`, `TenantId`, `Epoch`, `Revision`, `LeaseId`, `LeaseTtl`, `CreationKey`, `RequestDigest`, `EtcdClusterId` | Experimental | Identifiers and counters: ownership epochs ([ADR 0026](architecture/0026-ownership-epochs-and-fencing.md)), store revisions and leases, and the etcd cluster a data directory belongs to |
| `CatalogEntry`, `GraphState`, `NodeRegistration`, `Claim`, `MigrationRecord`, `MigrationState`, `CutoverPosition`, `CreationEntry`, `Versioned` | Experimental | Stored values, with public fields ([ADR 0026](architecture/0026-ownership-epochs-and-fencing.md), [ADR 0028](architecture/0028-planned-migration-and-bounded-cutover.md), [ADR 0030](architecture/0030-graph-creation-in-cluster-mode.md), [ADR 0031](architecture/0031-owner-loss-and-catalog-cleanup.md)) |
| `NewGraph`, `CreationRequest`, `CreateOutcome`, `ClaimRequest`, `NewMigration`, `TransferRequest`, `LeaseGrant`, `GraphPage`, `WatchScope`, `WatchEvent`, `Change` | Experimental | Arguments and results of the transactions and watches |
| `Reservation`, `ReservationRequest`, `Room` | Experimental | Capacity reserved on a new graph's owner until it confirms the creation ([ADR 0030](architecture/0030-graph-creation-in-cluster-mode.md) decision 1), or on a move's destination while the move is requested |
| `MoveRequest`, `MoveRequestState`, `NewMoveRequest` | Experimental | An operator's request to move a graph, recorded with room reserved on the destination and carried out by the destination (new in 1.5) |
| `ReplicaSet`, `ReplicaAck`, `ReplicaSetChange`, `PromotionRequest`, `MAX_REPLICAS` | Experimental | New in 1.9: the copies of a replicated graph in its catalog entry, and the promotion of one of them. Used by [replicated graphs](http-api.md#replicating-a-graph-cluster-mode-experimental-new-in-19) ([ADR 0056](architecture/0056-replicated-commits-and-the-turn.md)) |
| `Drain` | Experimental | A node being drained: it takes no new graph, and it moves its graphs away (new in 1.5) |
| `TransferToken` | Experimental | Random token of a migration ([ADR 0029](architecture/0029-migration-transport-trust-boundary.md)); `Debug` redacts it |
| `TransferStep`, `TransferStepStatement`, `TransferStepSignature` | Experimental | A layout-2 step the source writes for its destination, what the destination signs for it, and the signature; signed and checked by `ControlPlane::sign_transfer_step` and `verify_transfer_step` ([ADR 0052](architecture/0052-signed-transfer-steps-on-layout-2.md)) |
| `CREATION_WINDOW_MS`, `MAX_CREATION_ENTRIES_PER_TENANT`, `MAX_CREATION_KEY_BYTES`, `MAX_RECORD_BYTES`, `MAX_URL_BYTES`, `MAX_ADVERTISED_BYTES`, `MAX_RESERVATIONS_PER_NODE`, `MAX_MOVE_REASON_BYTES` | Experimental | Bounds; the creation window keeps the 1.4 rule of [ADR 0022](architecture/0022-persistent-catalog-and-idempotent-creation.md) |
| `DestinationMove`, `SourceMove`, `MigrationObserver`, `CutoverBound`, `WriteGate`, `DestinationStatus`, `SourceStatus`, `Observed`, `TakeOver`, `ClaimTicket` | Experimental | Coordinator of a planned migration with the bounded write cutover of [ADR 0028](architecture/0028-planned-migration-and-bounded-cutover.md): each party's next transaction, and the answer its node gives for the graph during the move |
| `MemoryControlPlane`, `MemoryClient`, `ManualClock`, `Fault` | Experimental | Deterministic in-memory implementation with a controllable clock and fault injection, for tests |
| `EtcdControlPlane`, `EtcdConfig` | Experimental | Implementation on an etcd v3 cluster over TLS with a client certificate per node; the key layout under the prefix is internal and may change |
| `EXCLUSION_LEASE_TTL`, `EXCLUSION_DRIFT_PPM`, `EXCLUSION_WAIT` | Experimental | The exclusion timing of control-plane layout 2: the operator's wait TTL × (1 + ρ) = 10,100 ms (new in 1.8, [#409](https://github.com/knotrel/knotrel/issues/409), [ADR 0037](architecture/0037-per-node-write-isolation.md)) |
| `EtcdAuth`, `EtcdAuthMode`, `AuthProbe`, `EtcdControlPlane::connect_with_auth`, `ControlPlane::probe_auth` | Experimental | Per-node etcd authentication with a password file and tokens, and the probe that detects authentication turned off (new in 1.8, [ADR 0035](architecture/0035-per-node-etcd-authentication.md)) |
| `EtcdLayout2`, `EtcdControlPlane::layout_version`, `Layout2Admission`, `WriteRoleCheck`, `NodeSigningKey`, `SigningKeyState`, `MemberLimit`, `DEFAULT_MAX_TXN_OPS`, `max_nodes_for_max_txn_ops`, `parse_max_txn_ops`, `probe_max_txn_ops` | Experimental | Control-plane layout 2 on etcd: per-node write isolation, the node's signing key, and the `--max-txn-ops` node limit and probe (new in 1.8, [#409](https://github.com/knotrel/knotrel/issues/409), [ADR 0037](architecture/0037-per-node-write-isolation.md)) |
| `ControlPlane::nodes_with_creation`, `CreatedRegistration` | Experimental | Registrations with the revision that created each, for the rule that the older of two registrations naming one host keeps it (new in 1.8, [ADR 0033](architecture/0033-node-identity-and-certificate-binding.md) decision 3); the default implementation answers no revision |
| `EtcdObserver`, `EtcdRpc`, `EtcdOutcome`, `EtcdAuthReason`, `EtcdAuthOutcome` | Experimental | Observation of each request the etcd client sends (its gateway call, outcome and duration) and of each authentication (its reason and outcome), closed sets for metric labels (new in 1.8) |
| `run_operator_command`, `OperatorCommandError`, `OperatorErrorKind` | Experimental | The operator commands of control-plane layout 2 behind `knotrel-server cluster ...` (new in 1.8.0, [#409](https://github.com/knotrel/knotrel/issues/409), [cluster operations guide](cluster-operations.md)): `init`, `provision`, `generate-key`, `exclude`, `assign-adoption`, `list-keys`, `retire-key`, `revoke-key` and the layout upgrade of [ADR 0037](architecture/0037-per-node-write-isolation.md) decision 9, with `--yes`/`--dry-run`, the operator's own credentials and exit statuses 0 to 3. The commands, options and output are experimental in 1.8.0 and may change. New in 1.9: `rebuild-catalog`, and `OperatorCommandError::new` |
| `NodeInventory`, `InventoryCopy`, `InventoryState`, `CopyContent`, `CopyPosition`, `CatalogRebuild`, `read_catalog_rebuild`, `EtcdControlPlane::catalog_rebuild_unfinished` | Experimental | Rebuilding the catalog on a new etcd after the old one was lost (new in 1.9, [#343](https://github.com/knotrel/knotrel/issues/343), [ADR 0053](architecture/0053-rebuilding-the-catalog-and-releasing-copies.md)): what a node's data directory holds, as `cluster inventory` writes it, and what a node reads of the finished rebuild |

## Rust: `knotrel-client`

**New in 1.5.** The official Rust client of the HTTP API
([Using Knotrel from Rust](rust-client.md)). Its whole public API is
**Experimental**: it may change in a minor release. The crate depends on no
other Knotrel crate, and no foreign type appears in its API. The enums are
exhaustive; adding a variant is allowed because the class is Experimental.
The HTTP contract it speaks keeps its own classes ([HTTP API](#http-api)).

| Item | Class | Notes |
| --- | --- | --- |
| `Client`, `Graph` | Experimental | Asynchronous client with reusable connections, and a handle on the default graph or a created graph |
| `ClientBuilder`, `Credentials` | Experimental | Endpoints, trusted origins, deadline, connection settings, retry bounds, certificate authorities and gateway credentials; `Debug` redacts credentials and header values |
| `Error`, `Outcome`, `OutcomeUnknown`, `ServerError`, `OwnerHint`, `RoutingError`, `RoutingErrorKind`, `TransportError`, `TransportErrorKind` | Experimental | Errors that keep the HTTP status and the Knotrel code, and say whether the call may have applied (only `Error::OutcomeUnknown`) |
| `GraphId`, `IdempotencyKey`, `Operation`, `OperationResult`, `Batch`, `CreateGraph`, `GraphMode`, `GraphResource`, `ServerInfo`, `ClusterInfo` | Experimental | Requests and answers of the HTTP API; node identifiers are `u64` |

## Reclassified from Stable to Experimental

**Clearly marked list (decision 8 of 2026-11-22).** These items were covered
by a Stable rule of the 2026-11-21 classification (a blanket row or sentence)
and are Experimental from the 2026-11-22 corrections. The maintainer approved
each correction on the condition that it is called out here. Nothing else
moved from Stable to Experimental. The Rust items of this list are also
`[[narrowing]]` entries in `docs/api/public-api-policy.toml`, which CI
requires for any stable Rust item that is narrowed.

| Item | Previously Stable through | Finding |
| --- | --- | --- |
| `ServerConfig::with_inspection`, `ServerConfig::inspection` | The `ServerConfig` row ("`with_*`, accessors") | R6 |
| `ServerConfig::DEFAULT_FEEDER_RESERVED_JOBS`, `ServerConfig::MAX_FEEDER_RESERVED_JOBS` | The `ServerConfig` row ("`DEFAULT_*`/`MAX_*` constants") | R6 |
| HTTP error codes `inspection_disabled`, `inspection_unsupported`, `invalid_cursor` | "Every error `code` in `docs/openapi.yaml` is stable" | H8 |
| `/v1/info` field `inspection` | The stable `GET /v1/info` row | H8 |
| Label values `route="/v1/nodes"`, `route="/v1/nodes/{node}"`, `route="/v1/nodes/{node}/edges"`, `route="/v1/edges"` of `knotrel_http_requests_total` and `knotrel_http_request_duration_seconds`, and their series | "All 27 families … are stable", closed label value sets | M2 |

The M2 correction also named the `knotrel_build_info` label values
`engine="ett"` and `engine="hdt"`. The later decisions of 2026-11-22 made
both Stable again (stable interface, experimental engine), so they are not
narrowed.

Items that move the other way (now Stable): `router_with_lifecycle`
(Internal before), `EngineConfig::as_str`, `ConnectivityGraph::new`,
`with_limits`, `limits` and `engine` (unnamed before, R8), `LOG_FORMAT` (C2) and
the console variables `KNOTREL_UPSTREAM_TIMEOUT` (since renamed
`KNOTREL_CONSOLE_UPSTREAM_TIMEOUT`, v1.0 review item S13), `KNOTREL_CONSOLE_LISTEN` and
`KNOTREL_CONSOLE_SERVER_NAMES` (C1); from the later decisions of 2026-11-22,
`LifecycleStorage` and every ETT and HDT interface (`EngineConfig::EulerTour`,
`ForestGraph`, `ForestStats`, `EngineConfig::Hdt`, `HdtGraph`, `HdtStats`,
`HdtStorageStats`, `HdtLevelStorage`, `EngineConfig::is_experimental`,
`KNOTREL_ENGINE=ett` and `=hdt`, `engine="ett"` and `engine="hdt"`),
Experimental before.

## HTTP API

| Route | Class | Notes |
| --- | --- | --- |
| `GET /health`, `GET /ready` | Stable | |
| `GET /ready/cluster` | Experimental | New in 1.8: the [cluster readiness](http-api.md#cluster-readiness-cluster-mode-experimental) probe, in every mode (outside cluster mode it answers as `/ready`); marked `x-knotrel-stability: experimental`. New `reasons` values may be added; clients treat an unknown one as not ready |
| `GET /v1/info`, `GET /v1/stats` | Stable | Fields `feeder_reserved_jobs` (new in 0.9.0), `inspection`, `authentication` and `persistence` (new in 1.3) of `/v1/info`, and `source_id`, `source_epoch`, `applied_delivery_sequence` and `restored_snapshot` (new in 1.3) of `/v1/stats`: Experimental. The `engine` values `ett`, `hdt` and `cluster-forest` (new in 1.1) are Stable (stable interface, experimental engine); `experimental` reports the engine qualification and may stay `true` for them |
| `POST /v1/operations`, `POST /v1/batch` | Stable | Including the lifecycle operations |
| `POST /v1/feeder/session`, `/heartbeat`, `/import`, `/events`, `/barrier`, `/gap` | Stable | The feeder protocol of the [integration contract](integration-contract.md) |
| `GET /v1/nodes`, `GET /v1/nodes/{node}`, `GET /v1/nodes/{node}/edges`, `GET /v1/edges` | Experimental | Inspection routes, opt-in, added in 0.8.0; marked `x-knotrel-stability: experimental` in `docs/openapi.yaml` |
| `POST /v1/graphs/{graph_id}/backups`, `GET /v1/backups`, `GET /v1/backups/{backup_id}`, `POST /v1/backups/{backup_id}/restore`, `POST /v1/graphs/{graph_id}/replace` | Experimental | New in 1.4, with `KNOTREL_BACKUP_DIR` ([ADR 0021](architecture/0021-backup-restore-and-format-upgrade.md)); marked `x-knotrel-stability: experimental`. Their error codes `backups_disabled`, `backup_not_found`, `backup_exists`, `backup_in_progress`, `backup_incomplete`, `backup_corrupt`, `backup_unsupported`, `backup_unsupported_version`, `nothing_to_back_up` and `graph_id_taken` are Experimental. The backup set layout is described by its manifest; the files are an internal format, read only by Knotrel |
| `POST /v1/import`, `POST /v1/graphs/{graph_id}/import` | Experimental | New in 1.8: the [bulk import](http-api.md#bulk-import-experimental-new-in-18) of an empty durable graph ([ADR 0048](architecture/0048-bulk-import-of-durable-graphs.md)); marked `x-knotrel-stability: experimental`. The line format of its body and its error code `import_stalled` are Experimental with it |
| `GET /v1/cluster/nodes`, `GET /v1/cluster/graphs`, `GET /v1/cluster/graphs/{graph_id}`, `POST` and `DELETE /v1/cluster/graphs/{graph_id}/move`, `POST` and `DELETE /v1/cluster/nodes/{node}/drain`, `POST /v1/cluster/graphs/{graph_id}/adopt`, `GET /v1/cluster/copies`, `DELETE /v1/cluster/copies/{graph_id}`, `POST /v1/cluster/copies/{graph_id}/release` (new in 1.9), `POST /v1/cluster/graphs/{graph_id}/promote` (new in 1.9) | Experimental | New in 1.5, only in cluster mode (without it the paths are unknown, as in 1.4): the [cluster administration](http-api.md#cluster-administration-cluster-mode-experimental) routes, with the role `cluster-admin`, which exists only in cluster mode (without it the header value `cluster-admin` is an unknown role and answers 401 `unauthenticated`, as in 1.4); marked `x-knotrel-stability: experimental`. Their error codes `adoption_refused`, `cluster_node_not_found`, `cluster_unavailable`, `copy_corrupt`, `move_refused`, `promotion_not_assigned`, `promotion_refused` and `release_refused` are Experimental |
| `POST /v1/snapshots` | Experimental | New in 1.3, with `KNOTREL_SNAPSHOT_DIR` ([ADR 0016](architecture/0016-authority-snapshots-and-restore.md)); marked `x-knotrel-stability: experimental` |
| `GET /metrics` | Stable | Families: see below |

Response headers `X-Knotrel-Instance-Id`, `X-Knotrel-Graph-Id`,
`X-Knotrel-Generation`, `X-Knotrel-State-Version`,
`X-Knotrel-Source-Position`, `X-Knotrel-Sync-Status` and `ETag` are stable.
Every error `code` in `docs/openapi.yaml` is stable except
`inspection_disabled`, `inspection_unsupported` and `invalid_cursor`, which
only the experimental inspection routes emit and are Experimental, and
`snapshots_disabled`, `snapshot_in_progress` and `snapshot_failed` (new in
1.3), which only the experimental snapshot route emits and are Experimental,
`unauthenticated` and `forbidden` (new in 1.3), which only the experimental
authentication extension emits and are Experimental, like the request headers
`X-Knotrel-Auth-Subject`, `X-Knotrel-Auth-Tenant`, `X-Knotrel-Auth-Roles`, the
reserved `X-Knotrel-Auth-` prefix and the `WWW-Authenticate` challenge;
`message` texts are internal.

OpenAPI marks stability per operation only. The experimental `/v1/info`
fields and inspection error codes carry no marker there, so
`scripts/check-openapi-compat.py` treats their removal as breaking: it is
done only with an entry in `docs/api/approved-breaking-changes.yaml`.

## Configuration

| Variable | Class |
| --- | --- |
| `KNOTREL_ADDR`, `KNOTREL_ALLOW_NON_LOOPBACK`, `KNOTREL_MODE`, `KNOTREL_MAX_PENDING_JOBS`, `KNOTREL_MAX_NODES`, `KNOTREL_MAX_EDGES`, `KNOTREL_MAX_CONNECTIONS`, `KNOTREL_HEADER_READ_TIMEOUT_MS`, `KNOTREL_REQUEST_TIMEOUT_MS`, `KNOTREL_SHUTDOWN_TIMEOUT_MS`, `KNOTREL_MAX_IMPORT_BODY_BYTES`, `KNOTREL_DEDUP_WINDOW_SIZE`, `KNOTREL_METRICS_ENABLED`, `KNOTREL_TOPOLOGY_LIFECYCLE` | Stable |
| `KNOTREL_ENGINE` | Stable for `compact-bfs`, `ett`, `hdt` and `cluster-forest` (new in 1.1) (`ett`, `hdt` and `cluster-forest`: stable interface, experimental engine, [compatibility.md](compatibility.md#22-stable-interface-experimental-engine)) |
| `KNOTREL_INSPECTION` | Experimental (with the inspection routes) |
| `KNOTREL_FEEDER_RESERVED_JOBS` | Experimental (new in 0.9.0) |
| `KNOTREL_AUTH`, `KNOTREL_AUTH_TRUSTED_PEERS` | Experimental (new in 1.3, [ADR 0017](architecture/0017-authentication-and-trust-boundary.md)) |
| `KNOTREL_SNAPSHOT_DIR` | Experimental (new in 1.3, [ADR 0016](architecture/0016-authority-snapshots-and-restore.md)) |
| `KNOTREL_DATA_DIR`, `KNOTREL_MAX_GRAPHS` | Experimental (new in 1.4, [ADR 0022](architecture/0022-persistent-catalog-and-idempotent-creation.md)) |
| `KNOTREL_BACKUP_DIR` | Experimental (new in 1.4, [ADR 0021](architecture/0021-backup-restore-and-format-upgrade.md)) |
| `KNOTREL_BACKUP_STALL_TIMEOUT_MS` | Experimental (new in 1.9, [ADR 0054](architecture/0054-shared-backup-directory.md)) |
| `KNOTREL_WAL_CHECKPOINT_BYTES` | Experimental (new in 1.4, [ADR 0019](architecture/0019-durable-writes.md)) |
| `KNOTREL_STORAGE_FORMAT_UPGRADE` | Experimental (new in 1.5, [ADR 0021](architecture/0021-backup-restore-and-format-upgrade.md) decision 7) |
| `KNOTREL_IMPORT_STALL_TIMEOUT_MS` | Experimental (new in 1.8, [ADR 0048](architecture/0048-bulk-import-of-durable-graphs.md)) |
| `KNOTREL_TLS`, `KNOTREL_TLS_CERT_FILE`, `KNOTREL_TLS_KEY_FILE` | Experimental (new in 1.9, [ADR 0036](architecture/0036-client-listener-tls.md)) |
| `KNOTREL_AUTH=client-certificate`, `KNOTREL_TLS_CLIENT_CA_FILE`, `KNOTREL_AUTH_CERTIFICATE_MAP_FILE` and the format of the map | Experimental (new in 1.9, [ADR 0055](architecture/0055-client-certificate-identity.md)) |
| `KNOTREL_MODE=durable` | Experimental (new in 1.4, [ADR 0019](architecture/0019-durable-writes.md)); the other `KNOTREL_MODE` values stay Stable |
| `LOG_FORMAT` | Stable: `json` (any case) selects JSON log lines, any other value or none selects text. The content of log lines is internal |
| `RUST_LOG` | Internal: filter syntax owned by `tracing-subscriber`; the default is `info` |
| `KNOTREL_CONSOLE_*` prefix, `KNOTREL_UPSTREAM`, `KNOTREL_UPSTREAM_TIMEOUT` | Stable: reserved for the console container. The server defines no setting under these names and ignores them (no startup failure), so one environment file can configure both; every other unknown `KNOTREL_*` name fails startup |

## Metrics

All 27 families of the [observability contract](observability-contract.md)
are stable: name, type, unit and label names. Label values documented as
closed sets (for example `kind`, `reason`, `result`, `lane`) are extended only
additively. These label values are experimental, with the surfaces they
describe:

- `kind="inspect"`, with the inspection routes;
- `kind="snapshot"` and the families `knotrel_snapshot_operations_total`,
  `knotrel_snapshot_last_success_timestamp_seconds` and
  `knotrel_snapshot_bytes` (new in 1.3, registered only with
  `KNOTREL_SNAPSHOT_DIR`), with `POST /v1/snapshots`; they are not among the
  27 stable families;
- the families `knotrel_tls_reloads_total` and
  `knotrel_tls_handshake_failures_total` (new in 1.9, registered only with
  `KNOTREL_TLS=server`); they are not among the 27 stable families;
- the family `knotrel_client_certificate_reloads_total` (new in 1.9,
  registered only with `KNOTREL_AUTH=client-certificate`); it is not among the
  27 stable families;
- the families `knotrel_backup_operations_total`, `knotrel_backup_bytes_total`,
  `knotrel_backup_records_total`, `knotrel_backup_duration_seconds_total` and
  `knotrel_backup_last_success_timestamp_seconds` (new in 1.4, registered only
  with `KNOTREL_BACKUP_DIR`,
  [contract section 26](observability-contract.md#26-backup-metrics-experimental-new-in-14)),
  with the backup routes; they are not among the 27 stable families;
- `route="/v1/nodes"`, `route="/v1/nodes/{node}"`, `route="/v1/nodes/{node}/edges"`
  and `route="/v1/edges"`, with every series that carries them, with the
  inspection routes (the series are registered even when inspection is off).

`engine="ett"` and `engine="hdt"` of `knotrel_build_info` are stable, with
the stable interfaces of the experimental engines.

`knotrel_build_info{version}` is an open set: it carries the crate version.

The `lane` label of `knotrel_graph_jobs_outstanding`,
`knotrel_graph_job_capacity` and `knotrel_requests_rejected_total` (new in
1.0.0, [contract section 21](observability-contract.md#21-per-lane-admission-metrics-v100))
is stable. Its values are a closed set: `shared`, `feeder_data`,
`feeder_control`, `import`, plus `none` on `knotrel_requests_rejected_total`
for `shutting_down` and `unavailable`. For a lane, outstanding and capacity
always refer to that same lane, and outstanding never exceeds capacity.
Adding the label to these existing families is an approved exception of the
1.0 contract freeze (decision 7), to be listed in the v1.0.0 release notes.

## Other artifacts

| Artifact | Class |
| --- | --- |
| Console UI and its container configuration (`KNOTREL_CONSOLE_UPSTREAM`, `KNOTREL_CONSOLE_UPSTREAM_TIMEOUT`, `KNOTREL_CONSOLE_LISTEN`, `KNOTREL_CONSOLE_SERVER_NAMES`, `KNOTREL_CONSOLE_SERVER_LABEL`) | Stable for configuration; the UI itself carries no API promise. `KNOTREL_UPSTREAM` and `KNOTREL_UPSTREAM_TIMEOUT` are deprecated aliases of the two upstream variables, supported throughout 1.x with the precedence rule of [console.md](console.md#container-configuration); their removal follows the [deprecation rule](compatibility.md#4-deprecation) |
| Console static archive layout | Internal |
| `integrations/postgres-feeder` (code, settings, positions, exit codes) | Example: no promise ([compatibility.md](compatibility.md#7-what-this-does-not-cover)) |
| Log messages and fields | Internal |
