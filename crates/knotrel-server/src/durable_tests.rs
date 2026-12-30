//! The durable write path of the server (ADR 0019, #158) on every engine:
//! acknowledgment after the sync, replay at restart, mutation idempotency
//! and recovery check R1, checkpoints and recovery check R2, a sync failure,
//! group commit under concurrency and the feeder refusal.

use super::*;
use crate::api::WireNode;
use crate::durable::{OpenedGraph, open_dirs, open_stores, prepare_dirs};
use crate::snapshot::GraphSettings;
use knotrel_core::GraphLimits;
use knotrel_runtime::{DurableOptions, DurableStores};
use knotrel_storage::wal::{CommitPosition, LocalLogOptions, LocalLogStore, LogStore};
use std::path::{Path, PathBuf};

/// Planned commit groups (ADR 0049).
#[path = "plan_tests.rs"]
mod plan_tests;
/// Replicated commits (ADR 0056).
#[path = "replication/commit_tests.rs"]
mod replicated_tests;

#[path = "replication/follower_tests.rs"]
mod follower_tests;

const ENGINES: [EngineConfig; 4] = [
    EngineConfig::CompactBfs,
    EngineConfig::EulerTour,
    EngineConfig::Hdt,
    EngineConfig::ClusterForest,
];

/// Whether `engine` supports the topology lifecycle.
fn lifecycle_engine(engine: EngineConfig) -> bool {
    matches!(
        engine,
        EngineConfig::CompactBfs | EngineConfig::ClusterForest
    )
}

/// A unique data directory of one graph, removed on drop.
struct GraphDir(PathBuf);

impl GraphDir {
    fn new(name: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "knotrel-server-durable-{name}-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let graph = Self(dir);
        prepare_dirs(DEFAULT_GRAPH_ID, &graph.wal(), &graph.snapshots()).unwrap();
        graph
    }

    fn wal(&self) -> PathBuf {
        self.0.join("wal")
    }

    fn snapshots(&self) -> PathBuf {
        self.0.join("snapshots")
    }
}

impl Drop for GraphDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn settings(engine: EngineConfig) -> GraphSettings {
    GraphSettings {
        engine,
        limits: GraphLimits::default(),
        lifecycle: lifecycle_engine(engine),
        inspection: false,
    }
}

fn options(checkpoint_bytes: u64) -> DurableOptions {
    DurableOptions {
        checkpoint_bytes,
        ..DurableOptions::default()
    }
}

fn config(engine: EngineConfig) -> crate::ServerConfig {
    crate::ServerConfig::default()
        .with_topology_lifecycle(lifecycle_engine(engine))
        .expect("a lifecycle engine")
}

fn service_of(opened: OpenedGraph, engine: EngineConfig) -> Service {
    let state = GraphState::durable(opened, DEFAULT_GRAPH_ID);
    Service::with_default_state(state, 64, Lifecycle::ready(), &config(engine))
}

/// Opens (recovers) the durable default graph in `dir`.
fn open(dir: &GraphDir, engine: EngineConfig, checkpoint_bytes: u64) -> Service {
    let opened = open_dirs(
        DEFAULT_GRAPH_ID,
        &dir.wal(),
        &dir.snapshots(),
        settings(engine),
        options(checkpoint_bytes),
        16,
    )
    .unwrap();
    service_of(opened, engine)
}

fn n(id: u64) -> WireNode {
    WireNode(id)
}

fn link(source: u64, target: u64) -> Operation {
    Operation::Link {
        source: n(source),
        target: n(target),
    }
}

fn connected(source: u64, target: u64) -> Operation {
    Operation::Connected {
        source: n(source),
        target: n(target),
    }
}

/// Outcomes as JSON text, for comparisons.
fn json(outcomes: &[Outcome]) -> String {
    serde_json::to_string(outcomes).unwrap()
}

async fn version(service: &Service) -> String {
    service
        .stats(&Target::Default)
        .await
        .unwrap()
        .state_version
        .clone()
}

async fn is_connected(service: &Service, source: u64, target: u64) -> bool {
    let result = service
        .execute_operation(&Target::Default, connected(source, target))
        .await
        .unwrap();
    matches!(result.outcomes[0], Outcome::Connected { connected: true })
}

/// Waits until `service` and every job it started are gone, so the stores'
/// locks are released before the graph is reopened.
///
/// Background jobs, such as an automatic checkpoint, hold a clone of the
/// service until they finish, so this waits for the last clone rather than
/// yielding once.
async fn close(service: Service) {
    let inner = Arc::downgrade(&service.0);
    drop(service);
    let start = std::time::Instant::now();
    while inner.strong_count() > 0 {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "a job of the closed service is still running"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn acknowledged_writes_are_replayed_after_a_restart_on_every_engine() {
    for engine in ENGINES {
        let dir = GraphDir::new("replay");
        let service = open(&dir, engine, 0);
        let mut ops = vec![link(1, 2), link(2, 3), link(3, 4), connected(1, 4)];
        ops.push(Operation::Cut {
            source: n(2),
            target: n(3),
        });
        ops.push(connected(1, 4));
        // An operation that fails keeps its error outcome in the record.
        ops.push(link(5, 5));
        let result = service.execute(&Target::Default, ops).await.unwrap();
        assert!(matches!(
            result.outcomes[3],
            Outcome::Connected { connected: true }
        ));
        assert!(matches!(
            result.outcomes[5],
            Outcome::Connected { connected: false }
        ));
        assert!(
            matches!(result.outcomes[6], Outcome::Error { .. }),
            "{engine:?}"
        );
        if lifecycle_engine(engine) {
            let lifecycle = vec![
                Operation::SetEdgeEnabled {
                    source: n(1),
                    target: n(2),
                    enabled: false,
                },
                Operation::SetNodeActive {
                    node: n(4),
                    active: false,
                },
                Operation::RemoveNode { node: n(3) },
            ];
            service.execute(&Target::Default, lifecycle).await.unwrap();
        }
        // A batch that changes nothing writes no record.
        service
            .execute(&Target::Default, vec![link(1, 2)])
            .await
            .unwrap();
        let before = version(&service).await;
        let stats_before = service.stats(&Target::Default).await.unwrap();
        let counts = (stats_before.node_count, stats_before.edge_count);
        close(service).await;

        let service = open(&dir, engine, 0);
        assert_eq!(version(&service).await, before, "{engine:?}");
        let stats = service.stats(&Target::Default).await.unwrap();
        assert_eq!((stats.node_count, stats.edge_count), counts, "{engine:?}");
        assert!(!is_connected(&service, 1, 4).await, "{engine:?}");
        assert_eq!(
            is_connected(&service, 1, 2).await,
            !lifecycle_engine(engine),
            "{engine:?}"
        );
        close(service).await;
    }
}

#[tokio::test]
async fn r1_crash_after_the_commit_before_the_response_then_retry_on_every_engine() {
    for engine in ENGINES {
        let dir = GraphDir::new("r1");
        let service = open(&dir, engine, 0);
        service
            .execute(&Target::Default, vec![link(1, 2)])
            .await
            .unwrap();
        let batch = || vec![link(2, 3), connected(1, 3), link(9, 9)];
        // The mutation is synced; its response is lost with the process.
        let original = service
            .execute_keyed(&Target::Default, batch(), Some("retry-1".into()))
            .await
            .unwrap();
        close(service).await;

        let service = open(&dir, engine, 0);
        let version_before = version(&service).await;
        let retried = service
            .execute_keyed(&Target::Default, batch(), Some("retry-1".into()))
            .await
            .unwrap();
        assert_eq!(
            json(&retried.outcomes),
            json(&original.outcomes),
            "{engine:?}"
        );
        assert_eq!(version(&service).await, version_before, "applied nothing");
        // The same key with a different request is refused.
        let reused = service
            .execute_keyed(&Target::Default, vec![link(7, 8)], Some("retry-1".into()))
            .await;
        assert_eq!(reused.unwrap_err(), ServiceError::IdempotencyKeyReused);
        // The same operation through the other route is another request.
        let other_route = service
            .execute_operation_keyed(&Target::Default, link(2, 3), Some("retry-1".into()))
            .await;
        assert_eq!(other_route.unwrap_err(), ServiceError::IdempotencyKeyReused);
        assert!(!is_connected(&service, 7, 8).await);
        assert_eq!(version(&service).await, version_before);
        close(service).await;

        // Present exactly once after another restart.
        let service = open(&dir, engine, 0);
        assert_eq!(version(&service).await, version_before, "{engine:?}");
        assert!(is_connected(&service, 1, 3).await);
        close(service).await;
    }
}

/// The checkpoint files of a graph directory, oldest first.
fn checkpoint_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "knrs"))
        .collect();
    files.sort();
    files
}

#[tokio::test]
async fn r2_crash_during_a_checkpoint_on_every_engine() {
    for engine in ENGINES {
        let dir = GraphDir::new("r2");
        let service = open(&dir, engine, 0);
        for node in 0..30u64 {
            let key = format!("k{node}");
            service
                .execute_operation_keyed(&Target::Default, link(node, node + 1), Some(key))
                .await
                .unwrap();
        }
        let first = service.create_snapshot().await.unwrap().unwrap();
        assert_eq!(first.state_version, "30", "{engine:?}");
        for node in 30..50u64 {
            service
                .execute_operation(&Target::Default, link(node, node + 1))
                .await
                .unwrap();
        }
        service.checkpoint(&Target::Default).await.unwrap().unwrap();
        for node in 50..60u64 {
            service
                .execute_operation(&Target::Default, link(node, node + 1))
                .await
                .unwrap();
        }
        close(service).await;
        assert_eq!(checkpoint_files(&dir.snapshots()).len(), 2);

        // During the write and before the rename: a temporary file.
        let newest = checkpoint_files(&dir.snapshots()).pop().unwrap();
        let bytes = std::fs::read(&newest).unwrap();
        let temp = dir
            .snapshots()
            .join("snapshot-00000000000000000099.knrs.tmp");
        std::fs::write(&temp, &bytes[..bytes.len() / 2]).unwrap();
        let service = open(&dir, engine, 0);
        assert_eq!(version(&service).await, "60", "{engine:?}");
        assert!(!temp.exists());
        close(service).await;

        // After the rename and before the directory sync, torn by a power
        // loss: the newest checkpoint is invalid, the older one is used.
        std::fs::write(&newest, &bytes[..bytes.len() - 5]).unwrap();
        let service = open(&dir, engine, 0);
        assert_eq!(version(&service).await, "60", "{engine:?}");
        assert!(is_connected(&service, 0, 60).await, "{engine:?}");
        // The window came through the older checkpoint and the log.
        let retried = service
            .execute_operation_keyed(&Target::Default, link(3, 4), Some("k3".into()))
            .await
            .unwrap();
        assert!(matches!(
            retried.outcomes[0],
            Outcome::Changed { changed: true }
        ));
        assert_eq!(version(&service).await, "60");
        close(service).await;
    }
}

#[tokio::test]
async fn checkpoints_remove_covered_segments_and_start_automatically() {
    let dir = GraphDir::new("auto");
    // Small segments, so retention has something to remove.
    let small = LocalLogOptions {
        segment_bytes: 512,
        ..LocalLogOptions::default()
    };
    let (log, _) = LocalLogStore::open(dir.wal(), DEFAULT_GRAPH_ID, small).unwrap();
    let engine = EngineConfig::CompactBfs;
    let opened = open_stores(
        DurableStores {
            graph_id: DEFAULT_GRAPH_ID.into(),
            log: Arc::new(log),
            checkpoints: Arc::new(crate::durable::checkpoint_store(&dir.snapshots()).unwrap()),
            options: options(2048),
        },
        settings(engine),
        16,
    )
    .unwrap();
    let service = service_of(opened, engine);
    for node in 0..200u64 {
        service
            .execute_operation(&Target::Default, link(node, node + 1))
            .await
            .unwrap();
    }
    logs();
    // Automatic checkpoints run in the background. A manual checkpoint once
    // none runs; segments can only have been removed (below) if an
    // automatic one ran before it, since removal needs two checkpoints.
    let taken = loop {
        match service.checkpoint(&Target::Default).await.unwrap() {
            Err(crate::snapshot::SnapshotRefusal::InProgress) => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            other => break other.unwrap(),
        }
    };
    assert_eq!(taken.state_version, "200");
    assert_eq!(checkpoint_files(&dir.snapshots()).len(), 2);
    close(service).await;
    let (log, _) =
        LocalLogStore::open(dir.wal(), DEFAULT_GRAPH_ID, LocalLogOptions::default()).unwrap();
    assert!(
        log.first_position() > CommitPosition::ZERO,
        "segments were removed"
    );
    drop(log);
    let service = open(&dir, engine, 0);
    assert_eq!(version(&service).await, "200");
    close(service).await;
}

#[tokio::test]
async fn a_sync_failure_answers_durability_failed_and_fails_the_graph() {
    let dir = GraphDir::new("sync-failure");
    let log = Arc::new(knotrel_storage::wal::MemoryLogStore::new(
        DEFAULT_GRAPH_ID,
        CommitPosition::ZERO,
        16,
    ));
    let checkpoints = knotrel_storage::LocalStore::open(
        dir.snapshots(),
        knotrel_storage::LocalStoreOptions::default(),
    )
    .unwrap();
    let engine = EngineConfig::CompactBfs;
    let opened = open_stores(
        DurableStores {
            graph_id: DEFAULT_GRAPH_ID.into(),
            log: Arc::clone(&log) as Arc<dyn LogStore>,
            checkpoints: Arc::new(checkpoints),
            options: options(0),
        },
        settings(engine),
        16,
    )
    .unwrap();
    let service = service_of(opened, engine);
    service
        .execute(&Target::Default, vec![link(1, 2)])
        .await
        .unwrap();
    log.fail_next_sync(std::io::ErrorKind::Other);
    let failed = service.execute(&Target::Default, vec![link(2, 3)]).await;
    assert_eq!(failed.unwrap_err(), ServiceError::DurabilityFailed);
    // Nothing is served from memory any more, reads and writes included.
    assert!(service.is_unavailable());
    assert_eq!(
        service
            .execute(&Target::Default, vec![link(3, 4)])
            .await
            .unwrap_err(),
        ServiceError::Unavailable
    );
    assert_eq!(
        service
            .execute_operation(&Target::Default, connected(1, 2))
            .await
            .unwrap_err(),
        ServiceError::Unavailable
    );
    assert_eq!(
        service.stats(&Target::Default).await.unwrap_err(),
        ServiceError::Unavailable
    );
}

#[tokio::test]
async fn concurrent_writers_are_group_committed_in_order() {
    let dir = GraphDir::new("group");
    let engine = EngineConfig::CompactBfs;
    let service = open(&dir, engine, 0);
    let writers: Vec<_> = (0..32u64)
        .map(|node| {
            let service = service.clone();
            tokio::spawn(async move {
                service
                    .execute_operation(&Target::Default, link(node, 1000))
                    .await
                    .unwrap()
            })
        })
        .collect();
    for writer in writers {
        let result = writer.await.unwrap();
        assert!(matches!(
            result.outcomes[0],
            Outcome::Changed { changed: true }
        ));
    }
    assert_eq!(version(&service).await, "32");
    close(service).await;
    let service = open(&dir, engine, 0);
    assert_eq!(version(&service).await, "32");
    for node in 0..32 {
        assert!(is_connected(&service, node, 1000).await);
    }
    close(service).await;
}

#[tokio::test]
async fn feeder_requests_on_a_durable_graph_answer_authority_mismatch() {
    let dir = GraphDir::new("feeder");
    let service = open(&dir, EngineConfig::CompactBfs, 0);
    let request = SessionRequest {
        instance_id: service.instance_id().into(),
        feeder_session_id: "s".into(),
        feeder_epoch: 1,
        lease_duration_ms: 10_000,
    };
    assert!(matches!(
        service.register_session(&Target::Default, request).await,
        Err(FeederError::AuthorityMismatch)
    ));
    close(service).await;
}

/// A durable default graph on an in-memory log, which a test can make fail.
fn memory_service(dir: &GraphDir) -> (Service, Arc<knotrel_storage::wal::MemoryLogStore>) {
    let log = Arc::new(knotrel_storage::wal::MemoryLogStore::new(
        DEFAULT_GRAPH_ID,
        CommitPosition::ZERO,
        16,
    ));
    let engine = EngineConfig::CompactBfs;
    let opened = open_stores(
        DurableStores {
            graph_id: DEFAULT_GRAPH_ID.into(),
            log: Arc::clone(&log) as Arc<dyn LogStore>,
            checkpoints: Arc::new(crate::durable::checkpoint_store(&dir.snapshots()).unwrap()),
            options: options(0),
        },
        settings(engine),
        16,
    )
    .unwrap();
    (service_of(opened, engine), log)
}

async fn answer(response: axum::response::Response) -> (axum::http::StatusCode, serde_json::Value) {
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 16)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

fn keyed(key: &str) -> axum::http::HeaderMap {
    let mut headers = axum::http::HeaderMap::new();
    headers.insert("idempotency-key", key.parse().unwrap());
    headers
}

#[tokio::test]
async fn http_answers_on_a_durable_graph() {
    use crate::api::{Batch, SimdJson, batch, single};
    use axum::extract::State;
    use axum::http::{HeaderMap, StatusCode};
    let dir = GraphDir::new("http");
    let (service, log) = memory_service(&dir);
    let state = || State(service.clone());

    // A malformed key is refused before anything runs.
    let (status, body) =
        answer(single(state(), None, keyed(""), Ok(SimdJson(link(1, 2)))).await).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["code"], "invalid_request");
    let (status, _) = answer(
        batch(
            state(),
            None,
            keyed(&"k".repeat(65)),
            Ok(SimdJson(Batch {
                operations: vec![link(1, 2)],
            })),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    // Queries ignore the header (here: 404, the nodes are unknown).
    let (status, body) =
        answer(single(state(), None, keyed(""), Ok(SimdJson(connected(1, 2)))).await).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["code"], "unknown_node");

    // A retry replays; the same key with another request is refused.
    let (status, first) =
        answer(single(state(), None, keyed("a"), Ok(SimdJson(link(1, 2)))).await).await;
    assert_eq!(status, StatusCode::OK);
    let (status, retry) =
        answer(single(state(), None, keyed("a"), Ok(SimdJson(link(1, 2)))).await).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first["outcome"], retry["outcome"]);
    let (status, body) =
        answer(single(state(), None, keyed("a"), Ok(SimdJson(link(2, 3)))).await).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["code"], "idempotency_key_reused");

    // Feeder routes refuse a durable graph.
    let session = SessionRequest {
        instance_id: service.instance_id().into(),
        feeder_session_id: "s".into(),
        feeder_epoch: 1,
        lease_duration_ms: 10_000,
    };
    let (status, body) =
        answer(crate::api::feeder_session(HeaderMap::new(), state(), Ok(SimdJson(session))).await)
            .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["code"], "authority_mismatch");
    let heartbeat = || HeartbeatRequest {
        instance_id: service.instance_id().into(),
        feeder_session_id: "s".into(),
        feeder_epoch: 1,
    };
    let (status, body) = answer(
        crate::api::feeder_heartbeat(HeaderMap::new(), state(), Ok(SimdJson(heartbeat()))).await,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["code"], "authority_mismatch");
    assert!(matches!(
        service.heartbeat(&Target::Default, heartbeat()).await,
        Err(FeederError::AuthorityMismatch)
    ));
    assert_eq!(
        answer(crate::api::feeder_error(FeederError::AuthorityMismatch))
            .await
            .0,
        StatusCode::CONFLICT
    );

    // The snapshot route takes a checkpoint.
    let (status, body) = answer(crate::api::create_snapshot(state()).await).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // A failed sync answers 503 durability_failed.
    log.fail_next_sync(std::io::ErrorKind::Other);
    let (status, body) = answer(
        batch(
            state(),
            None,
            HeaderMap::new(),
            Ok(SimdJson(Batch {
                operations: vec![link(5, 6)],
            })),
        )
        .await,
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["code"], "durability_failed");
}

#[tokio::test]
async fn checkpoints_are_refused_off_durable_graphs_and_report_failures() {
    // Not durable.
    let config = crate::ServerConfig::default();
    let plain = Service::with_config(
        knotrel_core::ConnectivityGraph::default(),
        2,
        Lifecycle::ready(),
        &config,
    );
    assert!(matches!(
        plain.checkpoint(&Target::Default).await.unwrap(),
        Err(crate::snapshot::SnapshotRefusal::Disabled)
    ));

    // The checkpoint directory is gone: publication fails, the graph serves.
    let dir = GraphDir::new("checkpoint-fails");
    let service = open(&dir, EngineConfig::CompactBfs, 0);
    service
        .execute_operation(&Target::Default, link(1, 2))
        .await
        .unwrap();
    std::fs::remove_dir_all(dir.snapshots()).unwrap();
    assert!(matches!(
        service.checkpoint(&Target::Default).await.unwrap(),
        Err(crate::snapshot::SnapshotRefusal::Failed(_))
    ));
    assert!(is_connected(&service, 1, 2).await);
    close(service).await;
}

#[tokio::test]
async fn opening_refuses_missing_logs_and_incompatible_checkpoints() {
    let missing = std::env::temp_dir().join(format!("knotrel-missing-{}", std::process::id()));
    let error = open_dirs(
        DEFAULT_GRAPH_ID,
        &missing.join("wal"),
        &missing.join("snapshots"),
        settings(EngineConfig::CompactBfs),
        options(0),
        16,
    )
    .err()
    .unwrap();
    assert!(error.contains("missing"), "{error}");
    // The log cannot be created under a file.
    let file = GraphDir::new("prepare-file");
    let blocker = file.0.join("blocker");
    std::fs::write(&blocker, b"x").unwrap();
    assert!(prepare_dirs("g", &blocker.join("wal"), &blocker.join("snapshots")).is_err());

    // A checkpoint with an inactive node and three nodes.
    let dir = GraphDir::new("incompatible");
    let engine = EngineConfig::CompactBfs;
    let service = open(&dir, engine, 0);
    service
        .execute(
            &Target::Default,
            vec![
                link(1, 2),
                link(2, 3),
                Operation::SetNodeActive {
                    node: n(3),
                    active: false,
                },
            ],
        )
        .await
        .unwrap();
    service.checkpoint(&Target::Default).await.unwrap().unwrap();
    close(service).await;
    let reopen = |settings: GraphSettings| {
        open_dirs(
            DEFAULT_GRAPH_ID,
            &dir.wal(),
            &dir.snapshots(),
            settings,
            options(0),
            16,
        )
        .err()
        .unwrap()
    };
    let error = reopen(GraphSettings {
        lifecycle: false,
        ..settings(engine)
    });
    assert!(error.contains("LIFECYCLE"), "{error}");
    let error = reopen(GraphSettings {
        limits: GraphLimits {
            max_nodes: Some(2),
            ..GraphLimits::default()
        },
        ..settings(engine)
    });
    // The checkpoint is skipped as over the limits; the log, which starts at
    // zero, is then replayed and exceeds them too.
    assert!(error.contains("node limit exceeded"), "{error}");
}

#[test]
fn replay_refuses_records_that_disagree_with_the_engine() {
    use crate::durable::{RequestKind, encode_operations, encode_outcomes, replay};
    let engine = EngineConfig::CompactBfs;
    let mut graph = ServiceGraph::empty(engine, GraphLimits::default(), true, false);
    let mut sync = GraphSync::new(4);
    let record = |outcomes: &[Outcome]| knotrel_storage::wal::LogRecord {
        before: CommitPosition::ZERO,
        after: CommitPosition::new(1),
        operations: encode_operations(RequestKind::Operation, &[link(1, 2)]),
        idempotency: None,
        outcomes: encode_outcomes(outcomes),
        epoch: 0,
    };
    let error = replay(&mut graph, &mut sync, CommitPosition::ZERO, &record(&[])).unwrap_err();
    assert!(error.contains("outcomes"), "{error}");
    let error = replay(
        &mut graph,
        &mut sync,
        CommitPosition::ZERO,
        &record(&[Outcome::Changed { changed: false }]),
    )
    .unwrap_err();
    assert!(error.contains("operation 0"), "{error}");
}

/// Installs a test subscriber at every level, so that the fields of log
/// events are evaluated (and covered) like in production.
fn logs() {
    let _ = tracing_subscriber::fmt()
        .with_test_writer()
        .with_max_level(tracing::Level::TRACE)
        .try_init();
}

#[tokio::test]
async fn failed_automatic_checkpoints_are_logged_and_the_graph_serves() {
    logs();
    let dir = GraphDir::new("auto-fails");
    let service = open(&dir, EngineConfig::CompactBfs, 64);
    std::fs::remove_dir_all(dir.snapshots()).unwrap();
    for node in 0..8u64 {
        service
            .execute_operation(&Target::Default, link(node, node + 1))
            .await
            .unwrap();
    }
    // Let the background checkpoints fail.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(is_connected(&service, 0, 8).await);
    close(service).await;
}

#[tokio::test]
async fn metrics_count_durable_writes_and_named_graphs_keep_their_id() {
    let dir = GraphDir::new("metrics");
    let engine = EngineConfig::CompactBfs;
    let opened = open_dirs(
        DEFAULT_GRAPH_ID,
        &dir.wal(),
        &dir.snapshots(),
        settings(engine),
        options(0),
        16,
    )
    .unwrap();
    let state = GraphState::durable(opened, DEFAULT_GRAPH_ID);
    let config = config(engine).with_metrics_enabled(true);
    let service = Service::with_default_state(state, 64, Lifecycle::ready(), &config);
    assert!(service.telemetry().is_some());
    service
        .execute(&Target::Default, vec![link(1, 2), connected(1, 2)])
        .await
        .unwrap();
    close(service).await;

    let named = GraphDir::new("named");
    let opened = open_dirs(
        DEFAULT_GRAPH_ID,
        &named.wal(),
        &named.snapshots(),
        settings(engine),
        options(0),
        16,
    )
    .unwrap();
    let state = GraphState::durable(opened, "g-named");
    assert!(state.is_durable());
}

#[tokio::test]
async fn opening_refuses_locked_logs_and_unusable_directories() {
    let dir = GraphDir::new("locked");
    let service = open(&dir, EngineConfig::CompactBfs, 0);
    let error = open_dirs(
        DEFAULT_GRAPH_ID,
        &dir.wal(),
        &dir.snapshots(),
        settings(EngineConfig::CompactBfs),
        options(0),
        16,
    )
    .err()
    .unwrap();
    assert!(error.contains("cannot open the log"), "{error}");
    close(service).await;
    // The checkpoint directory cannot be created under a file.
    let blocker = dir.0.join("blocker");
    std::fs::write(&blocker, b"x").unwrap();
    let error = prepare_dirs("g", &dir.0.join("wal2"), &blocker.join("snapshots")).unwrap_err();
    assert!(error.contains("cannot open"), "{error}");
}

#[tokio::test]
async fn a_checkpoint_of_another_authority_is_skipped() {
    let dir = GraphDir::new("authority");
    let engine = EngineConfig::CompactBfs;
    let opened = open_dirs(
        DEFAULT_GRAPH_ID,
        &dir.wal(),
        &dir.snapshots(),
        settings(engine),
        options(0),
        16,
    )
    .unwrap();
    let image = knotrel_storage::LogicalImage::new(
        knotrel_storage::GraphIdentity {
            graph_id: DEFAULT_GRAPH_ID.into(),
            store_key: DEFAULT_GRAPH_ID.as_bytes().to_vec(),
            ..knotrel_storage::GraphIdentity::default()
        },
        knotrel_storage::GraphConfig {
            engine: "compact-bfs".into(),
            authority: "external".into(),
            persistence: "snapshot".into(),
            ..knotrel_storage::GraphConfig::default()
        },
        knotrel_storage::SourceProgress::default(),
        [],
        [],
    )
    .unwrap();
    opened
        .log
        .begin_checkpoint()
        .unwrap()
        .publish(&image)
        .unwrap();
    drop(opened);
    let reopened = open_dirs(
        DEFAULT_GRAPH_ID,
        &dir.wal(),
        &dir.snapshots(),
        settings(engine),
        options(0),
        16,
    )
    .unwrap();
    let reason = &reopened.report.skipped_checkpoints[0].1;
    assert!(reason.contains("authority"), "{reason}");
}

#[test]
fn the_catalog_hooks_create_and_open_durable_graphs_only() {
    use knotrel_runtime::{
        Authority, CataloguedGraph, DataLayout, GraphId, GraphKind, GraphRecord, Persistence,
        Residency, TenantId,
    };
    let root = GraphDir::new("hooks");
    let graph = |authority, persistence| {
        CataloguedGraph::new(
            &DataLayout::new(root.0.join("data")),
            GraphId::parse("g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90").unwrap(),
            TenantId::local_default(),
            GraphKind::new(authority, persistence).unwrap(),
            Residency::Resident,
            GraphRecord::new(0).with_engine("compact-bfs").unwrap(),
        )
        .unwrap()
    };
    let config = crate::ServerConfig::default();
    let durable = graph(Authority::Knotrel, Persistence::Wal);
    let settings = crate::persistence::settings(&config, &durable).unwrap();
    // No log yet: opening refuses.
    assert!(crate::durable::open(&durable, &settings, &config).is_err());
    crate::durable::prepare(&durable, &settings).unwrap();
    let state = crate::durable::open(&durable, &settings, &config).unwrap();
    assert!(state.is_durable());
    drop(state);
    // A second creation finds the log and refuses.
    assert!(crate::durable::prepare(&durable, &settings).is_err());
    let snapshot = graph(Authority::External, Persistence::Snapshot);
    assert_eq!(crate::durable::prepare(&snapshot, &settings), Ok(()));
}

#[cfg(unix)]
#[tokio::test]
async fn a_failed_segment_removal_keeps_the_checkpoint_and_the_segments() {
    use std::os::unix::fs::PermissionsExt;
    let dir = GraphDir::new("retention-fails");
    let small = LocalLogOptions {
        segment_bytes: 512,
        ..LocalLogOptions::default()
    };
    let (log, _) = LocalLogStore::open(dir.wal(), DEFAULT_GRAPH_ID, small).unwrap();
    let engine = EngineConfig::CompactBfs;
    let opened = open_stores(
        DurableStores {
            graph_id: DEFAULT_GRAPH_ID.into(),
            log: Arc::new(log),
            checkpoints: Arc::new(crate::durable::checkpoint_store(&dir.snapshots()).unwrap()),
            options: options(0),
        },
        settings(engine),
        16,
    )
    .unwrap();
    let service = service_of(opened, engine);
    logs();
    // Two checkpoints with many segments between them, so the third has
    // segments to remove.
    let mut next = 0u64;
    for _ in 0..2 {
        for _ in 0..40 {
            service
                .execute_operation(&Target::Default, link(next, next + 1))
                .await
                .unwrap();
            next += 1;
        }
        service.checkpoint(&Target::Default).await.unwrap().unwrap();
    }
    let segments = |path: &Path| std::fs::read_dir(path).unwrap().count();
    let before = segments(&dir.wal());
    std::fs::set_permissions(dir.wal(), std::fs::Permissions::from_mode(0o555)).unwrap();
    let taken = service.checkpoint(&Target::Default).await.unwrap();
    std::fs::set_permissions(dir.wal(), std::fs::Permissions::from_mode(0o755)).unwrap();
    // The checkpoint is published; the segments stay until the next one.
    assert_eq!(taken.unwrap().state_version, "80");
    assert_eq!(segments(&dir.wal()), before);
    close(service).await;
}

/// A5 of the v1.4.0 qualification (#188): a durable write refused at
/// admission (`503 busy`, the shared lane full) has no effect at all: no
/// log record, no change, no idempotency entry. A retry of the same request
/// with the same `Idempotency-Key` is then applied once, and a further
/// retry answers the stored outcome without applying it again.
#[tokio::test]
async fn a_durable_write_refused_at_admission_has_no_effect_and_its_retry_applies_once() {
    let dir = GraphDir::new("busy");
    let (service, log) = memory_service(&dir);
    service
        .execute(&Target::Default, vec![link(1, 2)])
        .await
        .unwrap();
    let (appended, durable) = (log.appended_position(), log.durable_position());
    let version_before = version(&service).await;

    // Every shared permit is held: admission refuses before any job runs.
    let held = service
        .permits()
        .clone()
        .acquire_many_owned(64)
        .await
        .unwrap();
    let batch = || vec![link(2, 3), connected(1, 3)];
    let refused = service
        .execute_keyed(&Target::Default, batch(), Some("busy-1".into()))
        .await;
    assert_eq!(refused.unwrap_err(), ServiceError::Busy);
    drop(held);
    assert_eq!(log.appended_position(), appended, "nothing was logged");
    assert_eq!(log.durable_position(), durable);
    assert_eq!(version(&service).await, version_before, "nothing changed");
    assert!(!is_connected(&service, 2, 3).await);

    // The retry is a new request for the key: applied once.
    let retried = service
        .execute_keyed(&Target::Default, batch(), Some("busy-1".into()))
        .await
        .unwrap();
    assert!(matches!(
        retried.outcomes[..],
        [
            Outcome::Changed { changed: true },
            Outcome::Connected { connected: true }
        ]
    ));
    let after_retry = version(&service).await;
    assert_ne!(after_retry, version_before);
    assert_eq!(
        log.appended_position(),
        CommitPosition::new(appended.get() + 1)
    );
    // Retried again (its response lost): the stored outcome, applied once.
    let replayed = service
        .execute_keyed(&Target::Default, batch(), Some("busy-1".into()))
        .await
        .unwrap();
    assert_eq!(json(&replayed.outcomes), json(&retried.outcomes));
    assert_eq!(version(&service).await, after_retry);
    assert_eq!(
        log.appended_position(),
        CommitPosition::new(appended.get() + 1)
    );
    close(service).await;
}

#[test]
fn log_segments_are_a_quarter_of_the_checkpoint_interval() {
    use crate::durable::{MIN_SEGMENT_BYTES, log_options};
    use knotrel_storage::wal::DEFAULT_SEGMENT_BYTES;
    let segment = |bytes| log_options(options(bytes)).segment_bytes;
    assert_eq!(
        segment(0),
        DEFAULT_SEGMENT_BYTES,
        "automatic checkpoints off"
    );
    assert_eq!(
        segment(crate::ServerConfig::MIN_WAL_CHECKPOINT_BYTES),
        MIN_SEGMENT_BYTES
    );
    assert_eq!(segment(8 * 1024 * 1024), 2 * 1024 * 1024);
    assert_eq!(
        segment(crate::ServerConfig::DEFAULT_WAL_CHECKPOINT_BYTES),
        16 * 1024 * 1024
    );
    assert_eq!(
        segment(crate::ServerConfig::MAX_WAL_CHECKPOINT_BYTES),
        DEFAULT_SEGMENT_BYTES
    );
    assert_eq!(
        log_options(options(1)).max_record_bytes,
        LocalLogOptions::default().max_record_bytes
    );
}

/// The segment files of a log directory and their total size.
fn wal_files(dir: &Path) -> (Vec<PathBuf>, u64) {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "knrw"))
        .collect();
    files.sort();
    let bytes = files
        .iter()
        .map(|path| std::fs::metadata(path).unwrap().len())
        .sum();
    (files, bytes)
}

/// A manual checkpoint, once no automatic one is in progress.
async fn checkpoint_when_idle(service: &Service) -> crate::snapshot::SnapshotCreated {
    loop {
        match service.checkpoint(&Target::Default).await.unwrap() {
            Err(crate::snapshot::SnapshotRefusal::InProgress) => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            other => break other.unwrap(),
        }
    }
}

/// #297: through the server's own log options (`open_dirs`), with the
/// smallest checkpoint interval, checkpoints remove the covered segments as
/// the log grows: the log stays a few segments long instead of growing until
/// a 64 MiB segment fills. Recovery works after the removals.
#[tokio::test]
async fn checkpoints_reclaim_segments_with_the_server_log_options() {
    let dir = GraphDir::new("reclaim");
    let engine = EngineConfig::CompactBfs;
    let threshold = crate::ServerConfig::MIN_WAL_CHECKPOINT_BYTES;
    let service = open(&dir, engine, threshold);
    let batch =
        |start: u64| -> Vec<Operation> { (start..start + 1024).map(|n| link(n, n + 1)).collect() };
    // Rounds of a few batches, a checkpoint after each, until about four
    // checkpoint intervals were written (the first round measures one).
    let mut next = 0u64;
    let mut round = async || {
        for _ in 0..24 {
            service
                .execute(&Target::Default, batch(next))
                .await
                .unwrap();
            next += 1024;
        }
        checkpoint_when_idle(&service).await;
    };
    round().await;
    let per_round = wal_files(&dir.wal()).1;
    for _ in 0..(4 * threshold).div_ceil(per_round) {
        round().await;
    }
    checkpoint_when_idle(&service).await;
    let (files, bytes) = wal_files(&dir.wal());
    assert_ne!(
        files[0].file_name().unwrap(),
        "segment-00000000000000000000.knrw",
        "the oldest segment was removed"
    );
    assert!(
        bytes < 3 * threshold + crate::durable::MIN_SEGMENT_BYTES * 2,
        "the log keeps about two intervals: {bytes} bytes in {} files",
        files.len()
    );
    close(service).await;
    let service = open(&dir, engine, threshold);
    assert_eq!(version(&service).await, next.to_string());
    assert!(is_connected(&service, 0, next).await);
    close(service).await;
}

/// Opens the durable default graph in `dir` with 512-byte segments and
/// manual checkpoints only.
fn open_small(dir: &GraphDir, engine: EngineConfig) -> OpenedGraph {
    let small = LocalLogOptions {
        segment_bytes: 512,
        ..LocalLogOptions::default()
    };
    let (log, _) = LocalLogStore::open(dir.wal(), DEFAULT_GRAPH_ID, small).unwrap();
    open_stores(
        DurableStores {
            graph_id: DEFAULT_GRAPH_ID.into(),
            log: Arc::new(log),
            checkpoints: Arc::new(crate::durable::checkpoint_store(&dir.snapshots()).unwrap()),
            options: options(0),
        },
        settings(engine),
        16,
    )
    .unwrap()
}

/// #297: a truncation hold keeps every segment after its position through
/// checkpoints; holds end with the process, and the segments they kept are
/// removed when the graph is recovered, without waiting for a checkpoint.
#[tokio::test]
async fn a_hold_keeps_segments_and_recovery_removes_them_after_a_restart() {
    let dir = GraphDir::new("hold-restart");
    let engine = EngineConfig::CompactBfs;
    let opened = open_small(&dir, engine);
    let log = Arc::clone(opened.log.log());
    // Never released: the process "ends" with the hold placed.
    let _hold = log.place_hold(CommitPosition::ZERO).unwrap();
    let service = service_of(opened, engine);
    let mut next = 0u64;
    for _ in 0..3 {
        for _ in 0..40 {
            service
                .execute_operation(&Target::Default, link(next, next + 1))
                .await
                .unwrap();
            next += 1;
        }
        service.checkpoint(&Target::Default).await.unwrap().unwrap();
    }
    assert_eq!(
        log.first_position(),
        CommitPosition::ZERO,
        "the hold keeps all"
    );
    assert_eq!(log.holds(), vec![CommitPosition::ZERO]);
    drop(log);
    close(service).await;
    let (before, _) = wal_files(&dir.wal());

    let opened = open_small(&dir, engine);
    let first = opened.log.log().first_position();
    // The retained floor is the older of the two newest checkpoints, 80.
    assert!(
        first > CommitPosition::ZERO && first <= CommitPosition::new(80),
        "removed up to the retained floor: {first}"
    );
    assert!(wal_files(&dir.wal()).0.len() < before.len());
    let service = service_of(opened, engine);
    assert_eq!(version(&service).await, "120");
    assert!(is_connected(&service, 0, 120).await);
    close(service).await;
}

/// Recovery reclamation removes up to the older of the retained floor and the
/// restored checkpoint, and keeps every segment when the checkpoints cannot
/// be listed or the log fails.
#[test]
fn recovery_reclamation_is_bounded_and_keeps_segments_on_errors() {
    use crate::durable::reclaim_after_recovery;
    use knotrel_storage::StoreError;
    use knotrel_storage::wal::{LogRecord, MemoryLogStore};
    let p = CommitPosition::new;
    let log = MemoryLogStore::new("g", CommitPosition::ZERO, 1);
    for n in 0..4 {
        log.append(&LogRecord {
            before: p(n),
            after: p(n + 1),
            operations: vec![1],
            idempotency: None,
            outcomes: vec![],
            epoch: 0,
        })
        .unwrap();
    }
    log.sync().unwrap();
    // Segments (0,1] (1,2] (2,3] (3,4], the last one active.
    assert_eq!(
        reclaim_after_recovery(&log, Err(StoreError::Cancelled), Some(p(3))),
        0
    );
    assert_eq!(reclaim_after_recovery(&log, Ok(None), Some(p(3))), 0);
    assert_eq!(reclaim_after_recovery(&log, Ok(Some(p(3))), None), 0);
    assert_eq!(log.first_position(), CommitPosition::ZERO);
    assert_eq!(reclaim_after_recovery(&log, Ok(Some(p(3))), Some(p(1))), 1);
    assert_eq!(
        log.first_position(),
        p(1),
        "never past the restored checkpoint"
    );
    log.fail_next_sync(std::io::ErrorKind::StorageFull);
    assert!(log.sync().is_err());
    assert_eq!(reclaim_after_recovery(&log, Ok(Some(p(3))), Some(p(3))), 0);
    assert_eq!(log.first_position(), p(1));
}

// --- The version a replayed request answers ------------------------------------

/// The effective changes in `outcomes`: how far the batch moved the state
/// version.
fn changes(outcomes: &[Outcome]) -> u64 {
    outcomes
        .iter()
        .filter(|outcome| matches!(outcome, Outcome::Changed { changed: true }))
        .count() as u64
}

/// The answer's state version as a number.
fn answered(result: &ExecutionResult) -> u64 {
    result.metadata.state_version.parse().unwrap()
}

/// A replayed answer equals the original one: the same outcomes, the
/// same state version and ETag, so the same start (version minus changes).
fn assert_replays(replayed: &ExecutionResult, original: &ExecutionResult, what: &str) {
    assert_eq!(json(&replayed.outcomes), json(&original.outcomes), "{what}");
    assert_eq!(
        replayed.metadata.state_version, original.metadata.state_version,
        "{what}: the version the batch committed at"
    );
    assert_eq!(replayed.metadata.etag(), original.metadata.etag(), "{what}");
    assert_eq!(
        answered(replayed) - changes(&replayed.outcomes),
        answered(original) - changes(&original.outcomes),
        "{what}: start = version - changes"
    );
}

fn three_links(from: u64) -> Vec<Operation> {
    vec![
        link(from, from + 1),
        link(from + 1, from + 2),
        link(from + 2, from + 3),
    ]
}

#[tokio::test]
async fn a_replay_answers_the_version_its_batch_committed_at() {
    let dir = GraphDir::new("replay-version");
    let service = open(&dir, EngineConfig::CompactBfs, 0);
    let first = service
        .execute_keyed(&Target::Default, three_links(1), Some("k1".into()))
        .await
        .unwrap();
    assert_eq!(answered(&first), 3);
    service
        .execute_keyed(&Target::Default, three_links(10), Some("k2".into()))
        .await
        .unwrap();
    assert_eq!(version(&service).await, "6");
    // After another batch, and a second time: the original answer.
    for attempt in ["first resend", "second resend"] {
        let replayed = service
            .execute_keyed(&Target::Default, three_links(1), Some("k1".into()))
            .await
            .unwrap();
        assert_replays(&replayed, &first, attempt);
    }
    // The same through the single-operation route.
    let single = service
        .execute_operation_keyed(&Target::Default, link(30, 31), Some("k3".into()))
        .await
        .unwrap();
    service
        .execute_operation(&Target::Default, link(40, 41))
        .await
        .unwrap();
    let replayed = service
        .execute_operation_keyed(&Target::Default, link(30, 31), Some("k3".into()))
        .await
        .unwrap();
    assert_replays(&replayed, &single, "single operation");
    assert_eq!(version(&service).await, "8", "a replay applies nothing");
    close(service).await;
}

#[tokio::test]
async fn a_replay_after_a_restart_answers_the_version_its_batch_committed_at() {
    for engine in ENGINES {
        let dir = GraphDir::new("replay-restart");
        let service = open(&dir, engine, 0);
        // The answer is lost with the process; the batch is synced.
        let original = service
            .execute_keyed(&Target::Default, three_links(1), Some("lost".into()))
            .await
            .unwrap();
        close(service).await;
        let service = open(&dir, engine, 0);
        service
            .execute_keyed(&Target::Default, three_links(10), None)
            .await
            .unwrap();
        let replayed = service
            .execute_keyed(&Target::Default, three_links(1), Some("lost".into()))
            .await
            .unwrap();
        assert_replays(&replayed, &original, &format!("{engine:?}"));
        close(service).await;
    }
}

#[tokio::test]
async fn a_replay_from_a_checkpoints_window_answers_the_version_its_batch_committed_at() {
    let dir = GraphDir::new("replay-checkpoint");
    let service = open(&dir, EngineConfig::CompactBfs, 0);
    service
        .execute_keyed(&Target::Default, three_links(100), None)
        .await
        .unwrap();
    let original = service
        .execute_keyed(&Target::Default, three_links(1), Some("kept".into()))
        .await
        .unwrap();
    service.checkpoint(&Target::Default).await.unwrap().unwrap();
    service
        .execute_keyed(&Target::Default, three_links(10), None)
        .await
        .unwrap();
    close(service).await;
    // Recovery starts from the checkpoint: the key comes from its window.
    let service = open(&dir, EngineConfig::CompactBfs, 0);
    let replayed = service
        .execute_keyed(&Target::Default, three_links(1), Some("kept".into()))
        .await
        .unwrap();
    assert_replays(&replayed, &original, "window read from a checkpoint");
    assert_eq!(version(&service).await, "9");
    close(service).await;
}

#[tokio::test]
async fn a_replay_racing_other_batches_answers_the_version_its_batch_committed_at() {
    let dir = GraphDir::new("replay-race");
    let service = open(&dir, EngineConfig::CompactBfs, 0);
    let original = service
        .execute_keyed(&Target::Default, three_links(1), Some("raced".into()))
        .await
        .unwrap();
    // Resends and new batches in one burst, so that they share commit
    // groups in any order.
    let mut tasks = Vec::new();
    for i in 0..16u64 {
        let service = service.clone();
        tasks.push(tokio::spawn(async move {
            if i % 2 == 0 {
                let replayed = service
                    .execute_keyed(&Target::Default, three_links(1), Some("raced".into()))
                    .await
                    .unwrap();
                Some(replayed)
            } else {
                service
                    .execute_keyed(&Target::Default, three_links(1000 + 10 * i), None)
                    .await
                    .unwrap();
                None
            }
        }));
    }
    for task in tasks {
        if let Some(replayed) = task.await.unwrap() {
            assert_replays(&replayed, &original, "a resend racing new batches");
        }
    }
    assert_eq!(version(&service).await, "27", "8 new batches of 3 changes");
    close(service).await;
}
