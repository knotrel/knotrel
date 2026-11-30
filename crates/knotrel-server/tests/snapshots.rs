//! `KNOTREL_SNAPSHOT_DIR` and `POST /v1/snapshots` over HTTP (ADR 0016, #157).

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use knotrel_core::EngineConfig;
use knotrel_server::{Lifecycle, ServerConfig, ServerMode, router_with_lifecycle};
use knotrel_storage::{ImageCollector, LocalStore, LocalStoreOptions, SnapshotStore};
use serde_json::{Value, json};
use std::path::PathBuf;
use tower::ServiceExt;

/// A fresh, absent directory under the system temporary directory.
fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("knotrel-snapshots-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn config(engine: EngineConfig) -> ServerConfig {
    ServerConfig::new("127.0.0.1:0".parse().unwrap(), engine, 8)
        .unwrap()
        .with_mode(ServerMode::SourceManaged)
}

/// Logs to the test output, so the snapshot log events and their fields are
/// evaluated (they are part of the observable behavior).
fn logs() {
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
}

fn app(config: ServerConfig) -> Router {
    logs();
    let lifecycle = Lifecycle::new();
    lifecycle.mark_ready();
    router_with_lifecycle(config, lifecycle)
}

async fn send(app: &Router, request: Request<Body>) -> (StatusCode, Value) {
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn get(app: &Router, path: &str) -> Value {
    let (status, body) = send(app, Request::get(path).body(Body::empty()).unwrap()).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

async fn snapshot(app: &Router) -> (StatusCode, Value) {
    send(
        app,
        Request::post("/v1/snapshots").body(Body::empty()).unwrap(),
    )
    .await
}

async fn feeder(app: &Router, instance: &str, path: &str, body: Value) -> (StatusCode, Value) {
    send(
        app,
        Request::post(path)
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-knotrel-instance-id", instance)
            .body(Body::from(body.to_string()))
            .unwrap(),
    )
    .await
}

/// Registers a session and imports a small graph at position `pos-0`;
/// returns the instance ID.
/// Waits until the startup restore has ended: with a snapshot directory the
/// graph reads `loading` while the restore holds the import permit, and a
/// feeder waits (or retries `import_in_progress`) before it imports.
async fn wait_for_restore(app: &Router) {
    for _ in 0..500 {
        if get(app, "/v1/stats").await["sync_status"] != "loading" {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("the startup restore did not end");
}

async fn bootstrap(app: &Router) -> String {
    wait_for_restore(app).await;
    let instance = get(app, "/v1/info").await["instance_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let (status, body) = feeder(
        app,
        &instance,
        "/v1/feeder/session",
        json!({
            "instance_id": instance,
            "feeder_session_id": "s",
            "feeder_epoch": 1,
            "lease_duration_ms": 60_000,
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = feeder(
        app,
        &instance,
        "/v1/feeder/import",
        json!({
            "mode": "create_only",
            "instance_id": instance,
            "graph_id": "default",
            "feeder_session_id": "s",
            "feeder_epoch": 1,
            "source_id": "pg-1",
            "source_epoch": "ep-1",
            "source_position": "pos-0",
            "nodes": ["7"],
            "edges": [{"source": "1", "target": "2"}, {"source": "2", "target": "3"}],
        }),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    instance
}

/// Applies one `link` event as delivery sequence 1 at `pos-1`.
async fn link_event(app: &Router, instance: &str, source_epoch: &str) -> (StatusCode, Value) {
    feeder(
        app,
        instance,
        "/v1/feeder/events",
        json!({
            "instance_id": instance,
            "graph_id": "default",
            "generation": 1,
            "feeder_session_id": "s",
            "feeder_epoch": 1,
            "source_id": "pg-1",
            "source_epoch": source_epoch,
            "events": [{
                "event_id": "e-1",
                "delivery_sequence": 1,
                "prev_delivery_sequence": 0,
                "source_position": "pos-1",
                "prev_source_position": "pos-0",
                "op": "link",
                "source": "3",
                "target": "4",
            }],
        }),
    )
    .await
}

#[test]
fn a_snapshot_directory_requires_source_managed_mode_and_one_owner() {
    let dir = temp_dir("config");
    let standalone = ServerConfig::new("127.0.0.1:0".parse().unwrap(), EngineConfig::CompactBfs, 8)
        .unwrap()
        .with_snapshot_dir(&dir)
        .unwrap_err()
        .to_string();
    assert!(standalone.contains("KNOTREL_SNAPSHOT_DIR"), "{standalone}");
    assert!(standalone.contains("source_managed"), "{standalone}");
    assert!(!dir.exists(), "a refused setting creates nothing");

    let owner = config(EngineConfig::CompactBfs)
        .with_snapshot_dir(&dir)
        .unwrap();
    assert_eq!(owner.snapshot_dir(), Some(dir.as_path()));
    let second = config(EngineConfig::CompactBfs)
        .with_snapshot_dir(&dir)
        .unwrap_err()
        .to_string();
    assert!(second.contains("KNOTREL_SNAPSHOT_DIR"), "{second}");
    assert!(second.contains("locked"), "{second}");
    // A clone shares the open directory; the lock is released with the last one.
    let clone = owner.clone();
    drop(owner);
    assert!(
        config(EngineConfig::CompactBfs)
            .with_snapshot_dir(&dir)
            .is_err()
    );
    drop(clone);
    assert!(
        config(EngineConfig::CompactBfs)
            .with_snapshot_dir(&dir)
            .is_ok()
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn without_a_directory_snapshots_are_disabled() {
    let source_managed = app(config(EngineConfig::CompactBfs));
    assert_eq!(
        get(&source_managed, "/v1/info").await["persistence"],
        "none"
    );
    let (status, body) = snapshot(&source_managed).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "snapshots_disabled");

    let standalone = app(ServerConfig::default());
    assert!(
        get(&standalone, "/v1/info")
            .await
            .get("persistence")
            .is_none()
    );
    let (status, body) = snapshot(&standalone).await;
    assert_eq!(
        (status, body["code"].as_str()),
        (StatusCode::CONFLICT, Some("snapshots_disabled"))
    );
}

#[tokio::test]
async fn snapshots_capture_the_graph_at_its_applied_position() {
    let dir = temp_dir("capture");
    let config = config(EngineConfig::Hdt)
        .with_metrics_enabled(true)
        .with_snapshot_dir(&dir)
        .unwrap();
    let app = app(config);
    assert_eq!(get(&app, "/v1/info").await["persistence"], "snapshot");
    let info = get(&app, "/v1/info").await.to_string();
    assert!(
        !info.contains(dir.to_str().unwrap()),
        "the path is never exposed"
    );

    let (status, body) = snapshot(&app).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "graph_uninitialized");

    let instance = bootstrap(&app).await;
    let stats = get(&app, "/v1/stats").await;
    assert_eq!(stats["source_id"], "pg-1");
    assert_eq!(stats["source_epoch"], "ep-1");
    assert_eq!(stats["applied_delivery_sequence"], 0);
    let (status, body) = link_event(&app, &instance, "ep-1").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(get(&app, "/v1/stats").await["applied_delivery_sequence"], 1);

    // Taken in catching_up: the graph is exactly the graph at pos-1.
    let (status, first) = snapshot(&app).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["snapshot_id"], "1");
    assert_eq!(first["generation"], 1);
    assert_eq!(first["state_version"], "1");
    assert_eq!(first["source_position"], "pos-1");
    assert_eq!(first["delivery_sequence"], 1);
    assert_eq!(
        (first["node_count"].as_u64(), first["edge_count"].as_u64()),
        (Some(5), Some(3))
    );
    assert_eq!(first["pruned"], 0);
    assert!(first["size_bytes"].as_u64().unwrap() > 0);

    let (_, second) = snapshot(&app).await;
    assert_eq!(
        (second["snapshot_id"].as_str(), second["pruned"].as_u64()),
        (Some("2"), Some(0))
    );
    let (_, third) = snapshot(&app).await;
    assert_eq!(third["snapshot_id"], "3");
    assert_eq!(third["pruned"], 1, "the default retention keeps two");

    let response = app
        .clone()
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let text = String::from_utf8(
        to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(
        text.contains(
            r#"knotrel_snapshot_operations_total{operation="create",outcome="success"} 3"#
        ),
        "{text}"
    );
    assert!(
        text.contains(
            r#"knotrel_snapshot_operations_total{operation="create",outcome="failure"} 0"#
        )
    );
    assert!(text.contains(&format!(
        "knotrel_snapshot_bytes {}",
        third["size_bytes"].as_u64().unwrap()
    )));
    assert!(!text.contains("knotrel_snapshot_last_success_timestamp_seconds 0\n"));
    // Four jobs: the refused attempt before the import also copied nothing under the lock.
    assert!(text.contains(r#"knotrel_graph_job_queue_seconds_count{kind="snapshot"} 4"#));

    // Releasing the router releases the directory; its newest snapshot
    // holds the graph at pos-1, engine-neutral and sorted.
    drop(app);
    let store = LocalStore::open(&dir, LocalStoreOptions::default()).unwrap();
    let latest = store.latest().unwrap().expect("a snapshot");
    assert_eq!(latest.id.get(), 3);
    let mut sink = ImageCollector::new();
    store.restore(latest.id, &mut sink).unwrap();
    let image = sink.into_image().unwrap();
    let header = image.header();
    assert_eq!(header.config.engine, "hdt");
    assert_eq!(
        (
            header.config.authority.as_str(),
            header.config.persistence.as_str()
        ),
        ("external", "snapshot")
    );
    assert_eq!(header.progress.source_position.as_deref(), Some("pos-1"));
    assert_eq!(header.progress.delivery_sequence, 1);
    let nodes: Vec<u64> = image.nodes().iter().map(|node| node.id).collect();
    assert_eq!(nodes, [1, 2, 3, 4, 7]);
    let edges: Vec<(u64, u64)> = image
        .edges()
        .iter()
        .map(|edge| (edge.low, edge.high))
        .collect();
    assert_eq!(edges, [(1, 2), (2, 3), (3, 4)]);
    drop(store);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_desynchronized_graph_is_not_snapshotted() {
    let dir = temp_dir("desync");
    let app = app(config(EngineConfig::CompactBfs)
        .with_snapshot_dir(&dir)
        .unwrap());
    let instance = bootstrap(&app).await;
    let (status, body) = link_event(&app, &instance, "ep-2").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "source_epoch_mismatch");
    let (status, body) = snapshot(&app).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "graph_desynchronized");
    drop(app);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A store failure answers 503 and keeps the graph and earlier snapshots.
#[cfg(unix)]
#[tokio::test]
async fn a_failed_snapshot_keeps_the_graph_and_earlier_snapshots() {
    use std::os::unix::fs::PermissionsExt;
    let dir = temp_dir("failure");
    let app = app(config(EngineConfig::CompactBfs)
        .with_metrics_enabled(true)
        .with_snapshot_dir(&dir)
        .unwrap());
    bootstrap(&app).await;
    let (status, first) = snapshot(&app).await;
    assert_eq!(status, StatusCode::OK, "{first}");
    let before = get(&app, "/v1/stats").await;

    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o500)).unwrap();
    let (status, body) = snapshot(&app).await;
    std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o700)).unwrap();
    if status == StatusCode::OK {
        // Running as a user that ignores permissions (root): nothing to check.
        return;
    }
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "snapshot_failed");
    assert_eq!(
        get(&app, "/v1/stats").await,
        before,
        "the graph is unchanged"
    );
    let response = app
        .clone()
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let text = String::from_utf8(
        to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(
        text.contains(
            r#"knotrel_snapshot_operations_total{operation="create",outcome="failure"} 1"#
        )
    );

    // The next snapshot succeeds; the failed one left nothing behind.
    let (status, next) = snapshot(&app).await;
    assert_eq!(status, StatusCode::OK, "{next}");
    assert_eq!(next["pruned"], 0, "only the first snapshot existed");
    drop(app);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A retention failure after a durable publication still answers 200: the
/// new snapshot is safe, and the leftover is removed by a later prune.
#[tokio::test]
async fn a_retention_failure_keeps_the_published_snapshot() {
    let dir = temp_dir("retention");
    // An entry named like the oldest snapshot that cannot be removed as a file.
    std::fs::create_dir_all(dir.join(format!("snapshot-{:020}.knrs", 1))).unwrap();
    let app = app(config(EngineConfig::CompactBfs)
        .with_metrics_enabled(true)
        .with_snapshot_dir(&dir)
        .unwrap());
    bootstrap(&app).await;
    for _ in 0..2 {
        let (status, body) = snapshot(&app).await;
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    let response = app
        .clone()
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    let text = String::from_utf8(
        to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    assert!(
        text.contains(
            r#"knotrel_snapshot_operations_total{operation="create",outcome="success"} 2"#
        ),
        "{text}"
    );
    drop(app);
    std::fs::remove_dir_all(&dir).unwrap();
}
