//! Restore at startup from `KNOTREL_SNAPSHOT_DIR` (ADR 0016, #157): the
//! restored graph starts a new generation in `catching_up` and is never ready
//! until the feeder's barrier; an unusable snapshot falls back to a rebuild.

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use knotrel_core::{EngineConfig, GraphLimits};
use knotrel_server::{Lifecycle, ServerConfig, ServerMode, router_with_lifecycle};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tower::ServiceExt;

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("knotrel-restore-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

fn config(engine: EngineConfig, lifecycle: bool, dir: &Path) -> ServerConfig {
    let base = ServerConfig::new("127.0.0.1:0".parse().unwrap(), engine, 8)
        .unwrap()
        .with_mode(ServerMode::SourceManaged)
        .with_metrics_enabled(true)
        .with_topology_lifecycle(lifecycle)
        .unwrap();
    open(base, dir)
}

/// Opens `dir`, waiting briefly for the previous server's restore thread,
/// which holds the directory until it exits, to let go of it.
fn open(base: ServerConfig, dir: &Path) -> ServerConfig {
    for _ in 0..200 {
        match base.clone().with_snapshot_dir(dir) {
            Ok(config) => return config,
            Err(error) if error.to_string().contains("locked") => {
                std::thread::sleep(Duration::from_millis(10));
            }
            Err(error) => panic!("{error}"),
        }
    }
    panic!("{} stayed locked", dir.display());
}

fn app(config: ServerConfig) -> Router {
    // Log to the test output, so the restore log events and their fields
    // are evaluated.
    let _ = tracing_subscriber::fmt().with_test_writer().try_init();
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

async fn get(app: &Router, path: &str) -> (StatusCode, Value) {
    send(app, Request::get(path).body(Body::empty()).unwrap()).await
}

async fn metrics(app: &Router) -> String {
    let response = app
        .clone()
        .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
        .await
        .unwrap();
    String::from_utf8(
        to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap()
}

/// Waits until the startup restore has ended (the graph is no longer
/// `loading`) and returns `/v1/stats`.
async fn settled_stats(app: &Router) -> Value {
    for _ in 0..500 {
        let (status, stats) = get(app, "/v1/stats").await;
        assert_eq!(status, StatusCode::OK, "{stats}");
        if stats["sync_status"] != "loading" {
            return stats;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("the restore did not end");
}

async fn instance(app: &Router) -> String {
    get(app, "/v1/info").await.1["instance_id"]
        .as_str()
        .unwrap()
        .to_owned()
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

async fn register(app: &Router, instance: &str) {
    let (status, body) = feeder(
        app,
        instance,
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
}

fn import_body(instance: &str, mode: &str, nodes: Value, edges: Value) -> Value {
    json!({
        "mode": mode,
        "instance_id": instance,
        "graph_id": "default",
        "feeder_session_id": "s",
        "feeder_epoch": 1,
        "source_id": "pg-1",
        "source_epoch": "ep-1",
        "source_position": "pos-0",
        "nodes": nodes,
        "edges": edges,
    })
}

fn link_event(instance: &str, sequence: u64, source: &str, target: &str) -> Value {
    json!({
        "instance_id": instance,
        "graph_id": "default",
        "generation": 1,
        "feeder_session_id": "s",
        "feeder_epoch": 1,
        "source_id": "pg-1",
        "source_epoch": "ep-1",
        "events": [{
            "event_id": format!("e-{sequence}"),
            "delivery_sequence": sequence,
            "prev_delivery_sequence": sequence - 1,
            "source_position": format!("pos-{sequence}"),
            "prev_source_position": format!("pos-{}", sequence - 1),
            "op": "link",
            "source": source,
            "target": target,
        }],
    })
}

fn barrier(instance: &str, sequence: u64, position: &str) -> Value {
    json!({
        "instance_id": instance,
        "graph_id": "default",
        "generation": 1,
        "feeder_session_id": "s",
        "feeder_epoch": 1,
        "barrier_delivery_sequence": sequence,
        "barrier_source_position": position,
    })
}

/// Runs a first server on `dir`: imports 1-2-3 plus isolated 7 at `pos-0`,
/// links 3-4 at `pos-1`, takes one snapshot, then shuts the server down.
async fn first_life(dir: &Path, engine: EngineConfig) {
    let app = app(config(engine, false, dir));
    assert_eq!(settled_stats(&app).await["sync_status"], "uninitialized");
    let instance = instance(&app).await;
    register(&app, &instance).await;
    let (status, body) = feeder(
        &app,
        &instance,
        "/v1/feeder/import",
        import_body(
            &instance,
            "create_only",
            json!(["7"]),
            json!([{"source": "1", "target": "2"}, {"source": "2", "target": "3"}]),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let (status, body) = feeder(
        &app,
        &instance,
        "/v1/feeder/events",
        link_event(&instance, 1, "3", "4"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = send(
        &app,
        Request::post("/v1/snapshots").body(Body::empty()).unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

async fn connected(app: &Router, source: &str, target: &str) -> bool {
    let (status, body) = send(
        app,
        Request::post("/v1/operations")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(
                json!({"op": "connected", "source": source, "target": target}).to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body["connected"].as_bool().unwrap()
}

#[tokio::test]
async fn a_restored_graph_catches_up_and_becomes_ready_only_at_the_barrier() {
    let dir = temp_dir("resume");
    first_life(&dir, EngineConfig::Hdt).await;

    // Restart on another engine: the image is engine-neutral.
    let app = app(config(EngineConfig::ClusterForest, false, &dir));
    let stats = settled_stats(&app).await;
    // Catching up, read as stale until a feeder session holds a lease.
    assert_eq!(stats["sync_status"], "stale", "{stats}");
    assert_eq!(stats["generation"], 1);
    assert_eq!(stats["state_version"], "0");
    assert_eq!(stats["source_id"], "pg-1");
    assert_eq!(stats["source_epoch"], "ep-1");
    assert_eq!(stats["source_position"], "pos-1");
    assert_eq!(stats["applied_delivery_sequence"], 0);
    assert_eq!(
        stats["restored_snapshot"],
        json!({"snapshot_id": "1", "generation": 1, "delivery_sequence": 1})
    );
    assert_eq!(
        (stats["node_count"].as_u64(), stats["edge_count"].as_u64()),
        (Some(5), Some(3))
    );
    let (status, ready) = get(&app, "/ready").await;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "never ready by itself: {ready}"
    );
    assert!(connected(&app, "1", "4").await);
    assert!(!connected(&app, "1", "7").await);
    let text = metrics(&app).await;
    assert!(
        text.contains(
            r#"knotrel_snapshot_operations_total{operation="restore",outcome="success"} 1"#
        ),
        "{text}"
    );
    assert!(text.contains("knotrel_graph_nodes 5"), "{text}");

    // The feeder resumes after pos-1 with delivery sequence 1.
    let instance = instance(&app).await;
    register(&app, &instance).await;
    // No lease covered the restored generation: it stays stale until the
    // barrier, like a generation whose lease expired.
    assert_eq!(settled_stats(&app).await["sync_status"], "stale");
    let (status, body) = feeder(
        &app,
        &instance,
        "/v1/feeder/import",
        import_body(&instance, "create_only", json!([]), json!([])),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "graph_already_initialized");
    let mut event = link_event(&instance, 1, "4", "7");
    event["events"][0]["source_position"] = json!("pos-2");
    event["events"][0]["prev_source_position"] = json!("pos-1");
    let (status, body) = feeder(&app, &instance, "/v1/feeder/events", event).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = feeder(
        &app,
        &instance,
        "/v1/feeder/barrier",
        barrier(&instance, 1, "pos-2"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "ready");
    assert_eq!(get(&app, "/ready").await.0, StatusCode::OK);
    assert!(connected(&app, "1", "7").await);
    drop(app);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_barrier_at_the_restored_position_makes_an_unchanged_graph_ready() {
    let dir = temp_dir("barrier");
    first_life(&dir, EngineConfig::CompactBfs).await;
    let app = app(config(EngineConfig::CompactBfs, false, &dir));
    settled_stats(&app).await;
    let instance = instance(&app).await;
    register(&app, &instance).await;
    let (status, body) = feeder(
        &app,
        &instance,
        "/v1/feeder/barrier",
        barrier(&instance, 0, "pos-1"),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["status"], "ready");
    drop(app);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_feeder_that_cannot_resume_replaces_the_restored_graph() {
    let dir = temp_dir("replace");
    first_life(&dir, EngineConfig::CompactBfs).await;
    let app = app(config(EngineConfig::CompactBfs, false, &dir));
    settled_stats(&app).await;
    let instance = instance(&app).await;
    register(&app, &instance).await;
    let request = Request::post("/v1/feeder/import")
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-knotrel-instance-id", &instance)
        .header(header::IF_MATCH, "\"1.0.pos-1\"")
        .body(Body::from(
            import_body(&instance, "replace", json!(["9"]), json!([])).to_string(),
        ))
        .unwrap();
    let (status, body) = send(&app, request).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let stats = settled_stats(&app).await;
    assert_eq!(stats["generation"], 2);
    assert_eq!(stats["node_count"], 1);
    assert_eq!(
        stats["restored_snapshot"],
        Value::Null,
        "an import ends the restored generation"
    );
    drop(app);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn an_empty_directory_starts_uninitialized() {
    let dir = temp_dir("empty");
    let app = app(config(EngineConfig::CompactBfs, false, &dir));
    let stats = settled_stats(&app).await;
    assert_eq!(stats["sync_status"], "uninitialized");
    let text = metrics(&app).await;
    assert!(
        text.contains(
            r#"knotrel_snapshot_operations_total{operation="restore",outcome="success"} 0"#
        )
    );
    assert!(text.contains(
        r#"knotrel_snapshot_operations_total{operation="restore",outcome="fallback"} 0"#
    ));
    assert!(!text.contains(r#"operation="create",outcome="fallback""#));
    drop(app);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Starts a server that must fall back, checks it, and returns its metrics.
async fn assert_fallback(config: ServerConfig) -> String {
    let app = app(config);
    let stats = settled_stats(&app).await;
    assert_eq!(stats["sync_status"], "uninitialized", "{stats}");
    assert_eq!(stats["node_count"], 0);
    // The feeder bootstraps as without snapshots.
    let instance = instance(&app).await;
    register(&app, &instance).await;
    let (status, body) = feeder(
        &app,
        &instance,
        "/v1/feeder/import",
        import_body(&instance, "create_only", json!(["1"]), json!([])),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    metrics(&app).await
}

#[tokio::test]
async fn an_incompatible_snapshot_falls_back_to_a_rebuild() {
    // Flags need lifecycle support.
    let dir = temp_dir("flags");
    {
        let app = app(config(EngineConfig::CompactBfs, true, &dir));
        settled_stats(&app).await;
        let instance = instance(&app).await;
        register(&app, &instance).await;
        let (status, body) = feeder(
            &app,
            &instance,
            "/v1/feeder/import",
            import_body(
                &instance,
                "create_only",
                json!([{"node": "1", "active": false}]),
                json!([]),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        let (status, _) = send(
            &app,
            Request::post("/v1/snapshots").body(Body::empty()).unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
    }
    let text = assert_fallback(config(EngineConfig::CompactBfs, false, &dir)).await;
    assert!(
        text.contains(
            r#"knotrel_snapshot_operations_total{operation="restore",outcome="fallback"} 1"#
        ),
        "{text}"
    );
    let snapshots = std::fs::read_dir(&dir)
        .unwrap()
        .filter(|entry| {
            entry
                .as_ref()
                .unwrap()
                .file_name()
                .to_string_lossy()
                .ends_with(".knrs")
        })
        .count();
    assert_eq!(snapshots, 1, "a failed restore deletes nothing");
    std::fs::remove_dir_all(&dir).unwrap();

    // The counts must fit the configured limits.
    let dir = temp_dir("limits");
    first_life(&dir, EngineConfig::CompactBfs).await;
    let small = open(
        ServerConfig::new("127.0.0.1:0".parse().unwrap(), EngineConfig::CompactBfs, 8)
            .unwrap()
            .with_mode(ServerMode::SourceManaged)
            .with_metrics_enabled(true)
            .with_graph_limits(GraphLimits {
                max_nodes: Some(3),
                max_edges: None,
            }),
        &dir,
    );
    let text = assert_fallback(small).await;
    assert!(
        text.contains(
            r#"knotrel_snapshot_operations_total{operation="restore",outcome="fallback"} 1"#
        ),
        "{text}"
    );
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn a_corrupt_snapshot_is_skipped_or_falls_back() {
    let dir = temp_dir("corrupt");
    first_life(&dir, EngineConfig::CompactBfs).await;
    let snapshot = std::fs::read_dir(&dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "knrs"))
        .unwrap();
    let mut bytes = std::fs::read(&snapshot).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0xff;
    std::fs::write(&snapshot, bytes).unwrap();
    // The only snapshot does not verify: nothing to restore.
    let app = app(config(EngineConfig::CompactBfs, false, &dir));
    assert_eq!(settled_stats(&app).await["sync_status"], "uninitialized");
    drop(app);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn a_restore_needs_no_async_runtime_to_start() {
    let dir = temp_dir("sync");
    // Built outside any runtime: the restore runs on its own thread.
    let router = app(config(EngineConfig::CompactBfs, false, &dir));
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .build()
        .unwrap();
    let stats = runtime.block_on(settled_stats(&router));
    assert_eq!(stats["sync_status"], "uninitialized");
    drop(router);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[tokio::test]
async fn flags_and_the_inspection_index_are_restored_with_lifecycle_support() {
    let dir = temp_dir("lifecycle");
    {
        let app = app(config(EngineConfig::ClusterForest, true, &dir));
        settled_stats(&app).await;
        let instance = instance(&app).await;
        register(&app, &instance).await;
        let (status, body) = feeder(
            &app,
            &instance,
            "/v1/feeder/import",
            import_body(
                &instance,
                "create_only",
                json!([{"node": "5", "active": false}]),
                json!([
                    {"source": "1", "target": "2", "enabled": false},
                    {"source": "2", "target": "3"},
                ]),
            ),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        let (status, _) = send(
            &app,
            Request::post("/v1/snapshots").body(Body::empty()).unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
    }
    let restarted = ServerConfig::new("127.0.0.1:0".parse().unwrap(), EngineConfig::CompactBfs, 8)
        .unwrap()
        .with_mode(ServerMode::SourceManaged)
        .with_topology_lifecycle(true)
        .unwrap()
        .with_inspection(true);
    let app = app(open(restarted, &dir));
    let stats = settled_stats(&app).await;
    assert_eq!(stats["generation"], 1, "{stats}");
    assert_eq!(
        (stats["node_count"].as_u64(), stats["edge_count"].as_u64()),
        (Some(4), Some(2))
    );
    assert_eq!(stats["active_node_count"], 3);
    assert_eq!(stats["enabled_edge_count"], 1);
    assert!(
        !connected(&app, "1", "2").await,
        "the disabled edge stays disabled"
    );
    assert!(connected(&app, "2", "3").await);
    let (status, nodes) = get(&app, "/v1/nodes").await;
    assert_eq!(status, StatusCode::OK, "{nodes}");
    let ids: Vec<&str> = nodes["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|node| node["node"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["1", "2", "3", "5"]);
    drop(app);
    std::fs::remove_dir_all(&dir).unwrap();
}

/// The restore releases the import permit before the end of loading is
/// visible: a feeder that imports as soon as `/v1/stats` stops reading
/// `loading` is never refused with `import_in_progress`, whether the
/// restore found nothing or published a graph.
#[tokio::test]
async fn an_import_right_after_loading_ends_is_never_refused() {
    let restored = temp_dir("permit-restored");
    first_life(&restored, EngineConfig::CompactBfs).await;
    for round in 0..30 {
        let empty = temp_dir(&format!("permit-{round}"));
        let with_snapshot = round % 2 == 1;
        let dir = if with_snapshot { &restored } else { &empty };
        let app = app(config(EngineConfig::CompactBfs, false, dir));
        settled_stats(&app).await;
        let instance = instance(&app).await;
        register(&app, &instance).await;
        let request = Request::post("/v1/feeder/import")
            .header(header::CONTENT_TYPE, "application/json")
            .header("x-knotrel-instance-id", &instance)
            .header(header::IF_MATCH, "\"1.0.pos-1\"");
        let (mode, request) = if with_snapshot {
            ("replace", request)
        } else {
            ("create_only", request)
        };
        let (status, body) = send(
            &app,
            request
                .body(Body::from(
                    import_body(&instance, mode, json!(["1"]), json!([])).to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::CREATED, "round {round}: {body}");
        drop(app);
        let _ = std::fs::remove_dir_all(&empty);
    }
    std::fs::remove_dir_all(&restored).unwrap();
}
