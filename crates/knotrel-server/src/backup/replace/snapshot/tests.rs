//! Fault injection at the publication boundaries of an `external/snapshot`
//! replace, on every engine: each failure leaves the previous graph intact
//! (and replaceable again) or explicitly failed, never ready with other
//! content; a restart after a failed graph serves complete files.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use serde_json::{Value, json};
use tower::ServiceExt;

use super::faults::{Fault, inject};
use crate::ServerConfig;

const ENGINES: [&str; 4] = ["compact-bfs", "ett", "hdt", "cluster-forest"];

/// A data and backup directory, removed on drop.
struct Dirs(PathBuf);

impl Dirs {
    fn new(name: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "knotrel-server-replace-{name}-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }

    fn app(&self) -> axum::Router {
        crate::router_with_config(
            ServerConfig::default()
                .with_data_dir(self.0.join("data"))
                .unwrap()
                .with_backup_dir(self.0.join("backups"))
                .unwrap(),
        )
    }

    fn graphs(&self) -> PathBuf {
        self.0.join("data").join("graphs")
    }
}

impl Drop for Dirs {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn send(
    app: &axum::Router,
    method: &str,
    path: &str,
    instance: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value, Option<String>) {
    let mut request = Request::builder().method(method).uri(path);
    if let Some(instance) = instance {
        request = request.header("x-knotrel-instance-id", instance);
    }
    let request = match body {
        Some(body) => request
            .header("content-type", "application/json")
            .body(Body::from(body.to_string())),
        None => request.body(Body::empty()),
    }
    .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let instance = response
        .headers()
        .get("x-knotrel-instance-id")
        .map(|value| value.to_str().unwrap().to_owned());
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        instance,
    )
}

/// A ready `external/snapshot` graph of `engine` backed up as `snap` at
/// `pos-10` (nodes 1–3, edge 1–2), then linked 2–3 at `pos-11` and
/// snapshotted again, so its newest snapshot differs from the backup.
async fn backed_up(app: &axum::Router, engine: &str) -> (String, String) {
    let (_, _, instance) = send(app, "GET", "/v1/stats", None, None).await;
    let instance = instance.unwrap();
    let (status, body, _) = send(
        app,
        "POST",
        "/v1/graphs",
        None,
        Some(json!({"mode": "source_managed", "engine": engine})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body:?}");
    let id = body["id"].as_str().unwrap().to_owned();
    let feed = |route: &'static str, mut body: Value| {
        let (app, id, instance) = (app.clone(), id.clone(), instance.clone());
        async move {
            let fields = body.as_object_mut().unwrap();
            fields.insert("instance_id".into(), json!(instance));
            fields.insert("feeder_session_id".into(), json!("feeder-1"));
            fields.insert("feeder_epoch".into(), json!(1));
            if route != "session" {
                fields.insert("graph_id".into(), json!(id));
            }
            let path = format!("/v1/graphs/{id}/feeder/{route}");
            let (status, body, _) = send(&app, "POST", &path, Some(&instance), Some(body)).await;
            assert!(status.is_success(), "{route}: {body:?}");
        }
    };
    feed("session", json!({"lease_duration_ms": 60_000})).await;
    feed(
        "import",
        json!({"mode": "create_only", "source_id": "source-1", "source_epoch": "epoch-1",
               "source_position": "pos-10", "nodes": ["1", "2", "3"],
               "edges": [{"source": "1", "target": "2"}]}),
    )
    .await;
    feed(
        "barrier",
        json!({"generation": 1, "barrier_delivery_sequence": 0,
               "barrier_source_position": "pos-10"}),
    )
    .await;
    let snapshots = format!("/v1/graphs/{id}/snapshots");
    let (status, body, _) = send(app, "POST", &snapshots, None, None).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let backups = format!("/v1/graphs/{id}/backups");
    let backup = Some(json!({"backup_id": "snap"}));
    let (status, body, _) = send(app, "POST", &backups, None, backup).await;
    assert_eq!(status, StatusCode::CREATED, "{body:?}");
    feed(
        "events",
        json!({"generation": 1, "source_id": "source-1", "source_epoch": "epoch-1",
               "events": [{"event_id": "e-1", "delivery_sequence": 1,
                           "prev_delivery_sequence": 0, "source_position": "pos-11",
                           "prev_source_position": "pos-10", "op": "link",
                           "source": "2", "target": "3"}]}),
    )
    .await;
    let (status, body, _) = send(app, "POST", &snapshots, None, None).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    (id, instance)
}

async fn replace(app: &axum::Router, id: &str) -> (StatusCode, Value) {
    let path = format!("/v1/graphs/{id}/replace");
    let (status, body, _) =
        send(app, "POST", &path, None, Some(json!({"backup_id": "snap"}))).await;
    (status, body)
}

async fn stats(app: &axum::Router, id: &str) -> (StatusCode, Value) {
    let path = format!("/v1/graphs/{id}/stats");
    let (status, body, _) = send(app, "GET", &path, None, None).await;
    (status, body)
}

/// The stats of graph `id` once its restore at startup has finished.
async fn settled_stats(app: &axum::Router, id: &str) -> (StatusCode, Value) {
    for _ in 0..500 {
        let (status, body) = stats(app, id).await;
        if status != StatusCode::SERVICE_UNAVAILABLE {
            return (status, body);
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("graph {id} is still restoring");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failure_before_or_rolled_back_at_the_swap_leaves_the_graph_unchanged() {
    // The feeder lease is 60 s on the shared test clock, which other tests
    // of this binary move forward under this lock.
    let _clock = crate::service::lock_clock_for_test().await;
    for engine in ENGINES {
        for fault in [Fault::Staged, Fault::SwapRefused, Fault::RolledBack] {
            let dirs = Dirs::new("unchanged");
            let app = dirs.app();
            let (id, _) = backed_up(&app, engine).await;
            inject(&id, fault);
            let (status, body) = replace(&app, &id).await;
            assert_eq!(
                status,
                StatusCode::SERVICE_UNAVAILABLE,
                "{engine} {fault:?}: {body:?}"
            );
            let (status, after) = stats(&app, &id).await;
            assert_eq!(status, StatusCode::OK, "{engine} {fault:?}: {after:?}");
            assert_eq!(after["generation"], 1, "{engine} {fault:?}");
            assert_eq!(after["edge_count"], 2, "{engine} {fault:?}");
            assert_eq!(after["source_position"], "pos-11", "{engine} {fault:?}");
            // Still synchronized in generation 1: `ready`, or `stale` if the
            // lease reads as expired.
            let status = after["sync_status"].as_str().unwrap();
            assert!(
                status == "ready" || status == "stale",
                "{engine} {fault:?}: {status}"
            );
            assert!(dirs.graphs().join(&id).is_dir());
            assert!(!dirs.graphs().join(format!("{id}.replace")).exists());
            assert!(!dirs.graphs().join(format!("{id}.replaced")).exists());
            // Nothing is left behind: the next replace publishes.
            let (status, body) = replace(&app, &id).await;
            assert_eq!(status, StatusCode::OK, "{engine} {fault:?}: {body:?}");
            let (_, replaced) = stats(&app, &id).await;
            assert_eq!(replaced["generation"], 2, "{engine} {fault:?}");
            assert_eq!(replaced["edge_count"], 1, "{engine} {fault:?}");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failure_after_the_files_moved_fails_the_graph_until_a_restart() {
    // The feeder lease is 60 s on the shared test clock, which other tests
    // of this binary move forward under this lock.
    let _clock = crate::service::lock_clock_for_test().await;
    for engine in ENGINES {
        // Set aside and not renamed back: startup puts the previous files
        // back. Swapped but unconfirmed: startup serves the restored ones.
        for (fault, edges, position) in [
            (Fault::HalfSwapped, 2, "pos-11"),
            (Fault::Unsynced, 1, "pos-10"),
        ] {
            let dirs = Dirs::new("failed");
            let app = dirs.app();
            let (id, _) = backed_up(&app, engine).await;
            inject(&id, fault);
            let (status, body) = replace(&app, &id).await;
            assert_eq!(
                status,
                StatusCode::SERVICE_UNAVAILABLE,
                "{engine} {fault:?}: {body:?}"
            );
            // Explicitly failed: never served, ready or empty.
            let (status, body) = stats(&app, &id).await;
            assert_eq!(status, StatusCode::CONFLICT, "{engine} {fault:?}: {body:?}");
            assert_eq!(body["code"], "graph_unavailable", "{engine} {fault:?}");
            // A crash or restart here serves complete files.
            drop(app);
            let app = dirs.app();
            let (status, restarted) = settled_stats(&app, &id).await;
            assert_eq!(status, StatusCode::OK, "{engine} {fault:?}: {restarted:?}");
            assert_eq!(restarted["edge_count"], edges, "{engine} {fault:?}");
            assert_eq!(restarted["source_position"], position, "{engine} {fault:?}");
            assert_eq!(restarted["sync_status"], "stale", "{engine} {fault:?}");
            assert!(!dirs.graphs().join(format!("{id}.replaced")).exists());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_snapshot_being_published_refuses_the_replace() {
    // The feeder lease is 60 s on the shared test clock, which other tests
    // of this binary move forward under this lock.
    let _clock = crate::service::lock_clock_for_test().await;
    let dirs = Dirs::new("snapshot-running");
    let app = dirs.app();
    let (id, _) = backed_up(&app, "compact-bfs").await;
    // A publication holds the graph's snapshot store lock.
    let store = knotrel_storage::LocalStore::open(
        dirs.graphs().join(&id).join("snapshots"),
        knotrel_storage::LocalStoreOptions::default(),
    )
    .unwrap();
    let (status, body) = replace(&app, &id).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body:?}");
    assert_eq!(body["code"], "snapshot_in_progress");
    let (_, after) = stats(&app, &id).await;
    assert_eq!(after["generation"], 1);
    assert_eq!(after["edge_count"], 2);
    assert!(!dirs.graphs().join(format!("{id}.replace")).exists());
    drop(store);
    let (status, body) = replace(&app, &id).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
}

#[test]
fn refusals_answer_their_codes() {
    let (exhausted, outcome) = super::generation_exhausted();
    assert_eq!(exhausted.status(), StatusCode::CONFLICT);
    assert_eq!(outcome, crate::backup::Outcome::Refused);
    let (running, _) = super::snapshot_running();
    assert_eq!(running.status(), StatusCode::CONFLICT);
}

/// A restored graph with `progress`, for the checks that run before a swap.
fn restored(progress: knotrel_storage::SourceProgress) -> super::RestoredGraph {
    super::RestoredGraph {
        graph: knotrel_core::ConnectivityGraph::default().into(),
        progress,
        snapshot: crate::snapshot::RestoredSnapshot {
            snapshot_id: "1".into(),
            generation: 1,
            delivery_sequence: 0,
        },
    }
}

fn progress() -> knotrel_storage::SourceProgress {
    knotrel_storage::SourceProgress {
        generation: 1,
        revision: "0".into(),
        source_id: Some("source-1".into()),
        source_epoch: Some("epoch-1".into()),
        source_position: Some("pos-10".into()),
        delivery_sequence: 0,
    }
}

#[test]
fn a_snapshot_without_a_source_position_is_not_resumable() {
    assert!(super::resumable(&restored(progress())).is_ok());
    let mut lost = progress();
    lost.source_position = None;
    let (response, _) = super::resumable(&restored(lost)).unwrap_err();
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
}

#[test]
fn checks_before_the_swap_leave_the_state_and_files_unchanged() {
    use crate::service::GraphState;
    let dirs = Dirs::new("install");
    let layout = knotrel_runtime::DataLayout::new(dirs.0.join("data"));
    let id = knotrel_runtime::GraphId::generate().unwrap();
    let new_state = || GraphState::new(knotrel_core::ConnectivityGraph::default().into(), 4);
    let unchanged = |failure| match failure {
        super::Failure::Unchanged((response, _)) => response.status(),
        super::Failure::Unrecoverable(reason) => panic!("{reason}"),
    };

    // An exhausted generation counter.
    let mut state = new_state();
    state.sync_mut_for_test().fields_mut_for_test().generation = u64::MAX;
    let failure = super::install(&mut state, restored(progress()), &layout, &id).unwrap_err();
    assert_eq!(unchanged(failure), StatusCode::CONFLICT);
    assert!(!state.generation_can_advance());

    // A snapshot store that cannot be opened: its directory is a file.
    let id = knotrel_runtime::GraphId::generate().unwrap();
    std::fs::create_dir_all(dirs.graphs()).unwrap();
    std::fs::write(layout.graph(&id).dir, b"not a directory").unwrap();
    let mut state = new_state();
    let failure = super::install(&mut state, restored(progress()), &layout, &id).unwrap_err();
    assert_eq!(unchanged(failure), StatusCode::SERVICE_UNAVAILABLE);
    assert!(state.generation_can_advance());
}
