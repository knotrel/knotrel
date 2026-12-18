//! Whole-graph residency over HTTP (ADR 0020, issue #159): `bounded` graphs
//! unloaded by the background eviction and loaded again on demand.
//!
//! The on-demand loading criteria of #159 (maintainer, 2026-12-03):
//! - two concurrent requests on an unloaded graph start one load;
//! - requests that keep waiting get the same outcome, success or the same
//!   error;
//! - a request that times out neither cancels nor restarts the load, which
//!   finishes for the request still waiting.
//!
//! A test-only delay (`with_load_delay_for_test`) makes loads overlap with
//! requests. Functional checks only; no performance claim.

#![cfg(feature = "test-support")]

use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use knotrel_server::{ServerConfig, ServerMode, router_with_config};
use serde_json::{Value, json};
use tower::ServiceExt;

const MIB: u64 = 1 << 20;

/// The global budget of these tests: small, so a few dozen empty graphs
/// cross the high watermark (90 %).
const BUDGET: u64 = 4 * MIB;

struct Reply {
    status: StatusCode,
    body: Value,
    text: String,
}

impl Reply {
    fn code(&self) -> &str {
        self.body["code"].as_str().unwrap_or("")
    }
}

async fn send(app: &Router, method: &str, path: &str, body: Option<Value>) -> Reply {
    let request = Request::builder().method(method).uri(path);
    let request = match body {
        Some(body) => request
            .header("content-type", "application/json")
            .body(Body::from(body.to_string())),
        None => request.body(Body::empty()),
    }
    .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 4 << 20).await.unwrap();
    Reply {
        status,
        body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        text: String::from_utf8_lossy(&bytes).into_owned(),
    }
}

/// A temporary data directory removed when dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "knotrel-server-residency-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The configuration of these tests: metrics, the global budget (the tenant
/// and graph budgets are larger, so only the global one binds), no
/// cooldown, room for many graphs, and the data directory.
fn config(dir: &TempDir) -> ServerConfig {
    ServerConfig::default()
        .with_metrics_enabled(true)
        .with_memory_budget(BUDGET)
        .unwrap()
        .with_tenant_memory_budget(64 * MIB)
        .unwrap()
        .with_graph_memory_budget(64 * MIB)
        .unwrap()
        .with_tenant_quotas(256, 64, 4)
        .unwrap()
        .with_residency_cooldown(Duration::ZERO)
        .unwrap()
        .with_data_dir(dir.path())
        .unwrap()
}

fn server(config: ServerConfig) -> Router {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("trace")
        .with_writer(std::io::sink)
        .try_init();
    router_with_config(config)
}

async fn create(app: &Router, body: Value) -> String {
    let created = send(app, "POST", "/v1/graphs", Some(body)).await;
    assert_eq!(created.status, StatusCode::CREATED, "{:?}", created.body);
    created.body["id"].as_str().unwrap().to_owned()
}

async fn resource(app: &Router, id: &str) -> Value {
    let reply = send(app, "GET", &format!("/v1/graphs/{id}"), None).await;
    assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
    reply.body
}

fn link(source: u64, target: u64) -> Value {
    json!({"op": "link", "source": source.to_string(), "target": target.to_string()})
}

async fn batch(app: &Router, id: &str, operations: Vec<Value>) -> Reply {
    send(
        app,
        "POST",
        &format!("/v1/graphs/{id}/batch"),
        Some(json!({ "operations": operations })),
    )
    .await
}

/// The value of one series from `/metrics`.
async fn metric(app: &Router, series: &str) -> u64 {
    let scraped = send(app, "GET", "/metrics", None).await;
    assert_eq!(scraped.status, StatusCode::OK);
    scraped
        .text
        .lines()
        .find_map(|line| line.strip_prefix(series)?.strip_prefix(' ')?.parse().ok())
        .unwrap_or_else(|| panic!("no series {series}"))
}

async fn loads(app: &Router) -> (u64, u64) {
    (
        metric(app, "knotrel_graph_loads_total{outcome=\"success\"}").await,
        metric(app, "knotrel_graph_loads_total{outcome=\"failure\"}").await,
    )
}

/// Waits until every graph of `ids` is unloaded.
///
/// The background eviction runs only above the high watermark and unloads
/// down to the low one. A graph pinned during that round (a request, or a
/// slow sync on a loaded runner) is skipped, and the graphs unloaded
/// meanwhile can bring the process back under the high watermark, after
/// which no round runs again. So the watermark is crossed again while
/// waiting.
///
/// Reading a resource pins the graph for the duration of the request, so
/// the poll interval is long compared with a request: polling often on a
/// loaded machine could keep a graph pinned at every round.
async fn wait_for_unloaded(app: &Router, ids: &[&str]) {
    let start = Instant::now();
    loop {
        let mut resident = false;
        for id in ids {
            resident |= resource(app, id).await["residency_state"] != "unloaded";
        }
        if !resident {
            return;
        }
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "graphs {ids:?} never all became unloaded"
        );
        cross_the_high_watermark(app).await;
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Creates empty resident graphs until the process's accounted bytes cross
/// the high watermark.
async fn cross_the_high_watermark(app: &Router) {
    let mut fillers = 0;
    while metric(app, "knotrel_memory_accounted_bytes").await <= BUDGET * 9 / 10 {
        create(app, json!({"mode": "standalone"})).await;
        fillers += 1;
        assert!(fillers < 200, "the high watermark was never crossed");
    }
}

/// Adds 1000 path edges to graph `id`, crosses the high watermark, and
/// waits for the background eviction to unload the graph (the only
/// `bounded` one). Returns the number of edges.
async fn fill_until_unloaded(app: &Router, id: &str) -> u64 {
    for from in [0, 500] {
        let reply = batch(
            app,
            id,
            (from..from + 500)
                .map(|node| link(node, node + 1))
                .collect(),
        )
        .await;
        assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
    }
    cross_the_high_watermark(app).await;
    wait_for_unloaded(app, &[id]).await;
    1000
}

async fn stats(app: &Router, id: &str) -> Reply {
    send(app, "GET", &format!("/v1/graphs/{id}/stats"), None).await
}

#[tokio::test]
async fn bounded_is_accepted_only_for_graphs_a_load_can_rebuild() {
    let dir = TempDir::new("validation");
    let app = server(config(&dir));
    for body in [
        json!({"residency": "bounded"}),
        json!({"mode": "source_managed", "persistence": "none", "residency": "bounded"}),
        json!({"mode": "durable", "residency": "sometimes"}),
    ] {
        let refused = send(&app, "POST", "/v1/graphs", Some(body.clone())).await;
        assert_eq!(refused.status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert_eq!(refused.code(), "invalid_request");
    }
    let resident = create(&app, json!({})).await;
    let shown = resource(&app, &resident).await;
    assert_eq!(shown["residency"], "resident");
    assert_eq!(shown["residency_state"], "resident");
    assert!(
        shown["accounted_bytes"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            > 0
    );
    let bounded = create(&app, json!({"mode": "durable", "residency": "bounded"})).await;
    assert_eq!(resource(&app, &bounded).await["residency"], "bounded");
    let snapshot = create(
        &app,
        json!({"mode": "source_managed", "residency": "bounded"}),
    )
    .await;
    assert_eq!(resource(&app, &snapshot).await["residency"], "bounded");
}

/// An unloaded durable graph is loaded by its next request with all its
/// data; the load and the unload are counted.
#[tokio::test]
async fn an_unloaded_durable_graph_is_loaded_by_its_next_request() {
    let dir = TempDir::new("reload");
    let app = server(config(&dir));
    let id = create(&app, json!({"mode": "durable", "residency": "bounded"})).await;
    let edges = fill_until_unloaded(&app, &id).await;
    assert!(metric(&app, "knotrel_graph_unloads_total").await >= 1);
    let before = loads(&app).await;
    let reply = stats(&app, &id).await;
    assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
    assert_eq!(reply.body["edge_count"], edges);
    assert_eq!(loads(&app).await, (before.0 + 1, before.1));
}

/// #159: two concurrent requests on an unloaded graph start one load, and
/// both get its result.
#[tokio::test]
async fn two_concurrent_requests_start_one_load_and_share_its_success() {
    let dir = TempDir::new("one-load");
    let app = server(config(&dir).with_load_delay_for_test(Duration::from_millis(300)));
    let id = create(&app, json!({"mode": "durable", "residency": "bounded"})).await;
    let edges = fill_until_unloaded(&app, &id).await;
    let before = loads(&app).await;
    let (first, second) = tokio::join!(stats(&app, &id), stats(&app, &id));
    for reply in [&first, &second] {
        assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
        assert_eq!(reply.body["edge_count"], edges);
    }
    assert_eq!(
        loads(&app).await,
        (before.0 + 1, before.1),
        "one shared load"
    );
}

/// #159: when the shared load fails, every waiting request gets the same
/// error, and the load ran once.
#[tokio::test]
async fn two_concurrent_requests_share_one_failed_load() {
    let dir = TempDir::new("failed-load");
    let app = server(config(&dir).with_load_delay_for_test(Duration::from_millis(300)));
    let id = create(&app, json!({"mode": "durable", "residency": "bounded"})).await;
    fill_until_unloaded(&app, &id).await;
    // The log of the unloaded graph disappears: its load fails.
    let wal = dir.path().join("graphs").join(&id).join("wal");
    std::fs::remove_dir_all(&wal).unwrap();
    let before = loads(&app).await;
    let (first, second) = tokio::join!(stats(&app, &id), stats(&app, &id));
    for reply in [&first, &second] {
        assert_eq!(
            reply.status,
            StatusCode::SERVICE_UNAVAILABLE,
            "{:?}",
            reply.body
        );
        assert_eq!(reply.code(), "graph_load_failed");
    }
    assert_eq!(first.body["message"], second.body["message"]);
    assert_eq!(
        loads(&app).await,
        (before.0, before.1 + 1),
        "one shared load"
    );
    // The graph stays unloaded, and other graphs are not affected.
    assert_eq!(resource(&app, &id).await["residency_state"], "unloaded");
    let other = create(&app, json!({})).await;
    assert_eq!(stats(&app, &other).await.status, StatusCode::OK);
}

/// #159: a request that times out neither cancels nor restarts the load;
/// it finishes for a request that is still waiting, and that request gets
/// the graph.
#[tokio::test]
async fn a_timed_out_request_neither_cancels_nor_restarts_the_load() {
    // The load takes longer than the request timeout, so the request that
    // starts it times out whatever the runner's speed. The second request
    // joins the load once it is seen running, halfway through the window
    // in which it can join and still get the graph: from `DELAY - TIMEOUT`
    // after the load starts (later, its own timeout ends after the load
    // finishes) to `DELAY` (the load is done). Half the timeout of slack is
    // left on each side: for the load's admission, rebuild and install,
    // slow under coverage instrumentation, and for noticing the load. The
    // timeout is also long enough for the setup's requests on a slow
    // runner.
    const TIMEOUT: Duration = Duration::from_millis(5000);
    const DELAY: Duration = Duration::from_millis(7000);
    let dir = TempDir::new("timeout");
    let app = server(
        config(&dir)
            .with_request_timeout(TIMEOUT)
            .unwrap()
            .with_load_delay_for_test(DELAY),
    );
    let id = create(&app, json!({"mode": "durable", "residency": "bounded"})).await;
    let edges = fill_until_unloaded(&app, &id).await;
    let before = loads(&app).await;
    let first = stats(&app, &id);
    let second = async {
        let start = Instant::now();
        while resource(&app, &id).await["residency_state"] != "loading" {
            assert!(
                start.elapsed() < TIMEOUT,
                "the first request never started the load"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        tokio::time::sleep(DELAY - TIMEOUT / 2).await;
        // Still loading: the request below joins the load in flight.
        assert_eq!(resource(&app, &id).await["residency_state"], "loading");
        stats(&app, &id).await
    };
    let (first, second) = tokio::join!(first, second);
    assert_eq!(
        first.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{:?}",
        first.body
    );
    assert_eq!(first.code(), "request_timeout");
    assert_eq!(second.status, StatusCode::OK, "{:?}", second.body);
    assert_eq!(second.body["edge_count"], edges);
    assert_eq!(
        loads(&app).await,
        (before.0 + 1, before.1),
        "neither cancelled nor restarted"
    );
}

/// After a restart, a catalogued `bounded` graph is registered unloaded and
/// loaded by its first request.
#[tokio::test]
async fn after_a_restart_a_bounded_graph_is_loaded_by_its_first_request() {
    let dir = TempDir::new("restart");
    let id = {
        let app = server(config(&dir));
        let id = create(&app, json!({"mode": "durable", "residency": "bounded"})).await;
        let reply = batch(&app, &id, vec![link(1, 2), link(2, 3)]).await;
        assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
        id
    };
    let app = server(config(&dir));
    assert_eq!(resource(&app, &id).await["residency_state"], "unloaded");
    let reply = stats(&app, &id).await;
    assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
    assert_eq!(reply.body["edge_count"], 2);
    assert_eq!(resource(&app, &id).await["residency_state"], "resident");
}

/// A feeder of graph `id` of `app`.
async fn feeder(app: &Router, id: &str, route: &str, mut body: Value) -> Reply {
    let instance = send(app, "GET", "/v1/info", None).await.body["instance_id"]
        .as_str()
        .unwrap()
        .to_owned();
    body["instance_id"] = json!(instance);
    body["feeder_session_id"] = json!("feeder-1");
    body["feeder_epoch"] = json!(1);
    let request = Request::builder()
        .method("POST")
        .uri(format!("/v1/graphs/{id}/feeder/{route}"))
        .header("content-type", "application/json")
        .header("x-knotrel-instance-id", instance)
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 4 << 20).await.unwrap();
    Reply {
        status,
        body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        text: String::new(),
    }
}

/// An `external/snapshot` graph is unloaded only once its feeder's lease
/// expired, after a fresh snapshot; its load restores it as a new
/// catching-up generation, which reads as stale without a lease.
#[tokio::test]
async fn an_external_graph_is_unloaded_after_its_lease_and_restored_catching_up() {
    let dir = TempDir::new("external");
    let app = server(config(&dir).with_mode(ServerMode::SourceManaged));
    let id = create(
        &app,
        json!({"mode": "source_managed", "residency": "bounded"}),
    )
    .await;
    let session = feeder(&app, &id, "session", json!({"lease_duration_ms": 1000})).await;
    assert_eq!(session.status, StatusCode::OK, "{:?}", session.body);
    let import = feeder(
        &app,
        &id,
        "import",
        json!({"graph_id": id, "mode": "create_only", "source_id": "source-1",
               "source_epoch": "epoch-1", "source_position": "pos-10",
               "nodes": ["1", "2", "3"], "edges": [{"source": "1", "target": "2"}]}),
    )
    .await;
    assert_eq!(import.status, StatusCode::CREATED, "{:?}", import.body);
    // Empty graphs cross the high watermark; the external graph is the only
    // bounded one, kept while its lease runs.
    cross_the_high_watermark(&app).await;
    assert_eq!(resource(&app, &id).await["residency_state"], "resident");
    // Once the lease has expired, the background eviction unloads it.
    wait_for_unloaded(&app, &[&id]).await;
    let snapshots = dir.path().join("graphs").join(&id).join("snapshots");
    assert!(
        std::fs::read_dir(&snapshots).unwrap().count() > 0,
        "a snapshot was saved"
    );
    // A snapshot request loads the graph first, then takes its snapshot.
    let snapshot = send(&app, "POST", &format!("/v1/graphs/{id}/snapshots"), None).await;
    assert!(snapshot.status.is_success(), "{:?}", snapshot.body);
    let reply = stats(&app, &id).await;
    assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
    assert_eq!(reply.body["node_count"], 3);
    assert_eq!(reply.body["edge_count"], 1);
    // Catching up from the snapshot's position; with no feeder lease since
    // the load, it reads as stale until a feeder registers.
    assert_eq!(reply.body["sync_status"], "stale");
}

/// A load whose estimate alone exceeds a budget is refused at once with
/// `graph_too_large`; the list shows the graph unloaded, and an unloaded
/// graph can be deleted.
#[tokio::test]
async fn a_load_larger_than_its_budget_is_refused_and_an_unloaded_graph_can_be_deleted() {
    let dir = TempDir::new("too-large");
    let id = {
        let app = server(config(&dir));
        let id = create(&app, json!({"mode": "durable", "residency": "bounded"})).await;
        let operations = (0..500).map(|node| link(node, node + 1)).collect();
        let reply = batch(&app, &id, operations).await;
        assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
        id
    };
    // After the restart its estimate (the size of its log) exceeds a 1 KiB
    // graph budget.
    let app = server(config(&dir).with_graph_memory_budget(1024).unwrap());
    let refused = stats(&app, &id).await;
    assert_eq!(refused.status, StatusCode::CONFLICT, "{:?}", refused.body);
    assert_eq!(refused.code(), "graph_too_large");
    let listed = send(&app, "GET", "/v1/graphs", None).await;
    let entry = &listed.body["graphs"][0];
    assert_eq!(entry["id"], id.as_str());
    assert_eq!(entry["residency"], "bounded");
    assert_eq!(entry["residency_state"], "unloaded");
    let deleted = send(&app, "DELETE", &format!("/v1/graphs/{id}"), None).await;
    assert_eq!(deleted.status, StatusCode::NO_CONTENT, "{:?}", deleted.body);
    assert_eq!(
        send(&app, "GET", &format!("/v1/graphs/{id}"), None)
            .await
            .status,
        StatusCode::NOT_FOUND
    );
}

/// The bytes of the files under `dir`, recursively.
fn tree_bytes(dir: &Path) -> u64 {
    std::fs::read_dir(dir).map_or(0, |entries| {
        entries
            .flatten()
            .map(|entry| {
                let path = entry.path();
                if path.is_dir() {
                    tree_bytes(&path)
                } else {
                    entry.metadata().map_or(0, |meta| meta.len())
                }
            })
            .sum()
    })
}

/// A durable graph whose log passed the checkpoint threshold is unloaded
/// with nothing more to save: its next load starts from the checkpoint the
/// write path took, then replays the log after it.
#[tokio::test]
async fn a_durable_graph_reloads_from_its_checkpoint_and_log() {
    let dir = TempDir::new("checkpoint");
    let app = server(
        config(&dir)
            .with_wal_checkpoint_bytes(ServerConfig::MIN_WAL_CHECKPOINT_BYTES)
            .unwrap(),
    );
    let id = create(&app, json!({"mode": "durable", "residency": "bounded"})).await;
    let reply = batch(&app, &id, vec![link(1, 2)]).await;
    assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
    // Cutting and relinking one edge grows the log, not the graph, until the
    // write path takes a checkpoint. Covered segments are then removed, so
    // the directory size alone does not show that one was taken.
    let snapshots = dir.path().join("graphs").join(&id).join("snapshots");
    let mut batches = 0;
    while tree_bytes(&snapshots) == 0 {
        let operations = (0..512)
            .flat_map(|_| {
                [
                    json!({"op": "cut", "source": "1", "target": "2"}),
                    link(1, 2),
                ]
            })
            .collect();
        let reply = batch(&app, &id, operations).await;
        assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
        batches += 1;
        assert!(batches < 400, "no checkpoint was taken");
    }
    // Records after the checkpoint, for the load to replay.
    let reply = batch(
        &app,
        &id,
        vec![
            json!({"op": "cut", "source": "1", "target": "2"}),
            link(1, 2),
        ],
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
    cross_the_high_watermark(&app).await;
    // A batch on another graph wakes the background eviction at once.
    let other = create(&app, json!({})).await;
    assert_eq!(
        batch(&app, &other, vec![link(1, 2)]).await.status,
        StatusCode::OK
    );
    wait_for_unloaded(&app, &[&id]).await;
    let reply = stats(&app, &id).await;
    assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
    assert_eq!(reply.body["edge_count"], 1);
}

/// An `external/snapshot` graph with no import and no snapshot is unloaded
/// with nothing to save, shows `loading` while its next request loads it,
/// and loads empty.
#[tokio::test]
async fn an_external_graph_never_imported_unloads_and_loads_empty() {
    let dir = TempDir::new("never-imported");
    let app = server(
        config(&dir)
            .with_mode(ServerMode::SourceManaged)
            .with_load_delay_for_test(Duration::from_millis(600)),
    );
    let id = create(
        &app,
        json!({"mode": "source_managed", "residency": "bounded"}),
    )
    .await;
    cross_the_high_watermark(&app).await;
    wait_for_unloaded(&app, &[&id]).await;
    let (reply, during) = tokio::join!(stats(&app, &id), async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        resource(&app, &id).await
    });
    assert_eq!(during["residency_state"], "loading");
    assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
    assert_eq!(reply.body["node_count"], 0);
}

/// A failed load reaches feeder sessions, imports and events, and snapshot
/// requests, as `graph_load_failed`.
#[tokio::test]
async fn a_failed_load_reaches_feeder_routes_and_snapshots() {
    let dir = TempDir::new("feeder-load-failed");
    let app = server(config(&dir).with_mode(ServerMode::SourceManaged));
    let id = create(
        &app,
        json!({"mode": "source_managed", "residency": "bounded"}),
    )
    .await;
    let session = feeder(&app, &id, "session", json!({"lease_duration_ms": 1000})).await;
    assert_eq!(session.status, StatusCode::OK, "{:?}", session.body);
    let import = json!({"graph_id": id, "mode": "create_only", "source_id": "source-1",
        "source_epoch": "epoch-1", "source_position": "pos-10",
        "nodes": ["1", "2"], "edges": [{"source": "1", "target": "2"}]});
    let created = feeder(&app, &id, "import", import.clone()).await;
    assert_eq!(created.status, StatusCode::CREATED, "{:?}", created.body);
    cross_the_high_watermark(&app).await;
    wait_for_unloaded(&app, &[&id]).await;
    // A file replaces the snapshot directory: the load cannot open it.
    let snapshots = dir.path().join("graphs").join(&id).join("snapshots");
    std::fs::remove_dir_all(&snapshots).unwrap();
    std::fs::write(&snapshots, b"not a directory").unwrap();
    let events = json!({"graph_id": id, "generation": 1, "source_id": "source-1",
        "source_epoch": "epoch-1", "events": [{"event_id": "e-11", "delivery_sequence": 11,
        "prev_delivery_sequence": 10, "source_position": "pos-11",
        "prev_source_position": "pos-10", "op": "link", "source": "2", "target": "3"}]});
    let session = json!({"lease_duration_ms": 60000});
    for (route, body) in [("session", session), ("import", import), ("events", events)] {
        let reply = feeder(&app, &id, route, body).await;
        assert_eq!(
            reply.status,
            StatusCode::SERVICE_UNAVAILABLE,
            "{route}: {:?}",
            reply.body
        );
        assert_eq!(reply.body["code"], "graph_load_failed", "{route}");
    }
    let snapshot = send(&app, "POST", &format!("/v1/graphs/{id}/snapshots"), None).await;
    assert_eq!(
        snapshot.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{:?}",
        snapshot.body
    );
    assert_eq!(snapshot.code(), "graph_load_failed");
}

/// Creates `count` durable `bounded` graphs with one edge each, crosses the
/// high watermark, and waits until the background eviction unloaded them.
async fn unloaded_durable_graphs(app: &Router, count: usize) -> Vec<String> {
    let mut ids = Vec::new();
    for _ in 0..count {
        let id = create(app, json!({"mode": "durable", "residency": "bounded"})).await;
        assert_eq!(
            batch(app, &id, vec![link(1, 2)]).await.status,
            StatusCode::OK
        );
        ids.push(id);
    }
    cross_the_high_watermark(app).await;
    wait_for_unloaded(app, &ids.iter().map(String::as_str).collect::<Vec<_>>()).await;
    ids
}

/// A load that finds no room, with every load slot taken and no queue, is
/// refused with `memory_busy`.
#[tokio::test]
async fn a_load_that_finds_no_slot_and_no_queue_is_refused_as_busy() {
    let dir = TempDir::new("no-slot");
    let app = server(
        config(&dir)
            .with_graph_loads(1, 0)
            .unwrap()
            .with_load_delay_for_test(Duration::from_millis(600)),
    );
    let ids = unloaded_durable_graphs(&app, 2).await;
    let (first, second) = tokio::join!(stats(&app, &ids[0]), async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        stats(&app, &ids[1]).await
    });
    // The first load may itself find no room under the global budget.
    assert!(
        first.status == StatusCode::OK || first.code() == "memory_busy",
        "{:?}",
        first.body
    );
    assert_eq!(
        second.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{:?}",
        second.body
    );
    assert_eq!(second.code(), "memory_busy");
}

/// An external graph loaded empty because its snapshots cannot be read is
/// kept resident: an unload would let the next load find those snapshots
/// again instead of the graph's current (empty) state.
#[tokio::test]
async fn an_external_graph_with_snapshots_but_no_generation_stays_resident() {
    let dir = TempDir::new("no-generation");
    let app = server(config(&dir).with_mode(ServerMode::SourceManaged));
    let id = create(
        &app,
        json!({"mode": "source_managed", "residency": "bounded"}),
    )
    .await;
    let session = feeder(&app, &id, "session", json!({"lease_duration_ms": 1000})).await;
    assert_eq!(session.status, StatusCode::OK, "{:?}", session.body);
    cross_the_high_watermark(&app).await;
    // Above the high watermark, the import wakes the background eviction,
    // which keeps the graph while its lease runs.
    let import = feeder(
        &app,
        &id,
        "import",
        json!({"graph_id": id, "mode": "create_only", "source_id": "source-1",
               "source_epoch": "epoch-1", "source_position": "pos-10",
               "nodes": ["1", "2"], "edges": [{"source": "1", "target": "2"}]}),
    )
    .await;
    assert_eq!(import.status, StatusCode::CREATED, "{:?}", import.body);
    wait_for_unloaded(&app, &[&id]).await;
    corrupt(&dir.path().join("graphs").join(&id).join("snapshots"));
    let reply = stats(&app, &id).await;
    assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
    assert_eq!(reply.body["node_count"], 0);
    // Background rounds (every second) keep refusing to unload it.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(resource(&app, &id).await["residency_state"], "resident");
}

/// A desynchronized external graph stays resident after its lease: a load
/// would restore its last snapshot and hide that it needs a rebuild.
#[tokio::test]
async fn a_desynchronized_external_graph_stays_resident() {
    let dir = TempDir::new("desynchronized");
    let app = server(config(&dir).with_mode(ServerMode::SourceManaged));
    let id = create(
        &app,
        json!({"mode": "source_managed", "residency": "bounded"}),
    )
    .await;
    let session = feeder(&app, &id, "session", json!({"lease_duration_ms": 1000})).await;
    assert_eq!(session.status, StatusCode::OK, "{:?}", session.body);
    let import = feeder(
        &app,
        &id,
        "import",
        json!({"graph_id": id, "mode": "create_only", "source_id": "source-1",
               "source_epoch": "epoch-1", "source_position": "pos-10",
               "nodes": ["1", "2"], "edges": [{"source": "1", "target": "2"}]}),
    )
    .await;
    assert_eq!(import.status, StatusCode::CREATED, "{:?}", import.body);
    let gap = feeder(
        &app,
        &id,
        "gap",
        json!({"graph_id": id, "generation": 1, "failed_delivery_sequence": 2,
               "reason": "unrecoverable gap"}),
    )
    .await;
    assert_eq!(gap.status, StatusCode::OK, "{:?}", gap.body);
    assert_eq!(stats(&app, &id).await.body["sync_status"], "desynchronized");
    cross_the_high_watermark(&app).await;
    // The lease expires; background rounds keep refusing to unload it.
    tokio::time::sleep(Duration::from_millis(2500)).await;
    assert_eq!(resource(&app, &id).await["residency_state"], "resident");
}

/// A graph deleted while its request waits for its load (queued behind
/// another load) answers that request as not found, not as a failed load.
#[tokio::test]
async fn a_graph_deleted_while_its_request_waits_for_a_load_is_not_found() {
    let dir = TempDir::new("deleted-queued");
    let app = server(
        config(&dir)
            .with_graph_loads(1, 4)
            .unwrap()
            .with_load_delay_for_test(Duration::from_millis(800)),
    );
    let ids = unloaded_durable_graphs(&app, 2).await;
    let (_, queued, deleted) = tokio::join!(
        stats(&app, &ids[0]),
        async {
            tokio::time::sleep(Duration::from_millis(150)).await;
            stats(&app, &ids[1]).await
        },
        async {
            tokio::time::sleep(Duration::from_millis(400)).await;
            send(&app, "DELETE", &format!("/v1/graphs/{}", ids[1]), None).await
        }
    );
    assert!(deleted.status.is_success(), "{:?}", deleted.body);
    assert_eq!(queued.status, StatusCode::NOT_FOUND, "{:?}", queued.body);
}

/// Overwrites every file under `dir`.
fn corrupt(dir: &Path) {
    for entry in std::fs::read_dir(dir).unwrap().flatten() {
        let path = entry.path();
        if path.is_dir() {
            corrupt(&path);
        } else {
            std::fs::write(&path, b"not a snapshot").unwrap();
        }
    }
}

/// #160 with #159: a backup and a replace load an unloaded `bounded` graph
/// first, and a restored `bounded` graph can be unloaded and loaded again.
#[tokio::test]
async fn backups_replaces_and_restores_work_on_unloaded_bounded_graphs() {
    let dir = TempDir::new("backup");
    let backups = PathBuf::from(format!("{}-backups", dir.path().display()));
    let _ = std::fs::remove_dir_all(&backups);
    let app = server(config(&dir).with_backup_dir(&backups).unwrap());
    let id = create(&app, json!({"mode": "durable", "residency": "bounded"})).await;
    let edges = fill_until_unloaded(&app, &id).await;
    let backup = send(
        &app,
        "POST",
        &format!("/v1/graphs/{id}/backups"),
        Some(json!({"backup_id": "b"})),
    )
    .await;
    assert_eq!(backup.status, StatusCode::CREATED, "{:?}", backup.body);

    // Written after the backup, then unloaded again.
    let reply = batch(&app, &id, vec![link(5000, 5001)]).await;
    assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
    cross_the_high_watermark(&app).await;
    wait_for_unloaded(&app, &[&id]).await;
    let replaced = send(
        &app,
        "POST",
        &format!("/v1/graphs/{id}/replace"),
        Some(json!({"backup_id": "b"})),
    )
    .await;
    assert_eq!(replaced.status, StatusCode::OK, "{:?}", replaced.body);
    assert_eq!(stats(&app, &id).await.body["edge_count"], edges);

    let restored = send(&app, "POST", "/v1/backups/b/restore", None).await;
    assert_eq!(restored.status, StatusCode::CREATED, "{:?}", restored.body);
    let copy = restored.body["id"].as_str().unwrap().to_owned();
    cross_the_high_watermark(&app).await;
    wait_for_unloaded(&app, &[&copy]).await;
    assert_eq!(stats(&app, &copy).await.body["edge_count"], edges);
    let _ = std::fs::remove_dir_all(&backups);
}
