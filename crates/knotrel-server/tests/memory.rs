//! Memory budgets over HTTP (`KNOTREL_MEMORY_BUDGET`, ADR 0020 and ADR 0023,
//! issue #159): accounted bytes in `/metrics`, a cut that grows a graph,
//! two graphs growing on one budget, refusals that leave data and revision
//! unchanged while reads go on, an overshoot that nothing can evict, and
//! creations refused before any change. Functional checks only; no
//! performance claim, and no claim about RSS.

use std::path::PathBuf;

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{HeaderMap, Request, StatusCode},
};
use knotrel_server::{ServerConfig, router_with_config};
use serde_json::{Value, json};
use tower::ServiceExt;

const MIB: u64 = 1 << 20;

struct Reply {
    status: StatusCode,
    headers: HeaderMap,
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
    let headers = response.headers().clone();
    let bytes = to_bytes(response.into_body(), 4 << 20).await.unwrap();
    Reply {
        status,
        headers,
        body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        text: String::from_utf8_lossy(&bytes).into_owned(),
    }
}

/// A server with metrics and the given memory settings; the tenant and
/// graph budgets are large unless the test sets them, so the global budget
/// binds first.
fn server(config: impl FnOnce(ServerConfig) -> ServerConfig) -> Router {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("trace")
        .with_writer(std::io::sink)
        .try_init();
    router_with_config(config(ServerConfig::default().with_metrics_enabled(true)))
}

async fn create(app: &Router, body: Value) -> String {
    let created = send(app, "POST", "/v1/graphs", Some(body)).await;
    assert_eq!(created.status, StatusCode::CREATED, "{:?}", created.body);
    created.body["id"].as_str().unwrap().to_owned()
}

fn link(source: u64, target: u64) -> Value {
    json!({"op": "link", "source": source.to_string(), "target": target.to_string()})
}

fn cut(source: u64, target: u64) -> Value {
    json!({"op": "cut", "source": source.to_string(), "target": target.to_string()})
}

fn connected(source: u64, target: u64) -> Value {
    json!({"op": "connected", "source": source.to_string(), "target": target.to_string()})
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

/// A batch of `count` links of a path starting at `from`.
fn path_links(from: u64, count: u64) -> Vec<Value> {
    (from..from + count)
        .map(|node| link(node, node + 1))
        .collect()
}

/// The value of an unlabelled metric, or of one series, from `/metrics`.
async fn metric(app: &Router, series: &str) -> Option<u64> {
    let scraped = send(app, "GET", "/metrics", None).await;
    assert_eq!(scraped.status, StatusCode::OK);
    scraped.text.lines().find_map(|line| {
        let value = line.strip_prefix(series)?.strip_prefix(' ')?;
        value.parse().ok()
    })
}

async fn accounted(app: &Router) -> u64 {
    metric(app, "knotrel_memory_accounted_bytes").await.unwrap()
}

async fn version(app: &Router, id: &str) -> String {
    let stats = send(app, "GET", &format!("/v1/graphs/{id}/stats"), None).await;
    assert_eq!(stats.status, StatusCode::OK, "{:?}", stats.body);
    stats.body["state_version"].as_str().unwrap().to_owned()
}

/// Asserts a refused batch: its code, nothing applied, and reads served.
async fn assert_refused(app: &Router, id: &str, operations: Vec<Value>, code: &str) {
    let before = version(app, id).await;
    let refused = batch(app, id, operations).await;
    assert_eq!(refused.code(), code, "{:?}", refused.body);
    if code == "memory_busy" {
        assert_eq!(refused.status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(refused.headers["retry-after"], "1");
    } else {
        assert_eq!(refused.status, StatusCode::CONFLICT);
    }
    assert_eq!(
        version(app, id).await,
        before,
        "a refused batch applies nothing"
    );
    let read = batch(app, id, vec![connected(1, 2)]).await;
    assert_eq!(read.status, StatusCode::OK, "{:?}", read.body);
}

/// Sends batches of 1000 path links until one is refused with `code`;
/// returns the first node of the refused batch.
async fn grow_until_refused(app: &Router, id: &str, code: &str) -> u64 {
    let mut from = 0;
    loop {
        let reply = batch(app, id, path_links(from, 1000)).await;
        if reply.status != StatusCode::OK {
            assert_eq!(reply.code(), code, "{:?}", reply.body);
            return from;
        }
        from += 1000;
        assert!(from < 1_000_000, "the budget never bound");
    }
}

#[tokio::test]
async fn without_a_budget_nothing_is_accounted_or_refused() {
    let app = server(|config| config);
    let id = create(&app, json!({})).await;
    let grown = batch(&app, &id, path_links(0, 1000)).await;
    assert_eq!(grown.status, StatusCode::OK);
    let scraped = send(&app, "GET", "/metrics", None).await;
    assert!(
        !scraped.text.contains("knotrel_memory_"),
        "{}",
        scraped.text
    );
}

#[tokio::test]
async fn memory_metrics_report_budgets_accounted_bytes_and_refusals() {
    let app = server(|config| {
        config
            .with_memory_budget(64 * MIB)
            .unwrap()
            .with_tenant_memory_budget(32 * MIB)
            .unwrap()
    });
    assert_eq!(
        metric(&app, "knotrel_memory_budget_bytes{scope=\"global\"}").await,
        Some(64 * MIB)
    );
    assert_eq!(
        metric(&app, "knotrel_memory_budget_bytes{scope=\"tenant\"}").await,
        Some(32 * MIB)
    );
    // The graph budget inherits the tenant budget.
    assert_eq!(
        metric(&app, "knotrel_memory_budget_bytes{scope=\"graph\"}").await,
        Some(32 * MIB)
    );
    // The default graph is accounted: at least the fixed 64 KiB.
    let empty = accounted(&app).await;
    assert!(empty >= 64 * 1024, "{empty}");
    assert_eq!(metric(&app, "knotrel_memory_reserved_bytes").await, Some(0));
    assert_eq!(metric(&app, "knotrel_memory_pressure").await, Some(0));
    for code in ["memory_busy", "memory_budget_exceeded", "graph_too_large"] {
        let series = format!("knotrel_memory_refusals_total{{code=\"{code}\"}}");
        assert_eq!(metric(&app, &series).await, Some(0), "{series}");
    }
    // A created graph adds its own bytes, and growth adds more.
    let id = create(&app, json!({})).await;
    let created = accounted(&app).await;
    assert!(created >= empty + 64 * 1024, "{created} after {empty}");
    assert_eq!(
        batch(&app, &id, path_links(0, 1000)).await.status,
        StatusCode::OK
    );
    assert!(accounted(&app).await > created);
}

/// #159 (maintainer, 2026-12-03): a cut increases the accounted bytes. On
/// `hdt`, cutting a cycle's tree edge promotes the smaller side's tree edges
/// to a new level before the closing edge replaces it (ADR 0023).
#[tokio::test]
async fn a_cut_increases_the_accounted_bytes() {
    let app = server(|config| config.with_memory_budget(64 * MIB).unwrap());
    let id = create(&app, json!({"engine": "hdt"})).await;
    let cycle: Vec<Value> = (0..8).map(|node| link(node, (node + 1) % 8)).collect();
    assert_eq!(batch(&app, &id, cycle).await.status, StatusCode::OK);
    let before = accounted(&app).await;
    let cut = batch(&app, &id, vec![cut(2, 3)]).await;
    assert_eq!(cut.status, StatusCode::OK, "{:?}", cut.body);
    assert_eq!(cut.body["results"][0]["changed"], true);
    let after = accounted(&app).await;
    assert!(after > before, "{after} after a cut, {before} before");
    // Reconciled after the batch: nothing stays reserved.
    assert_eq!(metric(&app, "knotrel_memory_reserved_bytes").await, Some(0));
}

/// #159 (maintainer, 2026-12-03): two graphs growing concurrently on one
/// budget. Both batches are admitted under the same budget and finish; once
/// the total is published over the budget, growth on either graph is
/// refused as `memory_busy` (only the global budget binds) while reads and
/// batches that cannot grow are served.
#[tokio::test]
async fn two_graphs_growing_on_one_budget_then_growth_is_refused() {
    let app = server(|config| {
        config
            .with_memory_budget(640 * 1024)
            .unwrap()
            .with_tenant_memory_budget(64 * MIB)
            .unwrap()
            .with_graph_memory_budget(64 * MIB)
            .unwrap()
    });
    let first = create(&app, json!({})).await;
    let second = create(&app, json!({})).await;
    let mut refused = [false, false];
    let mut from = 0;
    for _ in 0..200 {
        let (a, b) = tokio::join!(
            batch(&app, &first, path_links(from, 1000)),
            batch(&app, &second, path_links(from, 1000)),
        );
        for (index, reply) in [a, b].into_iter().enumerate() {
            match reply.status {
                StatusCode::OK => {}
                _ => {
                    assert_eq!(reply.code(), "memory_busy", "{:?}", reply.body);
                    refused[index] = true;
                }
            }
        }
        if refused == [true, true] {
            break;
        }
        from += 1000;
    }
    assert_eq!(refused, [true, true], "both graphs reach the shared budget");
    // Every batch reserved its bound first: the total never passed the
    // budget.
    let total = accounted(&app).await;
    assert!(total <= 640 * 1024, "{total}");
    for id in [&first, &second] {
        assert_refused(&app, id, path_links(1_000_000, 1000), "memory_busy").await;
        // A compact-bfs cut cannot grow the graph: it is served.
        let cut = batch(&app, id, vec![cut(0, 1)]).await;
        assert_eq!(cut.status, StatusCode::OK, "{:?}", cut.body);
    }
    assert!(
        metric(&app, "knotrel_memory_refusals_total{code=\"memory_busy\"}")
            .await
            .unwrap()
            >= 4
    );
}

/// A graph over its own budget refuses growth as `memory_budget_exceeded`,
/// whatever the global budget; other graphs keep growing.
#[tokio::test]
async fn a_graph_budget_refuses_only_that_graphs_growth() {
    let app = server(|config| {
        config
            .with_memory_budget(64 * MIB)
            .unwrap()
            .with_graph_memory_budget(256 * 1024)
            .unwrap()
    });
    let small = create(&app, json!({})).await;
    let other = create(&app, json!({})).await;
    let from = grow_until_refused(&app, &small, "memory_budget_exceeded").await;
    assert_refused(
        &app,
        &small,
        path_links(from, 1000),
        "memory_budget_exceeded",
    )
    .await;
    assert_eq!(
        batch(&app, &other, path_links(0, 1000)).await.status,
        StatusCode::OK
    );
}

/// #159 (maintainer, 2026-12-03): no graph can be evicted. Every graph is
/// resident, so when a cut pushes the total over the budget the overshoot
/// stays: the operator sees accounted bytes above the budget and the
/// pressure gauge at 1, growing batches stay refused, and reads and
/// batches that cannot grow are served. No maximum or recovery time is
/// promised.
#[tokio::test]
async fn when_nothing_can_be_evicted_the_overshoot_stays_and_growth_is_refused() {
    const NODES: u64 = 2000;
    const BUDGET: u64 = 8 * MIB;
    let app = server(|config| {
        config
            .with_memory_budget(BUDGET)
            .unwrap()
            .with_tenant_memory_budget(64 * MIB)
            .unwrap()
            .with_graph_memory_budget(64 * MIB)
            .unwrap()
            .with_tenant_quotas(256, 64, 4)
            .unwrap()
    });
    // An hdt cycle: cutting it in the middle promotes about a thousand
    // tree edges, which no upfront bound covers.
    let id = create(&app, json!({"engine": "hdt"})).await;
    for from in (0..NODES - 1).step_by(1000) {
        let count = (NODES - 1 - from).min(1000);
        let built = batch(&app, &id, path_links(from, count)).await;
        assert_eq!(built.status, StatusCode::OK, "{:?}", built.body);
    }
    let closed = batch(&app, &id, vec![link(NODES - 1, 0)]).await;
    assert_eq!(closed.status, StatusCode::OK, "{:?}", closed.body);
    // Empty graphs fill the remaining room until a creation no longer fits:
    // less than one empty graph's bytes are left.
    let mut fillers = Vec::new();
    loop {
        let created = send(&app, "POST", "/v1/graphs", Some(json!({}))).await;
        if created.status != StatusCode::CREATED {
            assert_eq!(created.code(), "memory_busy", "{:?}", created.body);
            break;
        }
        fillers.push(created.body["id"].as_str().unwrap().to_owned());
        assert!(fillers.len() < 256, "the budget never filled");
    }
    let before = accounted(&app).await;
    assert!(before <= BUDGET);
    // Under the budget: the cut is admitted (an hdt cut reserves nothing
    // beforehand) and its promotions push the total over the budget.
    let cut_reply = batch(&app, &id, vec![cut(NODES / 2, NODES / 2 + 1)]).await;
    assert_eq!(cut_reply.status, StatusCode::OK, "{:?}", cut_reply.body);
    let over = accounted(&app).await;
    assert!(over > BUDGET, "{over} after the cut, {before} before");
    assert_eq!(metric(&app, "knotrel_memory_pressure").await, Some(1));
    // Over the budget: links and hdt cuts can grow and are refused, even a
    // cut with nothing to reserve; reads are served, on every graph.
    assert_refused(&app, &id, vec![link(NODES + 10, NODES + 11)], "memory_busy").await;
    assert_refused(&app, &id, vec![cut(10, 11)], "memory_busy").await;
    assert_refused(&app, &fillers[0], vec![link(1, 2)], "memory_busy").await;
    // The overshoot stays: every graph is resident, nothing can be evicted.
    assert_eq!(accounted(&app).await, over);
    assert_eq!(metric(&app, "knotrel_memory_pressure").await, Some(1));
    // Deleting graphs is one way the operator brings the total back.
    let deleted = send(&app, "DELETE", &format!("/v1/graphs/{id}"), None).await;
    assert!(deleted.status.is_success(), "{:?}", deleted.body);
    assert!(accounted(&app).await < before);
    assert_eq!(metric(&app, "knotrel_memory_pressure").await, Some(0));
    assert_eq!(
        batch(&app, &fillers[0], vec![link(1, 2)]).await.status,
        StatusCode::OK
    );
}

/// A creation that cannot reserve its bytes is refused before any change:
/// `graph_too_large` when the graph alone exceeds the budget.
#[tokio::test]
async fn a_creation_that_cannot_fit_is_refused_before_any_change() {
    let app = server(|config| config.with_memory_budget(1).unwrap());
    let refused = send(&app, "POST", "/v1/graphs", Some(json!({}))).await;
    assert_eq!(refused.status, StatusCode::CONFLICT, "{:?}", refused.body);
    assert_eq!(refused.code(), "graph_too_large");
    let listed = send(&app, "GET", "/v1/graphs", None).await;
    assert_eq!(listed.body["graphs"], json!([]));
    assert_eq!(
        metric(
            &app,
            "knotrel_memory_refusals_total{code=\"graph_too_large\"}"
        )
        .await,
        Some(1)
    );
}

/// A creation refused while only the global budget is full is
/// `memory_busy`, retryable once room is made.
#[tokio::test]
async fn a_creation_refused_by_the_global_budget_is_memory_busy() {
    let app = server(|config| {
        config
            .with_memory_budget(150 * 1024)
            .unwrap()
            .with_tenant_memory_budget(64 * MIB)
            .unwrap()
    });
    let id = create(&app, json!({})).await;
    let refused = send(&app, "POST", "/v1/graphs", Some(json!({}))).await;
    assert_eq!(
        refused.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{:?}",
        refused.body
    );
    assert_eq!(refused.code(), "memory_busy");
    assert_eq!(refused.headers["retry-after"], "1");
    let deleted = send(&app, "DELETE", &format!("/v1/graphs/{id}"), None).await;
    assert!(deleted.status.is_success());
    create(&app, json!({})).await;
}

/// The default graph's routes are budgeted too: it counts against the
/// global budget (it is exempt from tenant budgets).
#[tokio::test]
async fn the_default_graph_counts_against_the_global_budget() {
    let app = server(|config| {
        config
            .with_memory_budget(256 * 1024)
            .unwrap()
            .with_graph_memory_budget(64 * MIB)
            .unwrap()
    });
    let mut from = 0;
    let refused = loop {
        let reply = send(
            &app,
            "POST",
            "/v1/batch",
            Some(json!({ "operations": path_links(from, 1000) })),
        )
        .await;
        if reply.status != StatusCode::OK {
            break reply;
        }
        from += 1000;
        assert!(from < 1_000_000, "the global budget never bound");
    };
    assert_eq!(refused.code(), "memory_busy", "{:?}", refused.body);
    let read = send(&app, "POST", "/v1/operations", Some(connected(0, 1))).await;
    assert_eq!(read.status, StatusCode::OK);
}

/// A temporary data directory removed when dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "knotrel-server-memory-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A durable graph reserves its batches' growth inside the group commit; a
/// refusal is not logged and changes nothing.
#[tokio::test]
async fn a_durable_graph_refuses_growth_before_logging_it() {
    let dir = TempDir::new("durable");
    let app = server(|config| {
        config
            .with_memory_budget(64 * MIB)
            .unwrap()
            .with_graph_memory_budget(256 * 1024)
            .unwrap()
            .with_data_dir(&dir.0)
            .unwrap()
    });
    let id = create(&app, json!({"mode": "durable"})).await;
    let from = grow_until_refused(&app, &id, "memory_budget_exceeded").await;
    assert_refused(&app, &id, path_links(from, 1000), "memory_budget_exceeded").await;
}

/// Feeder imports and events reserve before they change anything: an
/// import whose graph alone exceeds the graph budget is `graph_too_large`,
/// and events whose growth has no room are `memory_budget_exceeded`; the
/// feeder's cursor is unchanged, so the same events can be sent again.
#[tokio::test]
async fn feeder_imports_and_events_reserve_before_changing_anything() {
    let app = server(|config| {
        config
            .with_mode(knotrel_server::ServerMode::SourceManaged)
            .with_memory_budget(64 * MIB)
            .unwrap()
            .with_graph_memory_budget(256 * 1024)
            .unwrap()
    });
    let id = create(&app, json!({"mode": "source_managed"})).await;
    let stats = send(&app, "GET", "/v1/stats", None).await;
    let instance = stats.headers["x-knotrel-instance-id"]
        .to_str()
        .unwrap()
        .to_owned();
    let feeder = |route: &'static str, mut body: Value| {
        let app = app.clone();
        let path = format!("/v1/graphs/{id}/feeder/{route}");
        let instance = instance.clone();
        body["instance_id"] = json!(instance);
        body["feeder_session_id"] = json!("feeder-1");
        body["feeder_epoch"] = json!(1);
        async move {
            let request = Request::builder()
                .method("POST")
                .uri(path)
                .header("content-type", "application/json")
                .header("x-knotrel-instance-id", instance)
                .body(Body::from(body.to_string()))
                .unwrap();
            let response = app.oneshot(request).await.unwrap();
            let status = response.status();
            let bytes = to_bytes(response.into_body(), 4 << 20).await.unwrap();
            (
                status,
                serde_json::from_slice::<Value>(&bytes).unwrap_or(Value::Null),
            )
        }
    };
    let (status, body) = feeder("session", json!({"lease_duration_ms": 30_000})).await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let import = |nodes: u64| {
        json!({"graph_id": id, "mode": "create_only", "source_id": "source-1",
               "source_epoch": "epoch-1", "source_position": "pos-10",
               "nodes": (0..nodes).map(|node| node.to_string()).collect::<Vec<_>>(),
               "edges": []})
    };
    let (status, body) = feeder("import", import(20_000)).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body:?}");
    assert_eq!(body["code"], "graph_too_large");
    let (status, body) = feeder("import", import(3)).await;
    assert_eq!(status, StatusCode::CREATED, "{body:?}");
    let events = json!({"graph_id": id, "generation": 1, "source_id": "source-1",
        "source_epoch": "epoch-1",
        "events": (1..=2000u64).map(|sequence| json!({
            "event_id": format!("e-{sequence}"), "delivery_sequence": sequence,
            "prev_delivery_sequence": sequence - 1,
            "source_position": format!("pos-{}", 10 + sequence),
            "prev_source_position": format!("pos-{}", 9 + sequence),
            "op": "link", "source": (10 + sequence).to_string(),
            "target": (11 + sequence).to_string()})).collect::<Vec<_>>()});
    let before = version(&app, &id).await;
    let (status, body) = feeder("events", events.clone()).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body:?}");
    assert_eq!(body["code"], "memory_budget_exceeded");
    assert_eq!(
        version(&app, &id).await,
        before,
        "refused events apply nothing"
    );
    let (status, body) = feeder("events", events).await;
    assert_eq!(body["code"], "memory_budget_exceeded", "{status} {body:?}");
    assert_eq!(
        metric(
            &app,
            "knotrel_memory_refusals_total{code=\"graph_too_large\"}"
        )
        .await,
        Some(1)
    );
}

/// A persisted creation reserves its bytes before the catalog changes, like
/// an in-memory one.
#[tokio::test]
async fn a_persisted_creation_that_cannot_fit_is_refused_before_the_catalog_changes() {
    let dir = TempDir::new("persisted-creation");
    let app = server(|config| {
        config
            .with_memory_budget(1)
            .unwrap()
            .with_data_dir(&dir.0)
            .unwrap()
    });
    let refused = send(&app, "POST", "/v1/graphs", Some(json!({"mode": "durable"}))).await;
    assert_eq!(refused.status, StatusCode::CONFLICT, "{:?}", refused.body);
    assert_eq!(refused.code(), "graph_too_large");
    let listed = send(&app, "GET", "/v1/graphs", None).await;
    assert_eq!(listed.body["graphs"], json!([]));
}
