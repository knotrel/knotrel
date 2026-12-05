//! Single-node contract of v1.4, kept by v1.5 with cluster mode off
//! (ADR 0024 decision 3, ADR 0032 decision 3, test plan on issue #161).
//!
//! The binary of v1.5 contains the cluster code. Without cluster mode it must
//! answer exactly as v1.4 did. These tests pin that behavior on the
//! configurations a single-node user runs, through the public router and,
//! once, through the published binary started with no etcd:
//!
//! - golden checks: the body of `GET /v1/info`, the status and code of every
//!   error condition a request can reach here, the 1.4 table of error codes
//!   in `docs/http-api.md` and `docs/openapi.yaml`, and the absence of any
//!   cluster field, header or code (checked on every response of this file);
//! - semantic checks: the format and opacity of graph IDs; the progression of
//!   `generation`, `state_version` and `applied_source_position`;
//!   `Idempotency-Key` retries on durable graphs applying at most once;
//!   `stale_instance_id` after a restart and the feeder resuming from its
//!   position.
//!
//! They complement the `public API` and `API compatibility` CI checks, which
//! compare the Rust API and `docs/openapi.yaml` with the previous release.
//! A "restart" is a router dropped and built again on the same data
//! directory. Functional checks only; no performance claim.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{HeaderMap, Request, StatusCode},
};
use knotrel_core::GraphLimits;
use knotrel_server::{ServerConfig, ServerMode, router_with_config};
use serde_json::{Value, json};
use tower::ServiceExt;

/// The `X-Knotrel-*` response headers of v1.4. A response of this file that
/// carries any other one fails, so a cluster header cannot appear unnoticed.
const RESPONSE_HEADERS_1_4: [&str; 6] = [
    "x-knotrel-generation",
    "x-knotrel-graph-id",
    "x-knotrel-instance-id",
    "x-knotrel-source-position",
    "x-knotrel-state-version",
    "x-knotrel-sync-status",
];

/// Codes, fields and header fragments that only cluster mode may produce
/// (ADR 0027 and the planned contract in `docs/http-api.md`).
const CLUSTER_CODES: [&str; 4] = [
    "graph_not_owned",
    "graph_moving",
    "graph_owner_unavailable",
    "commit_unconfirmed",
];
const CLUSTER_FIELDS: [&str; 4] = ["owner", "epoch", "cluster", "node"];
const CLUSTER_HEADER_FRAGMENTS: [&str; 4] = ["cluster", "owner", "epoch", "node"];

/// The error table of v1.4.0 (`docs/http-api.md`, "Error codes"): code and
/// statuses. Copied from the v1.4.0 tag and deliberately not generated, so a
/// change of a status or a removed code fails here.
const ERROR_TABLE_1_4: [(&str, &str); 77] = [
    ("authority_mismatch", "409"),
    ("backup_corrupt", "422"),
    ("backup_exists", "409"),
    ("backup_in_progress", "409"),
    ("backup_incomplete", "409"),
    ("backup_not_found", "404"),
    ("backup_unsupported", "409"),
    ("backup_unsupported_version", "409"),
    ("backups_disabled", "409"),
    ("barrier_not_reached", "409"),
    ("barrier_position_mismatch", "409"),
    ("busy", "503"),
    ("conflicting_duplicate", "409"),
    ("desynchronized", "503"),
    ("direct_mutation_disabled", "409"),
    ("durability_failed", "503"),
    ("edge_limit_exceeded", "422"),
    ("event_failed", "422"),
    ("fenced_feeder_session", "409"),
    ("forbidden", "403"),
    ("generation_exhausted", "409"),
    ("graph_already_initialized", "409"),
    ("graph_desynchronized", "409"),
    ("graph_id_taken", "409"),
    ("graph_load_failed", "503"),
    ("graph_not_found", "404"),
    ("graph_quota_exceeded", "409"),
    ("graph_too_large", "409"),
    ("graph_unavailable", "409"),
    ("graph_uninitialized", "409"),
    ("idempotency_key_reused", "422"),
    ("idempotency_window_full", "409"),
    ("import_in_progress", "503"),
    ("inspection_disabled", "409"),
    ("inspection_unsupported", "409"),
    ("invalid_batch_size", "422"),
    ("invalid_cursor", "422"),
    ("invalid_edge", "422"),
    ("invalid_graph_id", "400"),
    ("invalid_instance_id", "400"),
    ("invalid_lease_duration", "400"),
    ("invalid_node", "422"),
    ("invalid_request", "400, 413, 415, 422"),
    ("lease_expired", "409"),
    ("loading", "503"),
    ("memory_budget_exceeded", "409"),
    ("memory_busy", "503"),
    ("mode_conflict", "409"),
    ("node_limit_exceeded", "422"),
    ("nothing_to_back_up", "409"),
    ("out_of_order_sequence", "409"),
    ("payload_too_large", "413"),
    ("persistence_unavailable", "409"),
    ("precondition_failed", "412"),
    ("rate_limited", "429"),
    ("request_timeout", "503"),
    ("self_loop", "422"),
    ("sequence_exhausted", "409"),
    ("session_required", "409"),
    ("shutting_down", "503"),
    ("snapshot_failed", "503"),
    ("snapshot_in_progress", "409"),
    ("snapshots_disabled", "409"),
    ("source_epoch_mismatch", "409"),
    ("source_mismatch", "409"),
    ("source_predecessor_mismatch", "409"),
    ("stale_generation", "409"),
    ("stale_instance_id", "409"),
    ("superseded_barrier", "409"),
    ("too_many_connections", "503"),
    ("topology_lifecycle_disabled", "409"),
    ("unauthenticated", "401"),
    ("unavailable", "503"),
    ("uninitialized", "503"),
    ("unknown_edge", "404, 422"),
    ("unknown_node", "404, 422"),
    ("unverifiable_duplicate", "409"),
];

/// A well-formed graph ID that no test creates.
const NEVER: &str = "g_00000000-0000-4000-8000-000000000000";

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

/// A fresh, empty directory removed when dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "knotrel-single-node-contract-{name}-{}",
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

struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    body: Value,
}

impl Reply {
    fn code(&self) -> &str {
        self.body["code"].as_str().unwrap_or("")
    }

    fn header(&self, name: &str) -> &str {
        self.headers
            .get(name)
            .map_or("", |value| value.to_str().unwrap())
    }

    fn id(&self) -> String {
        self.body["id"].as_str().unwrap().to_owned()
    }

    /// Fails if the reply carries anything that only cluster mode may send.
    fn assert_no_cluster_surface(&self, context: &str) {
        for name in self.headers.keys() {
            let name = name.as_str();
            if name.starts_with("x-knotrel-") {
                assert!(
                    RESPONSE_HEADERS_1_4.contains(&name),
                    "{context}: header {name} is not a 1.4 response header"
                );
            }
            for fragment in CLUSTER_HEADER_FRAGMENTS {
                assert!(
                    !name.contains(fragment),
                    "{context}: header {name} looks like a cluster header"
                );
            }
        }
        assert!(
            !CLUSTER_CODES.contains(&self.code()),
            "{context}: cluster code {}",
            self.code()
        );
        if self.body.get("result").and_then(Value::as_str) == Some("error") {
            for field in CLUSTER_FIELDS {
                assert!(
                    self.body.get(field).is_none(),
                    "{context}: error body has the cluster field {field}: {}",
                    self.body
                );
            }
        }
    }
}

async fn send_raw(
    app: &Router,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    content_type: Option<&str>,
    body: Vec<u8>,
) -> Reply {
    let mut request = Request::builder().method(method).uri(path);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    if let Some(content_type) = content_type {
        request = request.header("content-type", content_type);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = to_bytes(response.into_body(), 4 << 20).await.unwrap();
    let reply = Reply {
        status,
        headers,
        body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    };
    reply.assert_no_cluster_surface(&format!("{method} {path}"));
    reply
}

async fn send(
    app: &Router,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<Value>,
) -> Reply {
    match body {
        Some(body) => {
            send_raw(
                app,
                method,
                path,
                headers,
                Some("application/json"),
                body.to_string().into_bytes(),
            )
            .await
        }
        None => send_raw(app, method, path, headers, None, Vec::new()).await,
    }
}

fn standalone() -> ServerConfig {
    ServerConfig::default()
}

fn on_disk(dir: &TempDir) -> ServerConfig {
    ServerConfig::default().with_data_dir(dir.path()).unwrap()
}

/// [`on_disk`] for a directory a dropped router used. Background jobs of
/// that router, such as an automatic checkpoint, keep the directory locked
/// until they finish, so opening it is retried for a while.
async fn reopen(dir: &TempDir) -> ServerConfig {
    let start = std::time::Instant::now();
    loop {
        match ServerConfig::default().with_data_dir(dir.path()) {
            Ok(config) => return config,
            Err(_) if start.elapsed() < Duration::from_secs(30) => {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            Err(error) => panic!("the data directory stayed unavailable: {error}"),
        }
    }
}

async fn create(app: &Router, body: Value) -> Reply {
    let created = send(app, "POST", "/v1/graphs", &[], Some(body)).await;
    assert_eq!(created.status, StatusCode::CREATED, "{:?}", created.body);
    created
}

/// The server instance, from the default graph's response metadata.
async fn instance_of(app: &Router) -> String {
    send(app, "GET", "/v1/stats", &[], None)
        .await
        .header("x-knotrel-instance-id")
        .to_owned()
}

/// Waits until graph `id` has left `loading`, and returns its stats.
async fn settled(app: &Router, id: &str) -> Reply {
    for _ in 0..500 {
        let graph = send(app, "GET", &format!("/v1/graphs/{id}"), &[], None).await;
        if graph.body["status"] == "active" {
            return send(app, "GET", &format!("/v1/graphs/{id}/stats"), &[], None).await;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("graph {id} is still loading");
}

/// A feeder of one created graph, with session `feeder-1` at epoch 1.
struct Feeder<'a> {
    app: &'a Router,
    id: String,
    instance: String,
}

impl Feeder<'_> {
    async fn post(&self, route: &str, mut body: Value) -> Reply {
        let fields = body.as_object_mut().unwrap();
        fields
            .entry("instance_id")
            .or_insert_with(|| json!(self.instance));
        fields.insert("feeder_session_id".into(), json!("feeder-1"));
        fields.insert("feeder_epoch".into(), json!(1));
        if route != "session" && route != "heartbeat" {
            fields.insert("graph_id".into(), json!(self.id));
        }
        send(
            self.app,
            "POST",
            &format!("/v1/graphs/{}/feeder/{route}", self.id),
            &[("x-knotrel-instance-id", self.instance.as_str())],
            Some(body),
        )
        .await
    }

    async fn session(&self) -> Reply {
        self.post("session", json!({"lease_duration_ms": 30_000}))
            .await
    }

    async fn import(&self, position: &str, nodes: &[&str]) -> Reply {
        self.post(
            "import",
            json!({"mode": "create_only", "source_id": "source-1", "source_epoch": "epoch-1",
                   "source_position": position, "nodes": nodes, "edges": []}),
        )
        .await
    }

    async fn event(
        &self,
        generation: u64,
        sequence: u64,
        positions: (&str, &str),
        op: Value,
    ) -> Reply {
        let mut event = op;
        let fields = event.as_object_mut().unwrap();
        fields.insert("event_id".into(), json!(format!("e-{sequence}")));
        fields.insert("delivery_sequence".into(), json!(sequence));
        fields.insert("prev_delivery_sequence".into(), json!(sequence - 1));
        fields.insert("prev_source_position".into(), json!(positions.0));
        fields.insert("source_position".into(), json!(positions.1));
        self.post(
            "events",
            json!({"generation": generation, "source_id": "source-1",
                   "source_epoch": "epoch-1", "events": [event]}),
        )
        .await
    }

    async fn barrier(&self, generation: u64, sequence: u64, position: &str) -> Reply {
        self.post(
            "barrier",
            json!({"generation": generation, "barrier_delivery_sequence": sequence,
                   "barrier_source_position": position}),
        )
        .await
    }
}

/// `true` for `g_` followed by a lowercase, hyphenated UUID v4.
fn is_graph_id(id: &str) -> bool {
    let Some(uuid) = id.strip_prefix("g_") else {
        return false;
    };
    let groups: Vec<&str> = uuid.split('-').collect();
    let lengths = groups.iter().map(|group| group.len()).collect::<Vec<_>>();
    let lower_hex = |group: &&str| {
        group
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    };
    lengths == [8, 4, 4, 4, 12]
        && groups.iter().all(lower_hex)
        && groups[2].starts_with('4')
        && groups[3].starts_with(['8', '9', 'a', 'b'])
}

// ---------------------------------------------------------------------------
// Golden checks
// ---------------------------------------------------------------------------

/// `srv-<pid>-<nanos>-<counter>`, the instance ID format of 1.4, each part
/// in lowercase hexadecimal.
fn assert_instance_id(id: &str) {
    let parts: Vec<&str> = id.split('-').collect();
    assert_eq!(parts.len(), 4, "{id}");
    assert_eq!(parts[0], "srv", "{id}");
    assert!(
        parts[1..].iter().all(|part| !part.is_empty()
            && part
                .bytes()
                .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))),
        "{id}"
    );
}

#[tokio::test]
async fn info_bodies_are_the_1_4_bodies() {
    let dir = TempDir::new("info");
    let pending = standalone().max_pending_jobs();

    let plain = send(
        &router_with_config(standalone()),
        "GET",
        "/v1/info",
        &[],
        None,
    )
    .await;
    assert_eq!(plain.status, StatusCode::OK);
    assert_eq!(
        plain.body,
        json!({"engine": "compact-bfs", "experimental": false, "max_pending_jobs": pending,
               "max_body_bytes": 1_048_576, "max_batch_operations": 1024,
               "max_nodes": 100_000, "max_edges": 500_000}),
    );

    // A data directory alone changes nothing in the body.
    let app = router_with_config(on_disk(&dir));
    assert_eq!(
        send(&app, "GET", "/v1/info", &[], None).await.body,
        plain.body
    );
    drop(app);

    let limited = standalone()
        .with_graph_limits(GraphLimits {
            max_nodes: Some(10),
            max_edges: Some(20),
        })
        .with_inspection(true)
        .with_topology_lifecycle(true)
        .unwrap();
    let body = send(&router_with_config(limited), "GET", "/v1/info", &[], None)
        .await
        .body;
    assert_eq!(
        body,
        json!({"engine": "compact-bfs", "experimental": false, "max_pending_jobs": pending,
               "max_body_bytes": 1_048_576, "max_batch_operations": 1024,
               "max_nodes": 10, "max_edges": 20, "topology_lifecycle": true,
               "inspection": true}),
    );

    let managed = standalone().with_mode(ServerMode::SourceManaged);
    let reserved = managed.feeder_reserved_jobs();
    let mut body = send(&router_with_config(managed), "GET", "/v1/info", &[], None)
        .await
        .body;
    assert_instance_id(body["instance_id"].as_str().unwrap());
    body["instance_id"] = json!("srv-*");
    assert_eq!(
        body,
        json!({"engine": "compact-bfs", "experimental": false, "max_pending_jobs": pending,
               "max_body_bytes": 1_048_576, "max_batch_operations": 1024,
               "max_nodes": 100_000, "max_edges": 500_000, "mode": "source_managed",
               "instance_id": "srv-*", "feeder_reserved_jobs": reserved,
               "persistence": "none"}),
    );

    let durable_dir = TempDir::new("info-durable");
    let durable = standalone()
        .with_durable_default_graph()
        .unwrap()
        .with_data_dir(durable_dir.path())
        .unwrap();
    let body = send(&router_with_config(durable), "GET", "/v1/info", &[], None)
        .await
        .body;
    assert_eq!(
        body,
        json!({"engine": "compact-bfs", "experimental": false, "max_pending_jobs": pending,
               "max_body_bytes": 1_048_576, "max_batch_operations": 1024,
               "max_nodes": 100_000, "max_edges": 500_000, "persistence": "wal",
               "authority": "knotrel"}),
    );
}

/// The 1.4 error table, as documented in `docs/http-api.md` and in the
/// `ErrorCode` schema of `docs/openapi.yaml`: every code is still there with
/// the same statuses, and no cluster code is documented as implemented
/// outside the planned cluster section.
#[test]
fn the_documented_error_table_keeps_every_1_4_code_and_status() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    // A Windows checkout may convert line endings.
    let read = |path: &str| {
        std::fs::read_to_string(root.join(path))
            .unwrap()
            .replace("\r\n", "\n")
    };
    let markdown = read("docs/http-api.md");
    let section = markdown
        .split("\n## Error codes\n")
        .nth(1)
        .and_then(|rest| rest.split("\n## ").next())
        .expect("the Error codes section");
    let openapi = read("docs/openapi.yaml");
    let schema = openapi
        .split("\n    ErrorCode:\n")
        .nth(1)
        .and_then(|rest| rest.split("\n      enum:\n").next())
        .expect("the ErrorCode schema");

    for (source, table) in [("http-api.md", section), ("openapi.yaml", schema)] {
        let rows: BTreeMap<&str, &str> = table
            .lines()
            .map(str::trim)
            .filter_map(|line| line.strip_prefix("| `"))
            .filter_map(|line| {
                let (code, rest) = line.split_once("` | ")?;
                let (statuses, _) = rest.split_once(" |")?;
                Some((code, statuses))
            })
            .collect();
        for (code, statuses) in ERROR_TABLE_1_4 {
            assert_eq!(
                rows.get(code).copied(),
                Some(statuses),
                "{source}: the 1.4 code {code} must keep the statuses {statuses}"
            );
        }
        for code in CLUSTER_CODES {
            assert!(
                !rows.contains_key(code),
                "{source}: the cluster code {code} entered the table; check that it is \
                 produced only in cluster mode and extend this test"
            );
        }
    }
}

/// Status, code and body shape of every error condition reachable on a
/// single node without faults, timing or budgets. Each answer is the 1.4
/// answer, and none carries a cluster surface (checked by `send`).
#[tokio::test]
async fn error_answers_are_the_1_4_answers() {
    let dir = TempDir::new("errors");
    let app = router_with_config(on_disk(&dir));
    let durable = create(&app, json!({"mode": "durable"})).await.id();
    let managed = create(&app, json!({"mode": "source_managed"})).await.id();
    let plain = create(&app, json!({})).await.id();
    let instance = instance_of(&app).await;
    let instance_header = [("x-knotrel-instance-id", instance.as_str())];
    let link =
        |source: &str, target: &str| json!({"op": "link", "source": source, "target": target});

    let mut cases: Vec<(&str, Reply, StatusCode, &str)> = Vec::new();
    // Routing: unknown paths and wrong methods carry no body.
    let unknown = send(&app, "GET", "/v1/nothing", &[], None).await;
    assert_eq!(unknown.status, StatusCode::NOT_FOUND);
    assert_eq!(unknown.body, Value::Null);
    let wrong = send(&app, "DELETE", "/v1/info", &[], None).await;
    assert_eq!(wrong.status, StatusCode::METHOD_NOT_ALLOWED);
    assert!(!wrong.header("allow").is_empty());
    assert_eq!(wrong.body, Value::Null);

    // Request validation.
    let malformed = send_raw(
        &app,
        "POST",
        "/v1/operations",
        &[],
        Some("application/json"),
        b"{".to_vec(),
    )
    .await;
    cases.push((
        "malformed JSON",
        malformed,
        StatusCode::BAD_REQUEST,
        "invalid_request",
    ));
    let large = send_raw(
        &app,
        "POST",
        "/v1/operations",
        &[],
        Some("application/json"),
        vec![b' '; 1024 * 1024 + 1],
    )
    .await;
    cases.push((
        "body over 1 MiB",
        large,
        StatusCode::PAYLOAD_TOO_LARGE,
        "invalid_request",
    ));
    let typed = send_raw(
        &app,
        "POST",
        "/v1/operations",
        &[],
        Some("text/plain"),
        b"{}".to_vec(),
    )
    .await;
    cases.push((
        "wrong content type",
        typed,
        StatusCode::UNSUPPORTED_MEDIA_TYPE,
        "invalid_request",
    ));
    let shape = send(
        &app,
        "POST",
        "/v1/operations",
        &[],
        Some(json!({"op": "fly"})),
    )
    .await;
    cases.push((
        "unknown operation",
        shape,
        StatusCode::UNPROCESSABLE_ENTITY,
        "invalid_request",
    ));
    let empty = send(
        &app,
        "POST",
        "/v1/batch",
        &[],
        Some(json!({"operations": []})),
    )
    .await;
    cases.push((
        "empty batch",
        empty,
        StatusCode::UNPROCESSABLE_ENTITY,
        "invalid_batch_size",
    ));

    // Graph domain.
    let query = json!({"op": "connected", "source": "1", "target": "2"});
    let unknown_node = send(&app, "POST", "/v1/operations", &[], Some(query)).await;
    cases.push((
        "unknown query node",
        unknown_node,
        StatusCode::NOT_FOUND,
        "unknown_node",
    ));
    let self_loop = send(&app, "POST", "/v1/operations", &[], Some(link("1", "1"))).await;
    cases.push((
        "self loop",
        self_loop,
        StatusCode::UNPROCESSABLE_ENTITY,
        "self_loop",
    ));
    let lifecycle = json!({"op": "set_node_active", "node": "1", "active": false});
    let lifecycle = send(&app, "POST", "/v1/operations", &[], Some(lifecycle)).await;
    cases.push((
        "lifecycle without support",
        lifecycle,
        StatusCode::CONFLICT,
        "topology_lifecycle_disabled",
    ));
    let inspection = send(&app, "GET", "/v1/nodes", &[], None).await;
    cases.push((
        "inspection off",
        inspection,
        StatusCode::CONFLICT,
        "inspection_disabled",
    ));
    let snapshot = send(&app, "POST", "/v1/snapshots", &[], None).await;
    cases.push((
        "default snapshots off",
        snapshot,
        StatusCode::CONFLICT,
        "snapshots_disabled",
    ));
    let backups = send(&app, "GET", "/v1/backups", &[], None).await;
    cases.push((
        "backups off",
        backups,
        StatusCode::CONFLICT,
        "backups_disabled",
    ));

    // Graph resources.
    for path in [
        format!("/v1/graphs/{NEVER}"),
        "/v1/graphs/not-an-id".to_owned(),
        "/v1/graphs/default/stats".to_owned(),
        format!("/v1/graphs/{}/stats", durable.to_uppercase()),
    ] {
        let missing = send(&app, "GET", &path, &[], None).await;
        assert_eq!(missing.status, StatusCode::NOT_FOUND, "{path}");
        assert_eq!(missing.code(), "graph_not_found", "{path}");
    }
    let cursor = send(&app, "GET", "/v1/graphs?after=x", &[], None).await;
    cases.push((
        "malformed cursor",
        cursor,
        StatusCode::UNPROCESSABLE_ENTITY,
        "invalid_cursor",
    ));
    let precondition = send(
        &app,
        "PATCH",
        &format!("/v1/graphs/{plain}"),
        &[("if-match", "\"9\"")],
        Some(json!({"name": "x"})),
    )
    .await;
    cases.push((
        "stale If-Match",
        precondition,
        StatusCode::PRECONDITION_FAILED,
        "precondition_failed",
    ));
    let wal = json!({"mode": "durable", "persistence": "snapshot"});
    let wal = send(&app, "POST", "/v1/graphs", &[], Some(wal)).await;
    cases.push((
        "durable without wal",
        wal,
        StatusCode::UNPROCESSABLE_ENTITY,
        "invalid_request",
    ));
    let memory = router_with_config(standalone());
    let unpersisted = send(
        &memory,
        "POST",
        "/v1/graphs",
        &[],
        Some(json!({"mode": "durable"})),
    )
    .await;
    cases.push((
        "durable without a data directory",
        unpersisted,
        StatusCode::CONFLICT,
        "persistence_unavailable",
    ));

    // Per-graph data routes.
    let direct = send(
        &app,
        "POST",
        &format!("/v1/graphs/{managed}/operations"),
        &[],
        Some(link("1", "2")),
    )
    .await;
    cases.push((
        "mutation of a source-managed graph",
        direct,
        StatusCode::CONFLICT,
        "direct_mutation_disabled",
    ));
    let query = json!({"op": "connected", "source": "1", "target": "2"});
    let uninitialized = send(
        &app,
        "POST",
        &format!("/v1/graphs/{managed}/operations"),
        &[],
        Some(query),
    )
    .await;
    cases.push((
        "query before a baseline",
        uninitialized,
        StatusCode::SERVICE_UNAVAILABLE,
        "uninitialized",
    ));
    let first = send(
        &app,
        "POST",
        &format!("/v1/graphs/{durable}/operations"),
        &[("idempotency-key", "k")],
        Some(json!({"op": "add_node", "node": "1"})),
    )
    .await;
    assert_eq!(first.status, StatusCode::OK);
    let reused = send(
        &app,
        "POST",
        &format!("/v1/graphs/{durable}/operations"),
        &[("idempotency-key", "k")],
        Some(json!({"op": "add_node", "node": "2"})),
    )
    .await;
    cases.push((
        "reused key",
        reused,
        StatusCode::UNPROCESSABLE_ENTITY,
        "idempotency_key_reused",
    ));
    let disabled = send(
        &app,
        "POST",
        &format!("/v1/graphs/{plain}/snapshots"),
        &[],
        None,
    )
    .await;
    cases.push((
        "snapshot of a standalone graph",
        disabled,
        StatusCode::CONFLICT,
        "snapshots_disabled",
    ));
    let blank = send(
        &app,
        "POST",
        &format!("/v1/graphs/{managed}/snapshots"),
        &[],
        None,
    )
    .await;
    cases.push((
        "snapshot before a baseline",
        blank,
        StatusCode::CONFLICT,
        "graph_uninitialized",
    ));

    // Feeder routes.
    let session = json!({"instance_id": instance, "feeder_session_id": "f", "feeder_epoch": 1,
                         "lease_duration_ms": 30_000});
    let no_header = send(
        &app,
        "POST",
        &format!("/v1/graphs/{managed}/feeder/session"),
        &[],
        Some(session.clone()),
    )
    .await;
    cases.push((
        "missing instance header",
        no_header,
        StatusCode::BAD_REQUEST,
        "invalid_instance_id",
    ));
    let stale_body = json!({"instance_id": "srv-1-1-1", "feeder_session_id": "f", "feeder_epoch": 1,
                            "lease_duration_ms": 30_000});
    let stale = send(
        &app,
        "POST",
        &format!("/v1/graphs/{managed}/feeder/session"),
        &[("x-knotrel-instance-id", "srv-1-1-1")],
        Some(stale_body),
    )
    .await;
    cases.push((
        "instance of another process",
        stale,
        StatusCode::CONFLICT,
        "stale_instance_id",
    ));
    let mut short = session.clone();
    short["lease_duration_ms"] = json!(10);
    let short = send(
        &app,
        "POST",
        &format!("/v1/graphs/{managed}/feeder/session"),
        &instance_header,
        Some(short),
    )
    .await;
    cases.push((
        "lease out of range",
        short,
        StatusCode::BAD_REQUEST,
        "invalid_lease_duration",
    ));
    let standalone_feeder = send(
        &app,
        "POST",
        &format!("/v1/graphs/{plain}/feeder/session"),
        &instance_header,
        Some(session.clone()),
    )
    .await;
    cases.push((
        "feeder of a standalone graph",
        standalone_feeder,
        StatusCode::CONFLICT,
        "mode_conflict",
    ));
    let durable_feeder = send(
        &app,
        "POST",
        &format!("/v1/graphs/{durable}/feeder/session"),
        &instance_header,
        Some(session.clone()),
    )
    .await;
    cases.push((
        "feeder of a durable graph",
        durable_feeder,
        StatusCode::CONFLICT,
        "authority_mismatch",
    ));
    let heartbeat = json!({"instance_id": instance, "feeder_session_id": "f", "feeder_epoch": 1});
    let unregistered = send(
        &app,
        "POST",
        &format!("/v1/graphs/{managed}/feeder/heartbeat"),
        &instance_header,
        Some(heartbeat),
    )
    .await;
    cases.push((
        "heartbeat without a session",
        unregistered,
        StatusCode::CONFLICT,
        "session_required",
    ));
    let barrier = json!({"instance_id": instance, "graph_id": "default", "feeder_session_id": "f",
                         "feeder_epoch": 1, "generation": 1, "barrier_delivery_sequence": 0});
    let other_graph = send(
        &app,
        "POST",
        &format!("/v1/graphs/{managed}/feeder/barrier"),
        &instance_header,
        Some(barrier),
    )
    .await;
    cases.push((
        "body names another graph",
        other_graph,
        StatusCode::BAD_REQUEST,
        "invalid_graph_id",
    ));
    let default_feeder = send(
        &app,
        "POST",
        "/v1/feeder/session",
        &instance_header,
        Some(session),
    )
    .await;
    cases.push((
        "default feeder in standalone mode",
        default_feeder,
        StatusCode::CONFLICT,
        "mode_conflict",
    ));

    // Limits.
    let small = router_with_config(standalone().with_graph_limits(GraphLimits {
        max_nodes: Some(1),
        max_edges: Some(0),
    }));
    let nodes =
        json!({"operations": [{"op": "add_node", "node": "1"}, {"op": "add_node", "node": "2"}]});
    let batch = send(&small, "POST", "/v1/batch", &[], Some(nodes)).await;
    assert_eq!(batch.status, StatusCode::OK);
    assert_eq!(
        batch.body["results"][1]["code"], "node_limit_exceeded",
        "{}",
        batch.body
    );
    let over = send(
        &small,
        "POST",
        "/v1/operations",
        &[],
        Some(json!({"op": "add_node", "node": "3"})),
    )
    .await;
    cases.push((
        "node limit",
        over,
        StatusCode::UNPROCESSABLE_ENTITY,
        "node_limit_exceeded",
    ));

    for (what, reply, status, code) in cases {
        assert_eq!(reply.status, status, "{what}: {}", reply.body);
        assert_eq!(reply.code(), code, "{what}: {}", reply.body);
        assert_eq!(reply.body["result"], "error", "{what}");
        assert!(reply.body["message"].is_string(), "{what}");
        let mut keys: Vec<&str> = reply
            .body
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        keys.sort_unstable();
        assert_eq!(
            keys,
            ["code", "message", "result"],
            "{what}: {}",
            reply.body
        );
    }
}

// ---------------------------------------------------------------------------
// Semantic checks
// ---------------------------------------------------------------------------

/// Graph IDs are `g_` plus a lowercase UUID v4, unique, stable across a
/// restart, and opaque: every malformed, unknown or differently spelled ID
/// answers the same 404, and listing orders by the ID text only.
#[tokio::test]
async fn graph_ids_keep_their_format_and_opacity() {
    let dir = TempDir::new("ids");
    let app = router_with_config(on_disk(&dir));
    let mut ids = Vec::new();
    for body in [
        json!({"mode": "durable"}),
        json!({"mode": "source_managed"}),
        json!({"mode": "source_managed", "persistence": "none"}),
        json!({}),
    ] {
        let created = create(&app, body).await;
        let id = created.id();
        assert!(is_graph_id(&id), "{id}");
        assert_eq!(created.header("location"), format!("/v1/graphs/{id}"));
        ids.push(id);
    }
    let unique: std::collections::BTreeSet<&String> = ids.iter().collect();
    assert_eq!(unique.len(), ids.len());

    let listed = send(&app, "GET", "/v1/graphs", &[], None).await;
    let listed: Vec<&str> = listed.body["graphs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|graph| graph["id"].as_str().unwrap())
        .collect();
    let mut sorted = ids.iter().map(String::as_str).collect::<Vec<_>>();
    sorted.sort_unstable();
    assert_eq!(listed, sorted);

    // Data responses name the graph by the same ID.
    let stats = send(
        &app,
        "GET",
        &format!("/v1/graphs/{}/stats", ids[0]),
        &[],
        None,
    )
    .await;
    assert_eq!(stats.header("x-knotrel-graph-id"), ids[0]);
    let default = send(&app, "GET", "/v1/stats", &[], None).await;
    assert_eq!(default.header("x-knotrel-graph-id"), "default");

    let reference = send(&app, "GET", &format!("/v1/graphs/{NEVER}"), &[], None).await;
    let mut variants = vec![
        ids[0].to_uppercase(),
        ids[0].replacen("g_", "G_", 1),
        ids[0].replace('-', ""),
        format!("{}0", ids[0]),
        ids[0].trim_start_matches("g_").to_owned(),
        "default".to_owned(),
        "g_".to_owned(),
    ];
    variants.push(format!("{}%20", ids[0]));
    for variant in variants {
        let reply = send(&app, "GET", &format!("/v1/graphs/{variant}"), &[], None).await;
        assert_eq!(reply.status, StatusCode::NOT_FOUND, "{variant}");
        assert_eq!(reply.body, reference.body, "{variant}");
    }
    drop(app);

    // The persisted graphs come back under the same IDs; the standalone one
    // is gone, as in 1.4.
    let app = router_with_config(reopen(&dir).await);
    for id in &ids[..3] {
        let read = send(&app, "GET", &format!("/v1/graphs/{id}"), &[], None).await;
        assert_eq!(read.status, StatusCode::OK, "{id}");
        assert_eq!(read.body["id"], json!(id));
    }
    let gone = send(&app, "GET", &format!("/v1/graphs/{}", ids[3]), &[], None).await;
    assert_eq!(gone.status, StatusCode::NOT_FOUND);
}

/// `state_version` starts at 0, advances once per effective change (a batch
/// once per effective operation) and never for a no-op, a query or a refusal.
/// It is a decimal string, mirrored in `X-Knotrel-State-Version` and the
/// `ETag`. A durable graph keeps it across a restart.
#[tokio::test]
async fn state_version_progresses_as_in_1_4() {
    let dir = TempDir::new("state-version");
    let app = router_with_config(on_disk(&dir));
    let id = create(&app, json!({"mode": "durable"})).await.id();
    let base = format!("/v1/graphs/{id}");
    let operations = format!("{base}/operations");

    for (path, stats) in [
        ("/v1/operations", "/v1/stats".to_owned()),
        (operations.as_str(), format!("{base}/stats")),
    ] {
        let version = || async {
            let reply = send(&app, "GET", &stats, &[], None).await;
            let version = reply.body["state_version"].as_str().unwrap().to_owned();
            assert_eq!(reply.header("x-knotrel-state-version"), version);
            assert_eq!(reply.header("etag"), format!("\"0.{version}.\""));
            version
        };
        assert_eq!(version().await, "0", "{path}");
        let add = send(
            &app,
            "POST",
            path,
            &[],
            Some(json!({"op": "add_node", "node": "1"})),
        )
        .await;
        assert_eq!(add.body, json!({"result": "changed", "changed": true}));
        assert_eq!(add.header("x-knotrel-state-version"), "1");
        let again = send(
            &app,
            "POST",
            path,
            &[],
            Some(json!({"op": "add_node", "node": "1"})),
        )
        .await;
        assert_eq!(again.body, json!({"result": "changed", "changed": false}));
        assert_eq!(version().await, "1", "{path}: a duplicate is no change");
        let link = json!({"op": "link", "source": "1", "target": "2"});
        let linked = send(&app, "POST", path, &[], Some(link)).await;
        assert_eq!(linked.body["changed"], true, "{path}");
        assert_eq!(
            version().await,
            "2",
            "{path}: a link creating a node counts once"
        );
        let cut = json!({"op": "cut", "source": "1", "target": "3"});
        send(&app, "POST", path, &[], Some(cut)).await;
        let query = json!({"op": "connected", "source": "1", "target": "2"});
        let connected = send(&app, "POST", path, &[], Some(query)).await;
        assert_eq!(
            connected.body,
            json!({"result": "connected", "connected": true})
        );
        let refused = send(
            &app,
            "POST",
            path,
            &[],
            Some(json!({"op": "link", "source": "1", "target": "1"})),
        )
        .await;
        assert_eq!(refused.status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            version().await,
            "2",
            "{path}: cuts of missing edges, queries and refusals"
        );

        let batch_path = path.replace("operations", "batch");
        let batch = json!({"operations": [
            {"op": "add_node", "node": "3"}, {"op": "add_node", "node": "3"},
            {"op": "link", "source": "2", "target": "3"}, {"op": "link", "source": "3", "target": "3"},
            {"op": "connected", "source": "1", "target": "3"}]});
        let batch = send(&app, "POST", &batch_path, &[], Some(batch)).await;
        assert_eq!(batch.status, StatusCode::OK, "{}", batch.body);
        assert_eq!(batch.header("x-knotrel-state-version"), "4");
        assert_eq!(
            version().await,
            "4",
            "{path}: one per effective batch operation"
        );
    }
    drop(app);

    // The durable graph keeps its version and content across a restart; the
    // in-memory default graph starts again at 0.
    let app = router_with_config(reopen(&dir).await);
    let stats = send(&app, "GET", &format!("{base}/stats"), &[], None).await;
    assert_eq!(stats.body["state_version"], "4", "{}", stats.body);
    assert_eq!(stats.body["node_count"], 3);
    let default = send(&app, "GET", "/v1/stats", &[], None).await;
    assert_eq!(default.body["state_version"], "0");
}

/// A retried `Idempotency-Key` on a durable graph returns the original
/// outcome and applies nothing, also across a restart and when the retries
/// race; a query-only request ignores the key.
#[tokio::test]
async fn idempotency_key_retries_on_durable_graphs_apply_at_most_once() {
    let dir = TempDir::new("idempotency");
    let app = router_with_config(on_disk(&dir));
    let id = create(&app, json!({"mode": "durable"})).await.id();
    let batch = format!("/v1/graphs/{id}/batch");
    let stats = format!("/v1/graphs/{id}/stats");
    let version = |app: Router| {
        let stats = stats.clone();
        async move {
            send(&app, "GET", &stats, &[], None).await.body["state_version"]
                .as_str()
                .unwrap()
                .to_owned()
        }
    };
    let write = json!({"operations": [
        {"op": "add_node", "node": "1"}, {"op": "link", "source": "1", "target": "2"}]});
    let key = [("idempotency-key", "write-1")];

    let first = send(&app, "POST", &batch, &key, Some(write.clone())).await;
    assert_eq!(first.status, StatusCode::OK, "{}", first.body);
    assert_eq!(version(app.clone()).await, "2");

    // Retries race each other: none applies again.
    let (a, b, c) = tokio::join!(
        send(&app, "POST", &batch, &key, Some(write.clone())),
        send(&app, "POST", &batch, &key, Some(write.clone())),
        send(&app, "POST", &batch, &key, Some(write.clone())),
    );
    for retry in [&a, &b, &c] {
        assert_eq!(retry.status, StatusCode::OK);
        assert_eq!(retry.body, first.body);
    }
    assert_eq!(version(app.clone()).await, "2");

    // A new key racing with itself applies once.
    let cut = json!({"operations": [{"op": "cut", "source": "1", "target": "2"}]});
    let key2 = [("idempotency-key", "write-2")];
    let (x, y) = tokio::join!(
        send(&app, "POST", &batch, &key2, Some(cut.clone())),
        send(&app, "POST", &batch, &key2, Some(cut.clone())),
    );
    assert_eq!(x.body, y.body);
    assert_eq!(x.body["results"][0]["changed"], true, "{}", x.body);
    assert_eq!(version(app.clone()).await, "3");

    // A query-only request ignores the key, even one already committed.
    let query = json!({"operations": [{"op": "connected", "source": "1", "target": "2"}]});
    let read = send(&app, "POST", &batch, &key, Some(query)).await;
    assert_eq!(read.status, StatusCode::OK, "{}", read.body);
    assert_eq!(read.body["results"][0]["connected"], false);
    drop(app);

    // After a restart: same outcome, nothing applied; a different request
    // under a committed key is refused.
    let app = router_with_config(reopen(&dir).await);
    let replayed = send(&app, "POST", &batch, &key, Some(write.clone())).await;
    assert_eq!(replayed.status, StatusCode::OK);
    assert_eq!(replayed.body, first.body);
    assert_eq!(version(app.clone()).await, "3");
    let reused = send(&app, "POST", &batch, &key2, Some(write)).await;
    assert_eq!(reused.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(reused.code(), "idempotency_key_reused");
    assert_eq!(version(app.clone()).await, "3");

    // Malformed keys are refused before anything is applied.
    for bad in ["", &"k".repeat(65), "caf\u{e9}"] {
        let request = Request::builder()
            .method("POST")
            .uri(&batch)
            .header("content-type", "application/json")
            .header(
                "idempotency-key",
                axum::http::HeaderValue::from_bytes(bad.as_bytes()).unwrap(),
            )
            .body(Body::from(
                json!({"operations": [{"op": "add_node", "node": "9"}]}).to_string(),
            ))
            .unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        assert_eq!(
            response.status(),
            StatusCode::UNPROCESSABLE_ENTITY,
            "{bad:?}"
        );
    }
    assert_eq!(version(app).await, "3");
}

/// `generation`, `state_version` and `applied_source_position` of a
/// source-managed graph through import, events, a no-op event and a
/// replacement; then, after a restart from its snapshot, the old instance
/// answers `stale_instance_id` and the feeder resumes from the restored
/// position with the same cursors, reaching `ready` at its barrier.
#[tokio::test]
async fn feeder_cursors_progress_and_resume_after_a_restart() {
    let dir = TempDir::new("feeder");
    let app = router_with_config(on_disk(&dir));
    let id = create(&app, json!({"mode": "source_managed"})).await.id();
    let feeder = Feeder {
        app: &app,
        id: id.clone(),
        instance: instance_of(&app).await,
    };
    let cursors = |reply: &Reply| {
        (
            reply.header("x-knotrel-generation").to_owned(),
            reply.header("x-knotrel-state-version").to_owned(),
            reply.header("x-knotrel-source-position").to_owned(),
        )
    };
    let owned = |g: &str, v: &str, p: &str| (g.to_owned(), v.to_owned(), p.to_owned());

    let session = feeder.session().await;
    assert_eq!(session.status, StatusCode::OK, "{}", session.body);
    assert_eq!(session.body["generation"], 0);
    assert_eq!(session.body["applied_source_position"], Value::Null);
    assert_eq!(session.body["status"], "uninitialized");

    let import = feeder.import("pos/10", &["1", "2", "3"]).await;
    assert_eq!(import.status, StatusCode::CREATED, "{}", import.body);
    assert_eq!(cursors(&import), owned("1", "0", "pos%2F10"));
    assert_eq!(import.header("etag"), "\"1.0.pos%2F10\"");
    assert_eq!(import.header("x-knotrel-sync-status"), "catching_up");

    let linked = feeder
        .event(
            1,
            1,
            ("pos/10", "pos/11"),
            json!({"op": "link", "source": "1", "target": "2"}),
        )
        .await;
    assert_eq!(linked.status, StatusCode::OK, "{}", linked.body);
    assert_eq!(linked.body["generation"], 1);
    assert_eq!(linked.body["applied_delivery_sequence"], 1);
    assert_eq!(linked.body["applied_source_position"], "pos/11");
    assert_eq!(linked.body["state_version"], "1");
    // A no-op event moves the position and the sequence, not the version.
    let again = feeder
        .event(
            1,
            2,
            ("pos/11", "pos/12"),
            json!({"op": "link", "source": "1", "target": "2"}),
        )
        .await;
    assert_eq!(again.status, StatusCode::OK, "{}", again.body);
    assert_eq!(again.body["applied_delivery_sequence"], 2);
    assert_eq!(again.body["applied_source_position"], "pos/12");
    assert_eq!(again.body["state_version"], "1");
    let stats = send(&app, "GET", &format!("/v1/graphs/{id}/stats"), &[], None).await;
    assert_eq!(stats.body["generation"], 1);
    assert_eq!(stats.body["state_version"], "1");
    assert_eq!(stats.body["source_position"], "pos/12");
    assert_eq!(stats.body["applied_delivery_sequence"], 2);
    assert_eq!(cursors(&stats), owned("1", "1", "pos%2F12"));

    let barrier = feeder.barrier(1, 2, "pos/12").await;
    assert_eq!(barrier.status, StatusCode::OK, "{}", barrier.body);
    assert_eq!(barrier.body["status"], "ready");

    let taken = send(
        &app,
        "POST",
        &format!("/v1/graphs/{id}/snapshots"),
        &[],
        None,
    )
    .await;
    assert_eq!(taken.status, StatusCode::OK, "{}", taken.body);
    let old_instance = feeder.instance.clone();
    drop(feeder);
    drop(app);

    // Restart: the snapshot is restored with its generation and source
    // position; the state version and the delivery sequence start again at
    // 0, as on every publication of a graph image. The graph is not ready before the
    // feeder's barrier.
    let app = router_with_config(reopen(&dir).await);
    let stats = settled(&app, &id).await;
    assert_eq!(stats.body["generation"], 1, "{}", stats.body);
    assert_eq!(stats.body["state_version"], "0");
    assert_eq!(stats.body["source_position"], "pos/12");
    assert_eq!(stats.body["applied_delivery_sequence"], 0);
    assert_ne!(stats.body["sync_status"], "ready");
    assert_eq!(
        stats.body["restored_snapshot"]["snapshot_id"],
        taken.body["snapshot_id"]
    );

    let stale = Feeder {
        app: &app,
        id: id.clone(),
        instance: old_instance.clone(),
    };
    let refused = stale.session().await;
    assert_eq!(refused.status, StatusCode::CONFLICT);
    assert_eq!(refused.code(), "stale_instance_id");
    let instance = instance_of(&app).await;
    assert_ne!(instance, old_instance);

    let feeder = Feeder {
        app: &app,
        id: id.clone(),
        instance,
    };
    let session = feeder.session().await;
    assert_eq!(session.status, StatusCode::OK, "{}", session.body);
    assert_eq!(session.body["generation"], 1);
    assert_eq!(session.body["applied_delivery_sequence"], 0);
    assert_eq!(session.body["applied_source_position"], "pos/12");
    let resumed = feeder
        .event(
            1,
            1,
            ("pos/12", "pos/13"),
            json!({"op": "link", "source": "2", "target": "3"}),
        )
        .await;
    assert_eq!(resumed.status, StatusCode::OK, "{}", resumed.body);
    assert_eq!(resumed.body["state_version"], "1");
    assert_eq!(resumed.body["applied_source_position"], "pos/13");
    let barrier = feeder.barrier(1, 1, "pos/13").await;
    assert_eq!(barrier.status, StatusCode::OK, "{}", barrier.body);
    assert_eq!(barrier.body["status"], "ready");

    // A replacement starts generation 2 with state version 0, guarded by
    // the ETag of the current state.
    let etag = send(&app, "GET", &format!("/v1/graphs/{id}/stats"), &[], None)
        .await
        .header("etag")
        .to_owned();
    assert_eq!(etag, "\"1.1.pos%2F13\"");
    let replace = send(
        &app,
        "POST",
        &format!("/v1/graphs/{id}/feeder/import"),
        &[
            ("x-knotrel-instance-id", feeder.instance.as_str()),
            ("if-match", etag.as_str()),
        ],
        Some(
            json!({"instance_id": feeder.instance, "graph_id": id, "mode": "replace",
                    "feeder_session_id": "feeder-1", "feeder_epoch": 1,
                    "source_id": "source-1", "source_epoch": "epoch-1",
                    "source_position": "pos/20", "nodes": ["1"], "edges": []}),
        ),
    )
    .await;
    assert_eq!(replace.status, StatusCode::CREATED, "{}", replace.body);
    assert_eq!(cursors(&replace), owned("2", "0", "pos%2F20"));
}

// ---------------------------------------------------------------------------
// The published binary, started without etcd
// ---------------------------------------------------------------------------

/// One HTTP/1.1 request with `Connection: close`; returns the status and
/// the body, or `None` while the server does not accept connections.
fn http(address: SocketAddr, method: &str, path: &str, body: &str) -> Option<(u16, Value)> {
    let mut stream = TcpStream::connect(address).ok()?;
    stream
        .set_read_timeout(Some(Duration::from_secs(10)))
        .ok()?;
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
        body.len()
    )
    .ok()?;
    let mut response = String::new();
    stream.read_to_string(&mut response).ok()?;
    let status = response.get(9..12)?.parse().ok()?;
    let (head, body) = response.split_once("\r\n\r\n")?;
    let head = head.to_ascii_lowercase();
    for line in head.lines().skip(1) {
        let name = line.split(':').next().unwrap_or("");
        if name.starts_with("x-knotrel-") {
            assert!(RESPONSE_HEADERS_1_4.contains(&name), "header {name}");
        }
    }
    Some((status, serde_json::from_str(body).unwrap_or(Value::Null)))
}

/// The published binary, started with a data directory and no cluster
/// setting, kills itself when dropped.
struct Binary {
    child: Child,
    address: SocketAddr,
}

impl Binary {
    fn start(dir: &TempDir) -> Self {
        let address = TcpListener::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap();
        let mut command = Command::new(env!("CARGO_BIN_EXE_knotrel-server"));
        command
            .env_clear()
            .env("KNOTREL_ADDR", address.to_string())
            .env("KNOTREL_DATA_DIR", dir.path())
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        for name in ["LLVM_PROFILE_FILE", "SYSTEMROOT", "TEMP", "TMP"] {
            if let Ok(value) = std::env::var(name) {
                command.env(name, value);
            }
        }
        let mut binary = Self {
            child: command.spawn().unwrap(),
            address,
        };
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(status) = binary.child.try_wait().unwrap() {
                panic!("the server exited before becoming ready: {status}");
            }
            if let Some((200, _)) = http(address, "GET", "/ready", "") {
                return binary;
            }
            assert!(Instant::now() < deadline, "the server never became ready");
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn call(&self, method: &str, path: &str, body: &str) -> (u16, Value) {
        http(self.address, method, path, body).expect("the server answers")
    }
}

impl Drop for Binary {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

/// ADR 0032 decision 3: the published binary starts and serves the
/// single-node configuration with no etcd anywhere. Its `/v1/info` is the
/// 1.4 body, and a durable graph keeps an acknowledged write and its key
/// across a kill.
#[test]
fn the_published_binary_serves_without_etcd() {
    let dir = TempDir::new("binary");
    let binary = Binary::start(&dir);
    let (status, info) = binary.call("GET", "/v1/info", "");
    assert_eq!(status, 200);
    let mut keys: Vec<&str> = info
        .as_object()
        .unwrap()
        .keys()
        .map(String::as_str)
        .collect();
    keys.sort_unstable();
    assert_eq!(
        keys,
        [
            "engine",
            "experimental",
            "max_batch_operations",
            "max_body_bytes",
            "max_edges",
            "max_nodes",
            "max_pending_jobs"
        ],
        "{info}"
    );
    let (status, created) = binary.call("POST", "/v1/graphs", r#"{"mode":"durable"}"#);
    assert_eq!(status, 201, "{created}");
    let id = created["id"].as_str().unwrap().to_owned();
    assert!(is_graph_id(&id), "{id}");
    let operations = format!("/v1/graphs/{id}/operations");
    let (status, linked) = binary.call(
        "POST",
        &operations,
        r#"{"op":"link","source":"1","target":"2"}"#,
    );
    assert_eq!(status, 200, "{linked}");
    drop(binary);

    let binary = Binary::start(&dir);
    let (status, connected) = binary.call(
        "POST",
        &operations,
        r#"{"op":"connected","source":"1","target":"2"}"#,
    );
    assert_eq!(status, 200, "{connected}");
    assert_eq!(connected["connected"], true);
    let (status, stats) = binary.call("GET", &format!("/v1/graphs/{id}/stats"), "");
    assert_eq!(status, 200);
    assert_eq!(stats["state_version"], "1", "{stats}");
}
