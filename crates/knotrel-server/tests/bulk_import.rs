//! `POST /v1/import` and `POST /v1/graphs/{graph_id}/import` (ADR 0048,
//! #455) through the router: the loaded graph answers, survives a restart
//! and keeps taking writes; every refusal leaves the graph empty and usable;
//! and a data directory left by a crash at each step of the publication
//! starts empty or complete. Functional checks only; no performance claim.
#![cfg(feature = "test-support")]

use std::path::{Path, PathBuf};

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{HeaderMap, Request, StatusCode},
};
use knotrel_core::GraphLimits;
use knotrel_server::auth::{Authentication, GatewayIdentity};
use knotrel_server::{ServerConfig, router_with_config};
use serde_json::{Value, json};
use tower::ServiceExt;

/// A fresh, empty directory removed when dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "knotrel-server-bulk-import-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn data(&self) -> PathBuf {
        self.0.join("data")
    }

    /// `graphs/<name>` of the data directory.
    fn graphs(&self, name: &str) -> PathBuf {
        self.data().join("graphs").join(name)
    }

    fn config(&self) -> ServerConfig {
        self.on(ServerConfig::default())
    }

    /// `config` with this data directory.
    fn on(&self, config: ServerConfig) -> ServerConfig {
        config
            .with_data_dir(self.data())
            .unwrap()
            .with_backup_dir(self.0.join("backups"))
            .unwrap()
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
    #[track_caller]
    fn expect(self, status: StatusCode, code: &str) -> Self {
        assert_eq!(self.status, status, "{:?}", self.body);
        assert_eq!(self.body["code"], code, "{:?}", self.body);
        self
    }
}

async fn send(
    app: &Router,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Body,
) -> Reply {
    let mut request = Request::builder().method(method).uri(path);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = app
        .clone()
        .oneshot(request.body(body).unwrap())
        .await
        .unwrap();
    let (parts, body) = response.into_parts();
    let bytes = to_bytes(body, 1 << 20).await.unwrap();
    Reply {
        status: parts.status,
        headers: parts.headers,
        body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    }
}

const NDJSON: (&str, &str) = ("content-type", "application/x-ndjson");

async fn import(app: &Router, path: &str, body: &str) -> Reply {
    send(app, "POST", path, &[NDJSON], Body::from(body.to_owned())).await
}

async fn post(app: &Router, path: &str, body: Value) -> Reply {
    let json = [("content-type", "application/json")];
    send(app, "POST", path, &json, Body::from(body.to_string())).await
}

async fn get(app: &Router, path: &str) -> Reply {
    send(app, "GET", path, &[], Body::empty()).await
}

async fn create(app: &Router, body: Value) -> String {
    let created = post(app, "/v1/graphs", body).await;
    assert_eq!(created.status, StatusCode::CREATED, "{:?}", created.body);
    created.body["id"].as_str().unwrap().to_owned()
}

async fn connected(app: &Router, graph: &str, source: &str, target: &str) -> bool {
    let query = json!({"op": "connected", "source": source, "target": target});
    let reply = post(app, &format!("{graph}/operations"), query).await;
    assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
    reply.body["connected"].as_bool().unwrap()
}

/// The node count, edge count and state version of `graph`.
async fn size(app: &Router, graph: &str) -> (u64, u64, String) {
    let stats = get(app, &format!("{graph}/stats")).await;
    assert_eq!(stats.status, StatusCode::OK, "{:?}", stats.body);
    (
        stats.body["node_count"].as_u64().unwrap(),
        stats.body["edge_count"].as_u64().unwrap(),
        stats.body["state_version"].as_str().unwrap().to_owned(),
    )
}

/// Two components, {1, 2, 3} and {4, 5}, and node 6 alone: position 9. An
/// edge comes before its nodes, and an empty line is ignored.
const BODY: &str = "[\"1\",\"2\"]\n[\"1\"]\n[\"2\"]\n[\"3\"]\n\n[\"3\",\"2\"]\n[\"4\"]\n[\"5\"]\n\
                    [\"6\"]\n[\"4\",\"5\"]";

async fn assert_imported(app: &Router, graph: &str) {
    assert_eq!(size(app, graph).await, (6, 3, "9".into()));
    assert!(connected(app, graph, "1", "3").await);
    assert!(connected(app, graph, "4", "5").await);
    assert!(!connected(app, graph, "3", "4").await);
    assert!(!connected(app, graph, "5", "6").await);
}

#[tokio::test]
async fn an_import_loads_an_empty_graph_that_restarts_and_takes_writes() {
    for engine in ["compact-bfs", "ett", "hdt", "cluster-forest"] {
        for lifecycle in [false, true] {
            if lifecycle && engine != "compact-bfs" {
                continue;
            }
            let dir = TempDir::new(&format!("load-{engine}-{lifecycle}"));
            let config = || {
                dir.config()
                    .with_topology_lifecycle(lifecycle)
                    .unwrap()
                    .with_inspection(true)
            };
            let app = router_with_config(config());
            let id = create(&app, json!({"mode": "durable", "engine": engine})).await;
            let graph = format!("/v1/graphs/{id}");
            let imported = import(&app, &format!("{graph}/import"), BODY).await;
            assert_eq!(imported.status, StatusCode::CREATED, "{:?}", imported.body);
            assert_eq!(
                imported.body,
                json!({"graph_id": id, "node_count": 6, "edge_count": 3, "state_version": "9"})
            );
            assert_eq!(imported.headers["x-knotrel-state-version"], "9");
            assert_eq!(imported.headers["x-knotrel-graph-id"], id.as_str());
            assert_imported(&app, &graph).await;
            let nodes = get(&app, &format!("{graph}/nodes")).await;
            assert_eq!(nodes.body["nodes"].as_array().unwrap().len(), 6);
            for leftover in [".replace", ".replaced"] {
                assert!(!dir.graphs(&format!("{id}{leftover}")).exists());
            }

            // The same request again, after a lost answer: a conflict, and
            // the state version says that the first one happened.
            import(&app, &format!("{graph}/import"), BODY)
                .await
                .expect(StatusCode::CONFLICT, "graph_already_initialized");
            assert_imported(&app, &graph).await;

            // A restart serves it, and the log goes on from its position.
            drop(app);
            let app = router_with_config(config());
            assert_imported(&app, &graph).await;
            let link = json!({"op": "link", "source": "3", "target": "4"});
            let linked = post(&app, &format!("{graph}/operations"), link).await;
            assert_eq!(linked.status, StatusCode::OK, "{:?}", linked.body);
            drop(app);
            let app = router_with_config(config());
            assert_eq!(size(&app, &graph).await, (6, 4, "10".into()));
            assert!(connected(&app, &graph, "1", "5").await);
        }
    }
}

#[tokio::test]
async fn an_imported_graph_is_checkpointed_backed_up_and_restored() {
    let dir = TempDir::new("backup");
    let app = router_with_config(dir.config());
    let id = create(&app, json!({"mode": "durable"})).await;
    let graph = format!("/v1/graphs/{id}");
    let imported = import(&app, &format!("{graph}/import"), BODY).await;
    assert_eq!(imported.status, StatusCode::CREATED, "{:?}", imported.body);
    let backup = post(&app, &format!("{graph}/backups"), json!({"backup_id": "b"})).await;
    assert_eq!(backup.status, StatusCode::CREATED, "{:?}", backup.body);
    let link = json!({"op": "link", "source": "3", "target": "4"});
    post(&app, &format!("{graph}/operations"), link).await;
    let checkpoint = send(
        &app,
        "POST",
        &format!("{graph}/snapshots"),
        &[],
        Body::empty(),
    )
    .await;
    assert_eq!(checkpoint.status, StatusCode::OK, "{:?}", checkpoint.body);
    let restored = post(&app, "/v1/backups/b/restore", json!({})).await;
    assert_eq!(restored.status, StatusCode::CREATED, "{:?}", restored.body);
    let copy = restored.body["id"].as_str().unwrap();
    assert_imported(&app, &format!("/v1/graphs/{copy}")).await;
    assert_eq!(size(&app, &graph).await, (6, 4, "10".into()));
}

#[tokio::test]
async fn the_durable_default_graph_is_imported_too() {
    let dir = TempDir::new("default");
    let config = || {
        dir.on(ServerConfig::default()
            .with_durable_default_graph()
            .unwrap())
    };
    let app = router_with_config(config());
    let imported = import(&app, "/v1/import", BODY).await;
    assert_eq!(imported.status, StatusCode::CREATED, "{:?}", imported.body);
    assert_eq!(imported.body["graph_id"], "default");
    assert_imported(&app, "/v1").await;
    drop(app);
    let app = router_with_config(config());
    assert_imported(&app, "/v1").await;
    import(&app, "/v1/import", BODY)
        .await
        .expect(StatusCode::CONFLICT, "graph_already_initialized");
}

#[tokio::test]
async fn a_refused_import_leaves_the_graph_empty_and_usable() {
    let dir = TempDir::new("refused");
    let app = router_with_config(dir.config().with_graph_limits(GraphLimits {
        max_nodes: Some(6),
        max_edges: Some(3),
    }));
    let id = create(&app, json!({"mode": "durable"})).await;
    let graph = format!("/v1/graphs/{id}");
    let path = format!("{graph}/import");
    let long = format!("[\"{}\"]", "0".repeat(1024));
    let split = format!("[\"1\"]\n{}", "0".repeat(3000));
    let nodes = |count: u64| -> String { (0..count).map(|n| format!("[\"{n}\"]\n")).collect() };
    let edges = nodes(5) + "[\"0\",\"1\"]\n[\"1\",\"2\"]\n[\"2\",\"3\"]\n[\"3\",\"4\"]\n";
    let cases: [(&str, &str, &str); 13] = [
        ("", "invalid_request", "no node"),
        ("\n\r\n", "invalid_request", "no node"),
        ("[\"1\"]\n[\"1\",]\n", "invalid_request", "line 2: "),
        ("[\"1\"]\n[1]\n", "invalid_request", "line 2: "),
        (
            "[\"1\"]\n[\"x\"]",
            "invalid_request",
            "line 2: node IDs must be",
        ),
        ("[\"1\"]\n[\"1\",\"1\"]\n", "self_loop", "line 2: "),
        ("[\"1\"]\n[\"1\"]\n", "invalid_request", "duplicate node"),
        (
            "[\"1\"]\n[\"2\"]\n[\"1\",\"2\"]\n[\"2\",\"1\"]\n",
            "invalid_request",
            "duplicate edge",
        ),
        ("[\"1\"]\n[\"1\",\"2\"]\n", "invalid_request", "endpoint"),
        (&long, "invalid_request", "line 1: longer than 1024 bytes"),
        (&split, "invalid_request", "line 2: longer than 1024 bytes"),
        (&nodes(7), "node_limit_exceeded", "node limit 6 exceeded"),
        (&edges, "edge_limit_exceeded", "edge limit 3 exceeded"),
    ];
    for (body, code, message) in cases {
        let refused = import(&app, &path, body)
            .await
            .expect(StatusCode::UNPROCESSABLE_ENTITY, code);
        let text = refused.body["message"].as_str().unwrap();
        assert!(text.contains(message), "{text}");
        assert_eq!(size(&app, &graph).await, (0, 0, "0".into()));
        assert!(!dir.graphs(&format!("{id}.replace")).exists());
    }
    // Not declared as newline-delimited JSON.
    post(&app, &path, json!(["1"]))
        .await
        .expect(StatusCode::UNSUPPORTED_MEDIA_TYPE, "invalid_request");
    // The limits are inclusive, and the graph still takes the import.
    let imported = import(&app, &path, BODY).await;
    assert_eq!(imported.status, StatusCode::CREATED, "{:?}", imported.body);
    assert_imported(&app, &graph).await;
}

#[tokio::test]
async fn only_a_durable_graph_that_was_never_written_takes_an_import() {
    let dir = TempDir::new("kinds");
    let app = router_with_config(dir.config());
    // The in-memory default graph, and an unknown graph.
    import(&app, "/v1/import", BODY)
        .await
        .expect(StatusCode::CONFLICT, "mode_conflict");
    import(
        &app,
        "/v1/graphs/g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90/import",
        BODY,
    )
    .await
    .expect(StatusCode::NOT_FOUND, "graph_not_found");
    // A graph emptied again is not at position zero.
    let id = create(&app, json!({"mode": "durable"})).await;
    let graph = format!("/v1/graphs/{id}");
    for op in ["link", "cut"] {
        let operation = json!({"op": op, "source": "1", "target": "2"});
        post(&app, &format!("{graph}/operations"), operation).await;
    }
    let before = size(&app, &graph).await;
    import(&app, &format!("{graph}/import"), BODY)
        .await
        .expect(StatusCode::CONFLICT, "graph_already_initialized");
    assert_eq!(size(&app, &graph).await, before);
}

#[tokio::test]
async fn an_import_over_a_memory_budget_changes_nothing() {
    let dir = TempDir::new("memory");
    let app = router_with_config(dir.config().with_memory_budget(600_000).unwrap());
    let id = create(&app, json!({"mode": "durable", "residency": "bounded"})).await;
    let graph = format!("/v1/graphs/{id}");
    let body: String = (0..20_000).map(|n| format!("[\"{n}\"]\n")).collect();
    import(&app, &format!("{graph}/import"), &body)
        .await
        .expect(StatusCode::CONFLICT, "memory_budget_exceeded");
    assert_eq!(size(&app, &graph).await, (0, 0, "0".into()));
    // Its reservations were given back.
    let imported = import(&app, &format!("{graph}/import"), BODY).await;
    assert_eq!(imported.status, StatusCode::CREATED, "{:?}", imported.body);
    assert_imported(&app, &graph).await;
}

/// Whatever the step at which the budget runs out (the lists, their sorted
/// copy or the finished graph), nothing changed.
#[tokio::test]
async fn memory_can_run_out_at_every_step_without_a_trace() {
    let body: String = (0..2_000).map(|n| format!("[\"{n}\"]\n")).collect();
    let (mut refused, mut imported) = (0, 0);
    for budget in (150_000..=600_000).step_by(15_000) {
        let dir = TempDir::new("memory-steps");
        let app = router_with_config(dir.config().with_memory_budget(budget).unwrap());
        let id = create(&app, json!({"mode": "durable", "residency": "bounded"})).await;
        let graph = format!("/v1/graphs/{id}");
        let reply = import(&app, &format!("{graph}/import"), &body).await;
        assert!(!dir.graphs(&format!("{id}.replace")).exists());
        if reply.status == StatusCode::CREATED {
            imported += 1;
            assert_eq!(size(&app, &graph).await, (2_000, 0, "2000".into()));
            continue;
        }
        refused += 1;
        let code = reply.body["code"].as_str().unwrap();
        assert!(
            ["memory_busy", "memory_budget_exceeded", "graph_too_large"].contains(&code),
            "{code}"
        );
        assert_eq!(size(&app, &graph).await, (0, 0, "0".into()));
    }
    assert!(refused > 0 && imported > 0, "{refused} {imported}");
}

#[tokio::test]
async fn an_import_needs_the_mutate_role_in_the_graphs_tenant() {
    let dir = TempDir::new("auth");
    let app = router_with_config(
        dir.config()
            .with_authentication(Authentication::gateway_identity(GatewayIdentity::new())),
    );
    let caller = |tenant: &'static str, roles: &'static str| {
        [
            NDJSON,
            ("x-knotrel-auth-subject", "svc"),
            ("x-knotrel-auth-tenant", tenant),
            ("x-knotrel-auth-roles", roles),
        ]
    };
    let mut admin = caller("acme", "graph-admin");
    admin[0] = ("content-type", "application/json");
    let body = Body::from(json!({"mode": "durable"}).to_string());
    let created = send(&app, "POST", "/v1/graphs", &admin, body).await;
    let id = created.body["id"].as_str().unwrap().to_owned();
    let path = format!("/v1/graphs/{id}/import");
    let attempt = async |path: &str, tenant, roles| {
        send(&app, "POST", path, &caller(tenant, roles), Body::from(BODY)).await
    };
    // The feeders' role does not grant it.
    attempt(&path, "acme", "read,import,graph-admin")
        .await
        .expect(StatusCode::FORBIDDEN, "forbidden");
    attempt("/v1/import", "acme", "read,import")
        .await
        .expect(StatusCode::FORBIDDEN, "forbidden");
    attempt(&path, "other", "mutate")
        .await
        .expect(StatusCode::NOT_FOUND, "graph_not_found");
    let imported = attempt(&path, "acme", "mutate").await;
    assert_eq!(imported.status, StatusCode::CREATED, "{:?}", imported.body);
}

/// Copies `from` to `to`, without the locks of the stores in it.
fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &to.join(name));
        } else if name != "LOCK" && !name.to_string_lossy().ends_with(".lock") {
            std::fs::copy(entry.path(), to.join(name)).unwrap();
        }
    }
}

/// The data directory after a crash at each step of the publication, built
/// from the graph's files before and after a real import.
#[tokio::test]
async fn a_crash_at_any_step_leaves_the_graph_empty_or_complete() {
    let dir = TempDir::new("crash");
    let app = router_with_config(dir.config());
    let id = create(&app, json!({"mode": "durable"})).await;
    let graph = format!("/v1/graphs/{id}");
    let (empty, complete) = (dir.0.join("empty"), dir.0.join("complete"));
    copy_tree(&dir.graphs(&id), &empty);
    let imported = import(&app, &format!("{graph}/import"), BODY).await;
    assert_eq!(imported.status, StatusCode::CREATED, "{:?}", imported.body);
    copy_tree(&dir.graphs(&id), &complete);
    drop(app);

    let replace = format!("{id}.replace");
    let replaced = format!("{id}.replaced");
    // The directories the crash left, and whether the import happened.
    type State<'a> = (&'a str, &'a [(&'a str, &'a Path)], bool);
    let states: [State<'_>; 5] = [
        ("while staging", &[(&id, &empty), (&replace, &empty)], false),
        ("staged", &[(&id, &empty), (&replace, &complete)], false),
        (
            "between the renames",
            &[(&replaced, &empty), (&replace, &complete)],
            false,
        ),
        (
            "after the renames",
            &[(&id, &complete), (&replaced, &empty)],
            true,
        ),
        ("cleaned up", &[(&id, &complete)], true),
    ];
    for (step, left, happened) in states {
        for name in [&id, &replace, &replaced] {
            let _ = std::fs::remove_dir_all(dir.graphs(name));
        }
        for (name, files) in left {
            copy_tree(files, &dir.graphs(name));
        }
        if step == "while staging" {
            // A checkpoint cut short.
            let partial = dir.graphs(&replace).join("snapshots").join("partial.tmp");
            std::fs::write(partial, b"cut").unwrap();
        }
        let app = router_with_config(dir.config());
        assert!(!dir.graphs(&replace).exists(), "{step}");
        assert!(!dir.graphs(&replaced).exists(), "{step}");
        let retried = if happened {
            assert_imported(&app, &graph).await;
            StatusCode::CONFLICT
        } else {
            assert_eq!(size(&app, &graph).await, (0, 0, "0".into()), "{step}");
            StatusCode::CREATED
        };
        // The client that got no answer sends it again.
        let retry = import(&app, &format!("{graph}/import"), BODY).await;
        assert_eq!(retry.status, retried, "{step}: {:?}", retry.body);
        assert_imported(&app, &graph).await;
        drop(app);
    }
}

#[tokio::test]
async fn an_imported_graph_replays_a_key_at_the_version_its_batch_committed_at() {
    let dir = TempDir::new("import-replay");
    let app = router_with_config(dir.config());
    let id = create(&app, json!({"mode": "durable"})).await;
    let graph = format!("/v1/graphs/{id}");
    let imported = import(&app, &format!("{graph}/import"), BODY).await;
    assert_eq!(imported.status, StatusCode::CREATED, "{:?}", imported.body);
    let keyed = |app: Router| {
        let path = format!("{graph}/batch");
        async move {
            let body = json!({"operations": [
                {"op": "link", "source": "3", "target": "4"},
                {"op": "link", "source": "5", "target": "6"}]});
            let headers = [
                ("content-type", "application/json"),
                ("idempotency-key", "k"),
            ];
            send(&app, "POST", &path, &headers, Body::from(body.to_string())).await
        }
    };
    // The import leaves an empty window; the log goes on from position 9.
    let original = keyed(app.clone()).await;
    assert_eq!(original.status, StatusCode::OK, "{:?}", original.body);
    assert_eq!(original.headers["x-knotrel-state-version"], "11");
    drop(app);
    let app = router_with_config(dir.config());
    let other = json!({"op": "link", "source": "1", "target": "6"});
    let linked = post(&app, &format!("{graph}/operations"), other).await;
    assert_eq!(linked.status, StatusCode::OK, "{:?}", linked.body);
    let replayed = keyed(app.clone()).await;
    assert_eq!(replayed.status, StatusCode::OK, "{:?}", replayed.body);
    assert_eq!(replayed.body, original.body);
    for header in ["x-knotrel-state-version", "etag"] {
        assert_eq!(
            replayed.headers[header], original.headers[header],
            "{header}"
        );
    }
    assert_eq!(size(&app, &graph).await.2, "12", "applied nothing");
}
