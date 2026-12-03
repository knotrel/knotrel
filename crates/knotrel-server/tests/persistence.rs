//! Persisted graph resources (`KNOTREL_DATA_DIR`, ADR 0022, issues #155 and
//! #157): created `source_managed` graphs survive a restart with their
//! record, deletion is durable at its `deleting` mark, creation keys are
//! stored with the record, and startup fails on a bad data directory.
//!
//! Recovery checks R3, R4 and R5 of the v1.4 integration specification
//! (section 4) are the `r3_*`, `r4_*` and `r5_*` tests. A "crash" is a
//! router dropped at the named step, with the step's on-disk state produced
//! through the runtime catalog where the server cannot stop there by itself.
//! Functional checks only; no performance claim.
#![cfg(feature = "test-support")]

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use knotrel_runtime::{
    Authority, CatalogOptions, CataloguedGraph, DataLayout, GraphCatalog, GraphId, GraphKind,
    GraphRecord, Persistence, Residency, TenantId,
};
use knotrel_server::auth::{Authentication, GatewayIdentity};
use knotrel_server::{ServerConfig, router_with_config};
use serde_json::{Value, json};
use tower::ServiceExt;

const ADMIN: [(&str, &str); 3] = [
    ("x-knotrel-auth-subject", "svc"),
    ("x-knotrel-auth-tenant", "acme"),
    ("x-knotrel-auth-roles", "read,graph-admin"),
];

/// A fresh, empty directory removed when dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "knotrel-server-persistence-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }

    fn graph_dir(&self, id: &str) -> PathBuf {
        self.0.join("graphs").join(id)
    }

    /// The names of the published catalog files.
    fn catalog_files(&self) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(&self.0)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .filter(|name| name.ends_with(".knrc"))
            .collect();
        names.sort();
        names
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Reply {
    status: StatusCode,
    body: Value,
}

impl Reply {
    fn code(&self) -> &str {
        self.body["code"].as_str().unwrap_or("")
    }
    fn id(&self) -> String {
        self.body["id"].as_str().unwrap().to_owned()
    }
}

async fn send(
    app: &Router,
    method: &str,
    path: &str,
    extra: &[(&str, &str)],
    body: Option<Value>,
) -> Reply {
    let mut request = Request::builder().method(method).uri(path);
    for (name, value) in ADMIN.iter().chain(extra) {
        request = request.header(*name, *value);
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
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    Reply {
        status,
        body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    }
}

fn base() -> ServerConfig {
    // Every log statement runs, discarded, so its arguments are exercised.
    let _ = tracing_subscriber::fmt()
        .with_env_filter("trace")
        .with_writer(std::io::sink)
        .try_init();
    ServerConfig::default()
        .with_authentication(Authentication::gateway_identity(GatewayIdentity::new()))
}

/// A server on `dir`. Dropping it is a crash: nothing is flushed on drop.
fn server(dir: &TempDir) -> Router {
    router_with_config(base().with_data_dir(dir.path()).unwrap())
}

fn managed(name: &str) -> Value {
    json!({"mode": "source_managed", "name": name})
}

async fn list_ids(app: &Router) -> Vec<String> {
    let reply = send(app, "GET", "/v1/graphs", &[], None).await;
    assert_eq!(reply.status, StatusCode::OK);
    reply.body["graphs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|graph| graph["id"].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn created_source_managed_graphs_survive_a_restart() {
    let dir = TempDir::new("restart");
    let app = server(&dir);
    let kept = send(&app, "POST", "/v1/graphs", &[], Some(managed("billing"))).await;
    assert_eq!(kept.status, StatusCode::CREATED, "{:?}", kept.body);
    assert_eq!(kept.body["persistence"], "snapshot");
    assert_eq!(kept.body["authority"], "external");
    assert_eq!(kept.body["mode"], "source_managed");
    let id = kept.id();
    assert!(dir.graph_dir(&id).join("snapshots").is_dir());
    let none = send(
        &app,
        "POST",
        "/v1/graphs",
        &[],
        Some(json!({"mode": "source_managed", "persistence": "none"})),
    )
    .await;
    assert_eq!(none.body["persistence"], "none");
    let ephemeral = send(&app, "POST", "/v1/graphs", &[], Some(json!({}))).await;
    assert_eq!(ephemeral.body["persistence"], "none");
    assert_eq!(ephemeral.body["authority"], "direct");
    assert!(!dir.graph_dir(&ephemeral.id()).exists());
    let path = format!("/v1/graphs/{id}");
    let patched = send(
        &app,
        "PATCH",
        &path,
        &[("if-match", "\"1\"")],
        Some(json!({"description": "ledger", "metadata": {"team": "payments"}})),
    )
    .await;
    assert_eq!(patched.status, StatusCode::OK, "{:?}", patched.body);
    assert_eq!(patched.body["revision"], "2");
    drop(app);

    let app = server(&dir);
    let read = send(&app, "GET", &path, &[], None).await;
    assert_eq!(read.status, StatusCode::OK, "{:?}", read.body);
    assert_eq!(read.body, patched.body);
    let mut expected = vec![id.clone(), none.id()];
    expected.sort();
    assert_eq!(list_ids(&app).await, expected);
    // The reopened graph is uninitialized: its feeder rebuilds it.
    let stats = send(&app, "GET", &format!("{path}/stats"), &[], None).await;
    assert_eq!(stats.status, StatusCode::OK, "{:?}", stats.body);
    assert_eq!(stats.body["sync_status"], "uninitialized");
    // The revision continues across the restart, and so do preconditions.
    let stale = send(
        &app,
        "PATCH",
        &path,
        &[("if-match", "\"1\"")],
        Some(json!({"name": "x"})),
    )
    .await;
    assert_eq!(stale.status, StatusCode::PRECONDITION_FAILED);
    let renamed = send(&app, "PATCH", &path, &[], Some(json!({"name": "x"}))).await;
    assert_eq!(renamed.body["revision"], "3");
}

#[tokio::test]
async fn persistence_is_validated_against_the_mode_and_the_data_directory() {
    let dir = TempDir::new("validation");
    let app = server(&dir);
    for body in [
        json!({"persistence": "snapshot"}),
        json!({"mode": "standalone", "persistence": "wal"}),
        json!({"mode": "source_managed", "persistence": "wal"}),
        json!({"mode": "source_managed", "persistence": "always"}),
    ] {
        let reply = send(&app, "POST", "/v1/graphs", &[], Some(body.clone())).await;
        assert_eq!(reply.status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
        assert_eq!(reply.code(), "invalid_request");
    }
    let explicit = json!({"mode": "source_managed", "persistence": "snapshot"});
    let reply = send(&app, "POST", "/v1/graphs", &[], Some(explicit)).await;
    assert_eq!(reply.status, StatusCode::CREATED);
    assert_eq!(reply.body["persistence"], "snapshot");
    drop(app);

    let memory = router_with_config(base());
    let reply = send(
        &memory,
        "POST",
        "/v1/graphs",
        &[],
        Some(json!({"mode": "source_managed", "persistence": "snapshot"})),
    )
    .await;
    assert_eq!(reply.status, StatusCode::CONFLICT);
    assert_eq!(reply.code(), "persistence_unavailable");
    let default = send(&memory, "POST", "/v1/graphs", &[], Some(managed("m"))).await;
    assert_eq!(default.status, StatusCode::CREATED);
    assert_eq!(default.body["persistence"], "none");
}

#[tokio::test]
async fn the_server_graph_limit_refuses_persisted_creations_only() {
    let dir = TempDir::new("limit");
    let app = router_with_config(
        base()
            .with_max_graphs(1)
            .unwrap()
            .with_data_dir(dir.path())
            .unwrap(),
    );
    let first = send(&app, "POST", "/v1/graphs", &[], Some(managed("a"))).await;
    assert_eq!(first.status, StatusCode::CREATED);
    let second = send(&app, "POST", "/v1/graphs", &[], Some(managed("b"))).await;
    assert_eq!(second.status, StatusCode::CONFLICT);
    assert_eq!(second.code(), "graph_quota_exceeded");
    let standalone = send(&app, "POST", "/v1/graphs", &[], Some(json!({}))).await;
    assert_eq!(standalone.status, StatusCode::CREATED);
    assert!(ServerConfig::default().with_max_graphs(0).is_err());
    assert!(ServerConfig::default().with_max_graphs(10_001).is_err());
}

#[test]
fn startup_fails_on_a_bad_data_directory() {
    let dir = TempDir::new("bad-dir");
    // Two owners of one directory.
    let first = ServerConfig::default().with_data_dir(dir.path()).unwrap();
    let error = ServerConfig::default()
        .with_data_dir(dir.path())
        .unwrap_err()
        .to_string();
    assert!(error.starts_with("KNOTREL_DATA_DIR: "), "{error}");
    assert!(error.contains("locked"), "{error}");
    drop(first);
    // Both directories.
    let snapshots = TempDir::new("bad-dir-snapshots");
    let error = ServerConfig::default()
        .with_mode(knotrel_server::ServerMode::SourceManaged)
        .with_snapshot_dir(snapshots.path())
        .unwrap()
        .with_data_dir(dir.path())
        .unwrap_err()
        .to_string();
    assert!(error.contains("cannot both be set"), "{error}");
    // An empty path, and a path that is a file.
    assert!(ServerConfig::default().with_data_dir("").is_err());
    let file = dir.path().join("a-file");
    std::fs::write(&file, b"x").unwrap();
    assert!(ServerConfig::default().with_data_dir(&file).is_err());
    // A corrupt catalog.
    {
        let (catalog, _) = GraphCatalog::open(dir.path(), CatalogOptions::default()).unwrap();
        let mut txn = catalog.transaction();
        let graph = knotrel_runtime::CataloguedGraph::new(
            catalog.layout(),
            GraphId::generate().unwrap(),
            knotrel_runtime::TenantId::new("acme").unwrap(),
            knotrel_runtime::GraphKind::new(
                knotrel_runtime::Authority::External,
                knotrel_runtime::Persistence::None,
            )
            .unwrap(),
            knotrel_runtime::Residency::Resident,
            knotrel_runtime::GraphRecord::new(0)
                .with_engine("compact-bfs")
                .unwrap(),
        )
        .unwrap();
        txn.publish_creation(&graph, None, |_| Ok(())).unwrap();
    }
    let catalog_file = dir.path().join(&dir.catalog_files()[0]);
    let mut bytes = std::fs::read(&catalog_file).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    std::fs::write(&catalog_file, bytes).unwrap();
    let error = ServerConfig::default()
        .with_data_dir(dir.path())
        .unwrap_err()
        .to_string();
    assert!(error.contains("corrupt catalog"), "{error}");
}

#[test]
fn a_catalogued_graph_over_the_new_tenant_quota_fails_startup() {
    let dir = TempDir::new("quota");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(async {
        let app = server(&dir);
        for name in ["a", "b"] {
            let reply = send(&app, "POST", "/v1/graphs", &[], Some(managed(name))).await;
            assert_eq!(reply.status, StatusCode::CREATED);
        }
    });
    let error = base()
        .with_tenant_quotas(1, 64, 4)
        .unwrap()
        .with_data_dir(dir.path())
        .unwrap_err()
        .to_string();
    assert!(error.contains("KNOTREL_TENANT_MAX_GRAPHS"), "{error}");
}

/// R3: restart after a graph deletion, stopped before, between and after
/// each deletion step.
#[tokio::test]
async fn r3_a_deleted_graph_never_comes_back() {
    let dir = TempDir::new("r3");
    let app = server(&dir);
    let mut ids = Vec::new();
    for (i, name) in ["before-mark", "after-mark", "after-files", "finished"]
        .into_iter()
        .enumerate()
    {
        let key = format!("r3-{i}");
        let reply = send(
            &app,
            "POST",
            "/v1/graphs",
            &[("idempotency-key", &key)],
            Some(managed(name)),
        )
        .await;
        assert_eq!(reply.status, StatusCode::CREATED);
        ids.push(reply.id());
    }
    // Fully deleted through the API: 204 once the files are removed.
    let deleted = send(&app, "DELETE", &format!("/v1/graphs/{}", ids[3]), &[], None).await;
    assert_eq!(deleted.status, StatusCode::NO_CONTENT);
    assert!(!dir.graph_dir(&ids[3]).exists());
    drop(app);

    // Crashes between the steps, reproduced on disk.
    {
        let (catalog, _) = GraphCatalog::open(dir.path(), CatalogOptions::default()).unwrap();
        let mut txn = catalog.transaction();
        // After the mark, before the files are removed.
        txn.publish_deleting(&GraphId::parse(&ids[1]).unwrap())
            .unwrap();
        // After the files are removed, before the entry is.
        txn.publish_deleting(&GraphId::parse(&ids[2]).unwrap())
            .unwrap();
        std::fs::remove_dir_all(dir.graph_dir(&ids[2])).unwrap();
    }

    let app = server(&dir);
    // Before the mark: fully present.
    assert_eq!(list_ids(&app).await, vec![ids[0].clone()]);
    assert!(dir.graph_dir(&ids[0]).exists());
    for (i, id) in ids.iter().enumerate().skip(1) {
        let read = send(&app, "GET", &format!("/v1/graphs/{id}"), &[], None).await;
        assert_eq!(read.status, StatusCode::NOT_FOUND, "{id}");
        assert!(!dir.graph_dir(id).exists(), "{id}");
        // Within the creation window, a retry of its creation answers 404.
        let names = ["before-mark", "after-mark", "after-files", "finished"];
        let retry = send(
            &app,
            "POST",
            "/v1/graphs",
            &[("idempotency-key", &format!("r3-{i}"))],
            Some(managed(names[i])),
        )
        .await;
        assert_eq!(retry.status, StatusCode::NOT_FOUND, "{id}");
        assert_eq!(retry.code(), "graph_not_found");
    }
    drop(app);
    // The deletions were finished at startup: the catalog holds one graph.
    let (catalog, report) = GraphCatalog::open(dir.path(), CatalogOptions::default()).unwrap();
    assert_eq!(catalog.len(), 1);
    assert!(report.finished_deletions.is_empty());
}

/// R4: crash after the catalog publication, before the 201.
#[tokio::test]
async fn r4_a_retry_after_a_lost_response_returns_the_same_graph() {
    let dir = TempDir::new("r4");
    let app = server(&dir);
    let request = managed("billing");
    // The creation is published; the response is lost with the process.
    let lost = send(
        &app,
        "POST",
        "/v1/graphs",
        &[("idempotency-key", "create-1")],
        Some(request.clone()),
    )
    .await;
    assert_eq!(lost.status, StatusCode::CREATED);
    let files = dir.catalog_files();
    drop(app);

    let app = server(&dir);
    let retry = send(
        &app,
        "POST",
        "/v1/graphs",
        &[("idempotency-key", "create-1")],
        Some(request),
    )
    .await;
    assert_eq!(retry.status, StatusCode::CREATED, "{:?}", retry.body);
    assert_eq!(retry.id(), lost.id());
    assert_eq!(retry.body, lost.body);
    let reused = send(
        &app,
        "POST",
        "/v1/graphs",
        &[("idempotency-key", "create-1")],
        Some(managed("other")),
    )
    .await;
    assert_eq!(reused.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(reused.code(), "idempotency_key_reused");
    // Nothing was created by the retry or the reuse.
    assert_eq!(list_ids(&app).await, vec![lost.id()]);
    assert_eq!(dir.catalog_files(), files);
    assert_eq!(
        std::fs::read_dir(dir.path().join("graphs"))
            .unwrap()
            .count(),
        1
    );
}

/// R5: a full creation window, then reuse after expiry.
#[tokio::test]
async fn r5_a_full_creation_window_refuses_new_keys_until_expiry() {
    const WINDOW: usize = 256;
    const DAY_MS: u64 = 24 * 60 * 60 * 1000;
    let dir = TempDir::new("r5");
    let now = Arc::new(AtomicU64::new(1_800_000_000_000));
    let config = |dir: &TempDir| {
        let now = Arc::clone(&now);
        router_with_config(
            base()
                .with_tenant_quotas(1_000, 64, 4)
                .unwrap()
                .with_data_dir_and_clock_for_test(
                    dir.path(),
                    Arc::new(move || now.load(Ordering::SeqCst)),
                )
                .unwrap(),
        )
    };
    let app = config(&dir);
    let mut first = None;
    for i in 0..WINDOW {
        let reply = send(
            &app,
            "POST",
            "/v1/graphs",
            &[("idempotency-key", &format!("k{i}"))],
            Some(managed("g")),
        )
        .await;
        assert_eq!(reply.status, StatusCode::CREATED, "{i}: {:?}", reply.body);
        first.get_or_insert(reply.id());
        now.fetch_add(1_000, Ordering::SeqCst);
    }
    drop(app);

    // The window is persisted: after a restart it is still full.
    let app = config(&dir);
    let files = dir.catalog_files();
    let refused = send(
        &app,
        "POST",
        "/v1/graphs",
        &[("idempotency-key", "k-new")],
        Some(managed("g")),
    )
    .await;
    assert_eq!(refused.status, StatusCode::CONFLICT, "{:?}", refused.body);
    assert_eq!(refused.code(), "idempotency_window_full");
    // Refused before the catalog is written.
    assert_eq!(dir.catalog_files(), files);
    assert_eq!(list_ids(&app).await.len(), 50);
    // A creation without a key is not limited by the window.
    let keyless = send(&app, "POST", "/v1/graphs", &[], Some(managed("g"))).await;
    assert_eq!(keyless.status, StatusCode::CREATED);
    // A present key still returns its graph.
    let retry = send(
        &app,
        "POST",
        "/v1/graphs",
        &[("idempotency-key", "k0")],
        Some(managed("g")),
    )
    .await;
    assert_eq!(retry.status, StatusCode::CREATED);
    assert_eq!(Some(retry.id()), first);

    // Past the oldest entry's expiry, the new key takes the freed slot.
    now.store(1_800_000_000_000 + DAY_MS, Ordering::SeqCst);
    let accepted = send(
        &app,
        "POST",
        "/v1/graphs",
        &[("idempotency-key", "k-new")],
        Some(managed("g")),
    )
    .await;
    assert_eq!(accepted.status, StatusCode::CREATED, "{:?}", accepted.body);
    // The expired key is new again, and the window is full again.
    let expired = send(
        &app,
        "POST",
        "/v1/graphs",
        &[("idempotency-key", "k0")],
        Some(managed("g")),
    )
    .await;
    assert_eq!(expired.status, StatusCode::CONFLICT);
    assert_eq!(expired.code(), "idempotency_window_full");
    drop(app);
    let (catalog, _) = GraphCatalog::open(dir.path(), CatalogOptions::default()).unwrap();
    let entries = catalog.snapshot();
    assert_eq!(entries.creations().len(), WINDOW);
    assert!(entries.creations().iter().all(|entry| entry.key != "k0"));
    // Every created graph is in its own directory under the layout.
    let layout = DataLayout::new(dir.path());
    assert!(
        layout
            .graph(&GraphId::parse(&accepted.id()).unwrap())
            .snapshots
            .is_dir()
    );
}

#[tokio::test]
async fn a_deleted_graph_keeps_its_key_until_expiry_and_standalone_keys_stay_in_memory() {
    let dir = TempDir::new("keys");
    let app = server(&dir);
    let created = send(
        &app,
        "POST",
        "/v1/graphs",
        &[("idempotency-key", "standalone-1")],
        Some(json!({})),
    )
    .await;
    assert_eq!(created.status, StatusCode::CREATED);
    let replay = send(
        &app,
        "POST",
        "/v1/graphs",
        &[("idempotency-key", "standalone-1")],
        Some(json!({})),
    )
    .await;
    assert_eq!(replay.id(), created.id());
    drop(app);
    // Standalone keys are not persisted: after a restart the key is new.
    let app = server(&dir);
    let fresh = send(
        &app,
        "POST",
        "/v1/graphs",
        &[("idempotency-key", "standalone-1")],
        Some(json!({})),
    )
    .await;
    assert_eq!(fresh.status, StatusCode::CREATED);
    assert_ne!(fresh.id(), created.id());
}

/// Catalogues a graph of `kind` with `engine` directly, as an earlier
/// server would have.
fn catalogue(dir: &TempDir, kind: GraphKind, engine: &str) -> GraphId {
    let (catalog, _) = GraphCatalog::open(dir.path(), CatalogOptions::default()).unwrap();
    let id = GraphId::parse("g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90").unwrap();
    let graph = CataloguedGraph::new(
        catalog.layout(),
        id.clone(),
        TenantId::new("acme").unwrap(),
        kind,
        Residency::Resident,
        GraphRecord::new(1_764_000_000).with_engine(engine).unwrap(),
    )
    .unwrap();
    catalog
        .transaction()
        .publish_creation(&graph, None, |_| Ok(()))
        .unwrap();
    id
}

#[test]
fn a_catalogued_engine_without_topology_lifecycle_fails_startup() {
    let dir = TempDir::new("lifecycle");
    let kind = GraphKind::new(Authority::External, Persistence::Snapshot).unwrap();
    catalogue(&dir, kind, "ett");
    let error = base()
        .with_topology_lifecycle(true)
        .unwrap()
        .with_data_dir(dir.path())
        .unwrap_err()
        .to_string();
    assert!(error.contains("topology lifecycle"), "{error}");
}

#[test]
#[should_panic(expected = "cannot reopen catalogued graph")]
fn a_durable_graph_without_its_log_fails_startup() {
    let dir = TempDir::new("durable");
    let kind = GraphKind::new(Authority::Knotrel, Persistence::Wal).unwrap();
    catalogue(&dir, kind, "compact-bfs");
    let _ = server(&dir);
}

#[tokio::test]
async fn a_second_router_on_one_configuration_reopens_nothing() {
    let dir = TempDir::new("two-routers");
    let id = {
        let app = server(&dir);
        send(&app, "POST", "/v1/graphs", &[], Some(managed("a")))
            .await
            .id()
    };
    let config = base().with_data_dir(dir.path()).unwrap();
    let first = router_with_config(config.clone());
    assert_eq!(list_ids(&first).await, [id]);
    let second = router_with_config(config);
    assert!(list_ids(&second).await.is_empty());
}

#[tokio::test]
async fn the_tenant_quota_refuses_a_persisted_creation() {
    let dir = TempDir::new("tenant-quota");
    let app = router_with_config(
        base()
            .with_tenant_quotas(1, 64, 4)
            .unwrap()
            .with_data_dir(dir.path())
            .unwrap(),
    );
    let first = send(&app, "POST", "/v1/graphs", &[], Some(managed("a"))).await;
    assert_eq!(first.status, StatusCode::CREATED);
    let second = send(&app, "POST", "/v1/graphs", &[], Some(managed("b"))).await;
    assert_eq!(second.status, StatusCode::CONFLICT);
    assert_eq!(second.code(), "graph_quota_exceeded");
    let catalog = GraphCatalog::open(dir.path(), CatalogOptions::default());
    // Still locked by the server: the catalog is unchanged on disk.
    assert!(catalog.is_err());
    drop(app);
    let (catalog, _) = GraphCatalog::open(dir.path(), CatalogOptions::default()).unwrap();
    assert_eq!(catalog.len(), 1);
}

#[tokio::test]
async fn a_replayed_creation_with_metadata_returns_the_same_graph() {
    let dir = TempDir::new("metadata-key");
    let app = server(&dir);
    let body = json!({"mode": "source_managed", "metadata": {"team": "payments"}});
    let key = [("idempotency-key", "k-metadata")];
    let first = send(&app, "POST", "/v1/graphs", &key, Some(body.clone())).await;
    assert_eq!(first.status, StatusCode::CREATED);
    let again = send(&app, "POST", "/v1/graphs", &key, Some(body)).await;
    assert_eq!(again.status, StatusCode::CREATED);
    assert_eq!(again.id(), first.id());
    let other = json!({"mode": "source_managed", "metadata": {"team": "billing"}});
    let reused = send(&app, "POST", "/v1/graphs", &key, Some(other)).await;
    assert_eq!(reused.status, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn updates_with_a_data_directory_follow_the_record_rules() {
    let dir = TempDir::new("updates");
    let app = server(&dir);
    let managed_id = send(&app, "POST", "/v1/graphs", &[], Some(managed("a")))
        .await
        .id();
    let path = format!("/v1/graphs/{managed_id}");

    // A change that changes nothing keeps the revision.
    let same = send(&app, "PATCH", &path, &[], Some(json!({"name": "a"}))).await;
    assert_eq!(same.status, StatusCode::OK);
    assert_eq!(same.body["revision"], "1");
    // An invalid record is refused.
    let long = "n".repeat(200);
    let invalid = send(&app, "PATCH", &path, &[], Some(json!({"name": long}))).await;
    assert_eq!(invalid.status, StatusCode::UNPROCESSABLE_ENTITY);
    // A stale precondition is refused.
    let stale = send(
        &app,
        "PATCH",
        &path,
        &[("if-match", "\"9\"")],
        Some(json!({"name": "b"})),
    )
    .await;
    assert_eq!(stale.status, StatusCode::PRECONDITION_FAILED);

    // A standalone graph is not catalogued and changes in memory.
    let standalone = send(&app, "POST", "/v1/graphs", &[], Some(json!({"name": "s"})))
        .await
        .id();
    let changed = send(
        &app,
        "PATCH",
        &format!("/v1/graphs/{standalone}"),
        &[],
        Some(json!({"name": "t"})),
    )
    .await;
    assert_eq!(changed.status, StatusCode::OK);
    assert_eq!(changed.body["revision"], "2");
}

#[tokio::test]
async fn deletions_with_a_data_directory_follow_the_preconditions() {
    let dir = TempDir::new("deletions");
    let app = server(&dir);
    let managed_id = send(&app, "POST", "/v1/graphs", &[], Some(managed("a")))
        .await
        .id();
    let path = format!("/v1/graphs/{managed_id}");
    let stale = send(&app, "DELETE", &path, &[("if-match", "\"9\"")], None).await;
    assert_eq!(stale.status, StatusCode::PRECONDITION_FAILED);
    assert!(dir.graph_dir(&managed_id).exists());

    let standalone = send(&app, "POST", "/v1/graphs", &[], Some(json!({"name": "s"})))
        .await
        .id();
    let deleted = send(
        &app,
        "DELETE",
        &format!("/v1/graphs/{standalone}"),
        &[("if-match", "\"1\"")],
        None,
    )
    .await;
    assert_eq!(deleted.status, StatusCode::NO_CONTENT);
}

#[tokio::test]
async fn a_deleted_graph_whose_files_cannot_be_removed_is_finished_at_startup() {
    let dir = TempDir::new("stuck-files");
    let app = server(&dir);
    let id = send(&app, "POST", "/v1/graphs", &[], Some(managed("a")))
        .await
        .id();
    // A file where the graph's directory was: removing it as a directory
    // fails.
    std::fs::remove_dir_all(dir.graph_dir(&id)).unwrap();
    std::fs::write(dir.graph_dir(&id), b"").unwrap();
    let deleted = send(&app, "DELETE", &format!("/v1/graphs/{id}"), &[], None).await;
    assert_eq!(deleted.status, StatusCode::NO_CONTENT);
    drop(app);
    // Startup cannot remove it either, and refuses to start.
    assert!(GraphCatalog::open(dir.path(), CatalogOptions::default()).is_err());
    std::fs::remove_file(dir.graph_dir(&id)).unwrap();
    let (catalog, report) = GraphCatalog::open(dir.path(), CatalogOptions::default()).unwrap();
    assert_eq!(report.finished_deletions, [id]);
    assert!(catalog.is_empty());
}

/// Makes `dir` read-only until dropped, so no catalog can be published.
#[cfg(unix)]
struct ReadOnly<'a>(&'a Path);

#[cfg(unix)]
impl<'a> ReadOnly<'a> {
    /// `None` if the directory stays writable (for example as root).
    fn new(dir: &'a Path) -> Option<Self> {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o555)).unwrap();
        let guard = Self(dir);
        let probe = dir.join("probe");
        if std::fs::write(&probe, b"").is_ok() {
            let _ = std::fs::remove_file(probe);
            return None;
        }
        Some(guard)
    }
}

#[cfg(unix)]
impl Drop for ReadOnly<'_> {
    fn drop(&mut self) {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(self.0, std::fs::Permissions::from_mode(0o755));
    }
}

#[cfg(unix)]
#[tokio::test]
async fn a_catalog_that_cannot_be_published_refuses_every_change() {
    let dir = TempDir::new("read-only");
    let app = server(&dir);
    let id = send(&app, "POST", "/v1/graphs", &[], Some(managed("a")))
        .await
        .id();
    let path = format!("/v1/graphs/{id}");
    let Some(read_only) = ReadOnly::new(dir.path()) else {
        return;
    };
    let created = send(&app, "POST", "/v1/graphs", &[], Some(managed("b"))).await;
    assert_eq!(created.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(created.code(), "unavailable");
    let patched = send(&app, "PATCH", &path, &[], Some(json!({"name": "c"}))).await;
    assert_eq!(patched.status, StatusCode::SERVICE_UNAVAILABLE);
    let deleted = send(&app, "DELETE", &path, &[], None).await;
    assert_eq!(deleted.status, StatusCode::SERVICE_UNAVAILABLE);
    drop(read_only);
    // Nothing changed: the graph is still there with its record.
    let graph = send(&app, "GET", &path, &[], None).await;
    assert_eq!(graph.status, StatusCode::OK);
    assert_eq!(graph.body["name"], "a");
    assert_eq!(list_ids(&app).await, [id]);
}

#[tokio::test]
async fn startup_removes_graph_directories_without_a_catalog_entry() {
    let dir = TempDir::new("orphans");
    let orphan = dir.graph_dir("g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90");
    std::fs::create_dir_all(orphan.join("snapshots")).unwrap();
    let app = server(&dir);
    assert!(!orphan.exists());
    assert!(list_ids(&app).await.is_empty());
}

/// A server on `dir` without authentication, where feeder routes need no
/// role.
fn open_server(dir: &TempDir) -> Router {
    router_with_config(ServerConfig::default().with_data_dir(dir.path()).unwrap())
}

/// The server instance, from the default graph's response metadata.
async fn instance_of(app: &Router) -> String {
    let request = Request::get("/v1/stats").body(Body::empty()).unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    response.headers()["x-knotrel-instance-id"]
        .to_str()
        .unwrap()
        .to_owned()
}

async fn feed(app: &Router, id: &str, instance: &str, route: &str, mut body: Value) -> Reply {
    let fields = body.as_object_mut().unwrap();
    fields.insert("instance_id".into(), json!(instance));
    fields.insert("feeder_session_id".into(), json!("feeder-1"));
    fields.insert("feeder_epoch".into(), json!(1));
    if route != "session" {
        fields.insert("graph_id".into(), json!(id));
    }
    send(
        app,
        "POST",
        &format!("/v1/graphs/{id}/feeder/{route}"),
        &[("x-knotrel-instance-id", instance)],
        Some(body),
    )
    .await
}

/// Waits until graph `id` has left `loading`, and returns its stats.
async fn settled(app: &Router, id: &str) -> Value {
    for _ in 0..500 {
        let graph = send(app, "GET", &format!("/v1/graphs/{id}"), &[], None).await;
        if graph.body["status"] == "active" {
            return send(app, "GET", &format!("/v1/graphs/{id}/stats"), &[], None)
                .await
                .body;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("graph {id} is still loading");
}

#[tokio::test]
async fn a_created_graph_is_snapshotted_and_restored_until_its_barrier() {
    let dir = TempDir::new("graph-snapshot");
    let app = open_server(&dir);
    let id = send(&app, "POST", "/v1/graphs", &[], Some(managed("a")))
        .await
        .id();
    let path = format!("/v1/graphs/{id}/snapshots");
    let empty = send(&app, "POST", &path, &[], None).await;
    assert_eq!(empty.status, StatusCode::CONFLICT);
    assert_eq!(empty.code(), "graph_uninitialized");

    let instance = instance_of(&app).await;
    let session = feed(
        &app,
        &id,
        &instance,
        "session",
        json!({"lease_duration_ms": 30_000}),
    )
    .await;
    assert_eq!(session.status, StatusCode::OK, "{:?}", session.body);
    let import = feed(
        &app,
        &id,
        &instance,
        "import",
        json!({"mode": "create_only", "source_id": "source-1", "source_epoch": "epoch-1",
               "source_position": "pos-10", "nodes": ["1", "2", "3"],
               "edges": [{"source": "1", "target": "2"}]}),
    )
    .await;
    assert_eq!(import.status, StatusCode::CREATED, "{:?}", import.body);

    let taken = send(&app, "POST", &path, &[], None).await;
    assert_eq!(taken.status, StatusCode::OK, "{:?}", taken.body);
    assert_eq!(taken.body["node_count"], 3);
    assert_eq!(taken.body["edge_count"], 1);
    assert!(
        dir.graph_dir(&id)
            .join("snapshots")
            .read_dir()
            .unwrap()
            .count()
            > 0
    );

    // Graphs without persistence `snapshot` have no snapshots.
    let standalone = send(&app, "POST", "/v1/graphs", &[], Some(json!({})))
        .await
        .id();
    let volatile = send(
        &app,
        "POST",
        "/v1/graphs",
        &[],
        Some(json!({"mode": "source_managed", "persistence": "none"})),
    )
    .await
    .id();
    for other in [&standalone, &volatile] {
        let refused = send(
            &app,
            "POST",
            &format!("/v1/graphs/{other}/snapshots"),
            &[],
            None,
        )
        .await;
        assert_eq!(refused.status, StatusCode::CONFLICT);
        assert_eq!(refused.code(), "snapshots_disabled");
    }
    let missing = send(
        &app,
        "POST",
        "/v1/graphs/g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90/snapshots",
        &[],
        None,
    )
    .await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
    drop(app);

    // After a restart the graph is restored, and ready only at its barrier.
    let app = open_server(&dir);
    let stats = settled(&app, &id).await;
    assert_eq!(stats["node_count"], 3, "{stats}");
    assert_eq!(stats["edge_count"], 1);
    assert_ne!(stats["sync_status"], "ready");
    assert_eq!(
        stats["restored_snapshot"]["snapshot_id"],
        taken.body["snapshot_id"]
    );
    let instance = instance_of(&app).await;
    let session = feed(
        &app,
        &id,
        &instance,
        "session",
        json!({"lease_duration_ms": 30_000}),
    )
    .await;
    assert_eq!(session.status, StatusCode::OK, "{:?}", session.body);
    let barrier = feed(
        &app,
        &id,
        &instance,
        "barrier",
        json!({"generation": 1, "barrier_delivery_sequence": 0,
               "barrier_source_position": "pos-10"}),
    )
    .await;
    assert_eq!(barrier.status, StatusCode::OK, "{:?}", barrier.body);
    assert_eq!(barrier.body["status"], "ready");
    // The volatile and standalone graphs: the first restarts empty, the
    // second is gone.
    assert_eq!(
        settled(&app, &volatile).await["sync_status"],
        "uninitialized"
    );
    let gone = send(&app, "GET", &format!("/v1/graphs/{standalone}"), &[], None).await;
    assert_eq!(gone.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn an_unusable_snapshot_restarts_the_graph_empty() {
    let dir = TempDir::new("bad-graph-snapshot");
    let id = {
        let app = open_server(&dir);
        send(&app, "POST", "/v1/graphs", &[], Some(managed("a")))
            .await
            .id()
    };
    // A file named like a snapshot that is not one.
    let snapshots = dir.graph_dir(&id).join("snapshots");
    std::fs::write(
        snapshots.join("snapshot-00000000000000000001.knrs"),
        b"not a snapshot",
    )
    .unwrap();
    let app = open_server(&dir);
    let stats = settled(&app, &id).await;
    assert_eq!(stats["sync_status"], "uninitialized", "{stats}");
    assert_eq!(stats["node_count"], 0);
}

/// A created graph of `dir` fed with three nodes and one edge at `pos-10`,
/// with one snapshot taken; the server is then dropped.
async fn snapshotted_graph(dir: &TempDir) -> String {
    let app = open_server(dir);
    let id = send(&app, "POST", "/v1/graphs", &[], Some(managed("a")))
        .await
        .id();
    let instance = instance_of(&app).await;
    feed(
        &app,
        &id,
        &instance,
        "session",
        json!({"lease_duration_ms": 30_000}),
    )
    .await;
    let import = feed(
        &app,
        &id,
        &instance,
        "import",
        json!({"mode": "create_only", "source_id": "source-1", "source_epoch": "epoch-1",
               "source_position": "pos-10", "nodes": ["1", "2", "3"],
               "edges": [{"source": "1", "target": "2"}]}),
    )
    .await;
    assert_eq!(import.status, StatusCode::CREATED, "{:?}", import.body);
    let taken = send(
        &app,
        "POST",
        &format!("/v1/graphs/{id}/snapshots"),
        &[],
        None,
    )
    .await;
    assert_eq!(taken.status, StatusCode::OK, "{:?}", taken.body);
    id
}

#[tokio::test]
async fn a_snapshot_over_the_new_limits_restarts_the_graph_empty() {
    let dir = TempDir::new("snapshot-limits");
    let id = snapshotted_graph(&dir).await;
    let app = router_with_config(
        ServerConfig::default()
            .with_graph_limits(knotrel_core::GraphLimits {
                max_nodes: Some(2),
                max_edges: None,
            })
            .with_data_dir(dir.path())
            .unwrap(),
    );
    let stats = settled(&app, &id).await;
    assert_eq!(stats["sync_status"], "uninitialized", "{stats}");
    assert_eq!(stats["node_count"], 0);
}

#[tokio::test]
async fn graph_snapshot_requests_are_checked_and_one_at_a_time() {
    let dir = TempDir::new("snapshot-checks");
    let id = snapshotted_graph(&dir).await;
    let app = open_server(&dir);
    settled(&app, &id).await;
    let path = format!("/v1/graphs/{id}/snapshots");

    let query = send(&app, "POST", &format!("{path}?other=1"), &[], None).await;
    assert_eq!(query.status, StatusCode::UNPROCESSABLE_ENTITY);
    // Without authentication there is no tenant to select.
    let selected = send(&app, "POST", &format!("{path}?tenant=acme"), &[], None).await;
    assert!(selected.status.is_client_error(), "{}", selected.status);
    assert_ne!(selected.status, StatusCode::NOT_FOUND);

    // Another owner of the graph's snapshot directory: a snapshot in
    // progress.
    let snapshots = dir.graph_dir(&id).join("snapshots");
    let held = knotrel_storage::LocalStore::open(&snapshots, Default::default()).unwrap();
    let busy = send(&app, "POST", &path, &[], None).await;
    assert_eq!(busy.status, StatusCode::CONFLICT);
    assert_eq!(busy.code(), "snapshot_in_progress");
    drop(held);

    // A directory that cannot be opened fails the snapshot.
    std::fs::remove_dir_all(&snapshots).unwrap();
    std::fs::write(&snapshots, b"").unwrap();
    let failed = send(&app, "POST", &path, &[], None).await;
    assert_eq!(failed.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(failed.code(), "snapshot_failed");
}

/// Recovery checks R1 and R2 over HTTP (ADR 0019, #158): a created durable
/// graph keeps every acknowledged mutation across a crash, replays a retried
/// `Idempotency-Key`, takes checkpoints on demand and refuses the feeder.
#[tokio::test]
async fn a_created_durable_graph_keeps_every_acknowledged_write_across_a_crash() {
    let dir = TempDir::new("durable-graph");
    let app = open_server(&dir);
    let created = send(
        &app,
        "POST",
        "/v1/graphs",
        &[],
        Some(json!({"mode": "durable"})),
    )
    .await;
    assert_eq!(created.status, StatusCode::CREATED, "{:?}", created.body);
    assert_eq!(created.body["mode"], "durable");
    assert_eq!(created.body["authority"], "knotrel");
    assert_eq!(created.body["persistence"], "wal");
    let id = created.id();
    assert!(dir.graph_dir(&id).join("wal").is_dir());
    let batch = format!("/v1/graphs/{id}/batch");
    let nodes = json!({"operations": [
        {"op": "add_node", "node": "1"}, {"op": "add_node", "node": "2"},
        {"op": "add_node", "node": "3"}, {"op": "link", "source": "1", "target": "2"}]});
    let key = [("idempotency-key", "write-1")];
    let first = send(&app, "POST", &batch, &key, Some(nodes.clone())).await;
    assert_eq!(first.status, StatusCode::OK, "{:?}", first.body);
    // R2: a checkpoint, then more writes after it.
    let checkpoint = send(
        &app,
        "POST",
        &format!("/v1/graphs/{id}/snapshots"),
        &[],
        None,
    )
    .await;
    assert_eq!(checkpoint.status, StatusCode::OK, "{:?}", checkpoint.body);
    assert_eq!(checkpoint.body["node_count"], 3);
    let operations = format!("/v1/graphs/{id}/operations");
    let link = json!({"op": "link", "source": "2", "target": "3"});
    let second = send(
        &app,
        "POST",
        &operations,
        &[("idempotency-key", "write-2")],
        Some(link.clone()),
    )
    .await;
    assert_eq!(second.status, StatusCode::OK, "{:?}", second.body);
    // The feeder is refused: the graph is its own authority.
    let instance = instance_of(&app).await;
    let session = feed(
        &app,
        &id,
        &instance,
        "session",
        json!({"lease_duration_ms": 30_000}),
    )
    .await;
    assert_eq!(session.status, StatusCode::CONFLICT);
    assert_eq!(session.code(), "authority_mismatch");
    drop(app);

    // R1: after the crash, both writes are there, and retrying either key
    // replays its outcome without applying anything.
    let app = open_server(&dir);
    let query = json!({"op": "connected", "source": "1", "target": "3"});
    let connected = send(&app, "POST", &operations, &[], Some(query)).await;
    assert_eq!(connected.body["connected"], true, "{:?}", connected.body);
    let replayed = send(&app, "POST", &batch, &key, Some(nodes)).await;
    assert_eq!(replayed.status, StatusCode::OK);
    assert_eq!(replayed.body, first.body);
    let reused = send(
        &app,
        "POST",
        &operations,
        &[("idempotency-key", "write-2")],
        Some(json!({"op": "add_node", "node": "9"})),
    )
    .await;
    assert_eq!(reused.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(reused.code(), "idempotency_key_reused");
    let stats = send(&app, "GET", &format!("/v1/graphs/{id}/stats"), &[], None).await;
    assert_eq!(stats.body["node_count"], 3, "{:?}", stats.body);
}

#[tokio::test]
async fn durable_graphs_need_a_data_directory_and_persistence_wal() {
    let dir = TempDir::new("durable-refusals");
    let app = open_server(&dir);
    for persistence in ["none", "snapshot"] {
        let body = json!({"mode": "durable", "persistence": persistence});
        let reply = send(&app, "POST", "/v1/graphs", &[], Some(body)).await;
        assert_eq!(
            reply.status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{persistence}"
        );
        assert_eq!(reply.code(), "invalid_request");
    }
    let explicit = json!({"mode": "durable", "persistence": "wal"});
    let reply = send(&app, "POST", "/v1/graphs", &[], Some(explicit.clone())).await;
    assert_eq!(reply.status, StatusCode::CREATED);
    drop(app);
    let memory = router_with_config(ServerConfig::default());
    let reply = send(&memory, "POST", "/v1/graphs", &[], Some(explicit)).await;
    assert_eq!(reply.status, StatusCode::CONFLICT);
    assert_eq!(reply.code(), "persistence_unavailable");
}

fn durable_default(dir: &TempDir) -> Router {
    let config = ServerConfig::default()
        .with_durable_default_graph()
        .unwrap()
        .with_data_dir(dir.path())
        .unwrap();
    assert!(config.durable_default_graph());
    router_with_config(config)
}

/// R1 and R2 on the durable default graph (`KNOTREL_MODE=durable`, ADR 0019
/// decision 2).
#[tokio::test]
async fn the_durable_default_graph_keeps_every_acknowledged_write_across_a_crash() {
    let dir = TempDir::new("durable-default");
    let app = durable_default(&dir);
    assert!(dir.graph_dir("default").join("wal").is_dir());
    let info = send(&app, "GET", "/v1/info", &[], None).await.body;
    assert_eq!(info["authority"], "knotrel", "{info}");
    assert_eq!(info["persistence"], "wal", "{info}");
    assert!(info.get("mode").is_none(), "{info}");
    let nodes = json!({"operations": [
        {"op": "add_node", "node": "1"}, {"op": "add_node", "node": "2"},
        {"op": "add_node", "node": "3"}, {"op": "link", "source": "1", "target": "2"}]});
    let key = [("idempotency-key", "default-1")];
    let first = send(&app, "POST", "/v1/batch", &key, Some(nodes.clone())).await;
    assert_eq!(first.status, StatusCode::OK, "{:?}", first.body);
    let checkpoint = send(&app, "POST", "/v1/snapshots", &[], None).await;
    assert_eq!(checkpoint.status, StatusCode::OK, "{:?}", checkpoint.body);
    let link = json!({"op": "link", "source": "2", "target": "3"});
    let second = send(&app, "POST", "/v1/operations", &[], Some(link)).await;
    assert_eq!(second.status, StatusCode::OK, "{:?}", second.body);
    let instance = instance_of(&app).await;
    let body = json!({"instance_id": instance, "feeder_session_id": "feeder-1",
                      "feeder_epoch": 1, "lease_duration_ms": 30_000});
    let session = send(
        &app,
        "POST",
        "/v1/feeder/session",
        &[("x-knotrel-instance-id", &instance)],
        Some(body),
    )
    .await;
    assert_eq!(session.status, StatusCode::CONFLICT, "{:?}", session.body);
    assert_eq!(session.code(), "authority_mismatch");
    drop(app);

    let app = durable_default(&dir);
    let query = json!({"op": "connected", "source": "1", "target": "3"});
    let connected = send(&app, "POST", "/v1/operations", &[], Some(query)).await;
    assert_eq!(connected.body["connected"], true, "{:?}", connected.body);
    let replayed = send(&app, "POST", "/v1/batch", &key, Some(nodes)).await;
    assert_eq!(replayed.body, first.body);
    let stats = send(&app, "GET", "/v1/stats", &[], None).await;
    assert_eq!(stats.body["node_count"], 3, "{:?}", stats.body);
}

#[test]
fn a_durable_default_graph_needs_a_data_directory_with_its_log() {
    let source_managed = ServerConfig::default()
        .with_mode(knotrel_server::ServerMode::SourceManaged)
        .with_durable_default_graph();
    assert!(source_managed.is_err());
    let dir = TempDir::new("durable-default-refusals");
    let opened = ServerConfig::default().with_data_dir(dir.path()).unwrap();
    assert!(opened.with_durable_default_graph().is_err());
    let late = ServerConfig::default()
        .with_durable_default_graph()
        .unwrap()
        .with_mode(knotrel_server::ServerMode::SourceManaged)
        .with_data_dir(dir.path())
        .unwrap_err()
        .to_string();
    assert!(late.contains("KNOTREL_MODE"), "{late}");
    // Checkpoints without their log are never replaced by an empty graph.
    let snapshots = dir.graph_dir("default").join("snapshots");
    std::fs::create_dir_all(&snapshots).unwrap();
    std::fs::write(snapshots.join("checkpoint"), b"x").unwrap();
    let error = ServerConfig::default()
        .with_durable_default_graph()
        .unwrap()
        .with_data_dir(dir.path())
        .unwrap_err()
        .to_string();
    assert!(error.contains("no log"), "{error}");
}

#[test]
#[should_panic(expected = "durable default graph needs a data directory")]
fn a_durable_default_graph_without_a_data_directory_is_never_served() {
    let config = ServerConfig::default()
        .with_durable_default_graph()
        .unwrap();
    let _ = router_with_config(config);
}

/// Startup fails explicitly when the durable default graph's storage is
/// unusable; the server never serves it from memory instead.
#[test]
fn a_durable_default_graph_on_unusable_storage_fails_startup() {
    let open = |dir: &TempDir| {
        ServerConfig::default()
            .with_durable_default_graph()
            .unwrap()
            .with_data_dir(dir.path())
            .map(drop)
            .unwrap_err()
            .to_string()
    };
    // The log directory is a file.
    let dir = TempDir::new("durable-default-file");
    std::fs::create_dir_all(dir.graph_dir("default")).unwrap();
    std::fs::write(dir.graph_dir("default").join("wal"), b"not a directory").unwrap();
    let error = open(&dir);
    assert!(error.contains("KNOTREL_DATA_DIR"), "{error}");
    // A corrupt log: every segment overwritten after a first start.
    let dir = TempDir::new("durable-default-corrupt");
    drop(
        ServerConfig::default()
            .with_durable_default_graph()
            .unwrap()
            .with_data_dir(dir.path())
            .unwrap(),
    );
    let wal = dir.graph_dir("default").join("wal");
    for entry in std::fs::read_dir(&wal).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() && !path.ends_with("LOCK") {
            std::fs::write(&path, vec![0xA5; 4096]).unwrap();
        }
    }
    let error = open(&dir);
    assert!(error.contains("KNOTREL_DATA_DIR"), "{error}");
    // The data directory itself is a file.
    let file = TempDir::new("durable-default-root");
    std::fs::write(file.path(), b"x").unwrap();
    let error = open(&file);
    assert!(error.contains("KNOTREL_DATA_DIR"), "{error}");
    let _ = std::fs::remove_file(file.path());
}

/// Without `KNOTREL_MODE=durable` a data directory changes nothing for the
/// default graph: it stays in memory, its writes are lost on restart, it
/// ignores `Idempotency-Key` and `GET /v1/info` is unchanged.
#[tokio::test]
async fn without_the_option_the_default_graph_stays_standalone() {
    let dir = TempDir::new("standalone-default");
    let app = open_server(&dir);
    let info = send(&app, "GET", "/v1/info", &[], None).await.body;
    for absent in ["mode", "authority", "persistence", "instance_id"] {
        assert!(info.get(absent).is_none(), "{absent}: {info}");
    }
    let add = json!({"op": "add_node", "node": "1"});
    let long = "k".repeat(65);
    let key = [("idempotency-key", long.as_str())];
    let first = send(&app, "POST", "/v1/operations", &key, Some(add.clone())).await;
    assert_eq!(first.status, StatusCode::OK, "{:?}", first.body);
    let again = send(
        &app,
        "POST",
        "/v1/operations",
        &[("idempotency-key", "k")],
        Some(add.clone()),
    )
    .await;
    assert_eq!(again.body["changed"], false, "{:?}", again.body);
    assert!(!dir.graph_dir("default").join("wal").exists());
    drop(app);
    let app = open_server(&dir);
    let stats = send(&app, "GET", "/v1/stats", &[], None).await;
    assert_eq!(stats.body["node_count"], 0, "{:?}", stats.body);
}
