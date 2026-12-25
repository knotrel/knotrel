//! Backup and restore of catalogued graphs (`KNOTREL_BACKUP_DIR`, ADR 0021,
//! #160): a backup ends at its end position E whatever is written after it,
//! a restore rebuilds exactly E under a new or the original identity, a
//! corrupt or incomplete backup is refused before anything is written, a
//! crash during a restore publishes nothing, and backups stay within their
//! tenant. Functional checks only; no performance claim.
#![cfg(feature = "test-support")]

use std::path::{Path, PathBuf};

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use knotrel_server::auth::{Authentication, GatewayIdentity};
use knotrel_server::{ServerConfig, router_with_config};
use serde_json::{Value, json};
use tower::ServiceExt;

/// A fresh, empty directory removed when dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "knotrel-server-backup-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn data(&self) -> PathBuf {
        self.0.join("data")
    }

    fn backups(&self) -> PathBuf {
        self.0.join("backups")
    }

    fn graph_dir(&self, id: &str) -> PathBuf {
        self.data().join("graphs").join(id)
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
    location: Option<String>,
    /// `X-Knotrel-State-Version` and `ETag`.
    version: Option<String>,
    etag: Option<String>,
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
    headers: &[(&str, &str)],
    body: Option<Value>,
) -> Reply {
    let mut request = Request::builder().method(method).uri(path);
    for (name, value) in headers {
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
    let (parts, body) = response.into_parts();
    let [location, version, etag] = ["location", "x-knotrel-state-version", "etag"]
        .map(|name| Some(parts.headers.get(name)?.to_str().unwrap().to_owned()));
    let bytes = to_bytes(body, 1 << 20).await.unwrap();
    Reply {
        status,
        body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        location,
        version,
        etag,
    }
}

fn quiet() {
    // Every log statement runs, discarded, so its arguments are exercised.
    let _ = tracing_subscriber::fmt()
        .with_env_filter("trace")
        .with_writer(std::io::sink)
        .try_init();
}

/// A server without authentication on `dir`'s data and backup directories.
/// Dropping it is a crash: nothing is flushed on drop.
fn server(dir: &TempDir) -> Router {
    quiet();
    router_with_config(
        ServerConfig::default()
            .with_metrics_enabled(true)
            .with_data_dir(dir.data())
            .unwrap()
            .with_backup_dir(dir.backups())
            .unwrap(),
    )
}

/// The same with gateway identity, for tenant checks.
fn tenant_server(dir: &TempDir) -> Router {
    quiet();
    router_with_config(
        ServerConfig::default()
            .with_authentication(Authentication::gateway_identity(GatewayIdentity::new()))
            .with_data_dir(dir.data())
            .unwrap()
            .with_backup_dir(dir.backups())
            .unwrap(),
    )
}

async fn post(app: &Router, path: &str, body: Option<Value>) -> Reply {
    send(app, "POST", path, &[], body).await
}

async fn get(app: &Router, path: &str) -> Reply {
    send(app, "GET", path, &[], None).await
}

async fn durable_graph(app: &Router) -> String {
    let created = post(
        app,
        "/v1/graphs",
        Some(json!({"mode": "durable", "name": "orders"})),
    )
    .await;
    assert_eq!(created.status, StatusCode::CREATED, "{:?}", created.body);
    created.id()
}

async fn batch(app: &Router, id: &str, operations: Value) {
    let reply = post(
        app,
        &format!("/v1/graphs/{id}/batch"),
        Some(json!({ "operations": operations })),
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
}

async fn stats(app: &Router, id: &str) -> Value {
    get(app, &format!("/v1/graphs/{id}/stats")).await.body
}

async fn connected(app: &Router, id: &str, a: &str, b: &str) -> bool {
    let reply = post(
        app,
        &format!("/v1/graphs/{id}/operations"),
        Some(json!({"op": "connected", "source": a, "target": b})),
    )
    .await;
    reply.body["connected"].as_bool().unwrap()
}

async fn graph_ids(app: &Router) -> Vec<String> {
    get(app, "/v1/graphs").await.body["graphs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|graph| graph["id"].as_str().unwrap().to_owned())
        .collect()
}

/// Graph directories in the data directory.
fn graph_dirs(dir: &TempDir) -> usize {
    std::fs::read_dir(dir.data().join("graphs"))
        .map(|entries| entries.count())
        .unwrap_or(0)
}

/// A durable graph with nodes 1–3 and edge 1–2 at the backup, backed up as
/// `backup_id`; edge 2–3 and node 4 are written after the backup.
async fn backed_up(app: &Router, backup_id: &str) -> (String, Reply) {
    let id = durable_graph(app).await;
    batch(
        app,
        &id,
        json!([{"op": "add_node", "node": "1"}, {"op": "add_node", "node": "2"},
               {"op": "add_node", "node": "3"}, {"op": "link", "source": "1", "target": "2"}]),
    )
    .await;
    let backup = post(
        app,
        &format!("/v1/graphs/{id}/backups"),
        Some(json!({"backup_id": backup_id})),
    )
    .await;
    assert_eq!(backup.status, StatusCode::CREATED, "{:?}", backup.body);
    batch(
        app,
        &id,
        json!([{"op": "link", "source": "2", "target": "3"}, {"op": "add_node", "node": "4"}]),
    )
    .await;
    (id, backup)
}

#[tokio::test]
async fn a_backup_restores_into_a_new_graph_exactly_at_its_end_position() {
    let dir = TempDir::new("restore-new");
    let app = server(&dir);
    let (id, backup) = backed_up(&app, "orders-1").await;
    assert_eq!(backup.body["object"], "backup");
    assert_eq!(backup.body["backup_id"], "orders-1");
    assert_eq!(backup.body["graph_id"], id.as_str());
    assert_eq!(backup.body["kind"], "durable");
    assert_eq!(backup.location.as_deref(), Some("/v1/backups/orders-1"));
    // The graph had no checkpoint: one was taken first, so the backup's
    // checkpoint is at E and it holds no record.
    let end = backup.body["end_position"].as_str().unwrap().to_owned();
    assert_eq!(backup.body["checkpoint_position"], end.as_str());
    assert_eq!(end, "4");
    assert!(dir.backups().join("orders-1").join("MANIFEST").is_file());

    // A second backup, with more records after a checkpoint.
    batch(&app, &id, json!([{"op": "add_node", "node": "5"}])).await;
    let second = post(&app, &format!("/v1/graphs/{id}/backups"), None).await;
    assert_eq!(second.status, StatusCode::CREATED, "{:?}", second.body);
    assert_eq!(second.body["checkpoint_position"], "4");
    assert_eq!(second.body["end_position"], "7");
    assert_eq!(second.body["records"], 2);
    let second_id = second.body["backup_id"].as_str().unwrap().to_owned();
    assert!(second_id.starts_with(&format!("{id}-")));

    let restored = post(&app, "/v1/backups/orders-1/restore", None).await;
    assert_eq!(restored.status, StatusCode::CREATED, "{:?}", restored.body);
    let new = restored.id();
    assert_ne!(new, id);
    assert_eq!(restored.location, Some(format!("/v1/graphs/{new}")));
    assert_eq!(restored.body["mode"], "durable");
    assert_eq!(restored.body["name"], "orders");
    assert_eq!(restored.body["status"], "active");
    assert_eq!(restored.body["restore"]["backup_id"], "orders-1");
    assert_eq!(restored.body["restore"]["end_position"], "4");
    // Exactly E: three nodes and one edge, nothing written after it.
    let at_e = stats(&app, &new).await;
    assert_eq!(
        (at_e["node_count"].clone(), at_e["edge_count"].clone()),
        (json!(3), json!(1))
    );
    assert!(connected(&app, &new, "1", "2").await);
    assert!(!connected(&app, &new, "2", "3").await);
    // The original is untouched and keeps serving.
    assert_eq!(stats(&app, &id).await["node_count"], 5);

    // The second backup replays its two records on top of its checkpoint.
    let replayed = post(&app, &format!("/v1/backups/{second_id}/restore"), None).await;
    assert_eq!(replayed.status, StatusCode::CREATED, "{:?}", replayed.body);
    assert_eq!(replayed.body["restore"]["records_replayed"], 2);
    let other = replayed.id();
    assert_eq!(stats(&app, &other).await["node_count"], 5);
    // The restored graph takes writes at its own positions.
    batch(
        &app,
        &other,
        json!([{"op": "link", "source": "4", "target": "5"}]),
    )
    .await;

    // Listing: newest first, filtered by graph, and one backup by ID.
    let listed = get(&app, "/v1/backups").await;
    assert_eq!(listed.status, StatusCode::OK);
    assert_eq!(listed.body["backups"].as_array().unwrap().len(), 2);
    assert_eq!(listed.body["truncated"], false);
    let one = get(&app, &format!("/v1/backups?graph_id={new}")).await;
    assert!(one.body["backups"].as_array().unwrap().is_empty());
    let limited = get(&app, "/v1/backups?limit=1").await;
    assert_eq!(limited.body["truncated"], true);
    let single = get(&app, "/v1/backups/orders-1").await;
    assert_eq!(single.body["end_position"], "4");
    assert_eq!(
        get(&app, "/v1/backups/missing").await.code(),
        "backup_not_found"
    );
    assert_eq!(get(&app, "/v1/backups/..").await.code(), "backup_not_found");

    let metrics = get_text(&app, "/metrics").await;
    assert!(
        metrics.contains(
            r#"knotrel_backup_operations_total{operation="restore",outcome="success"} 2"#
        ),
        "{metrics}"
    );
    assert!(
        metrics
            .contains(r#"knotrel_backup_operations_total{operation="backup",outcome="success"} 2"#)
    );

    // Both restored graphs survive a restart, at their positions.
    drop(app);
    let app = server(&dir);
    assert_eq!(stats(&app, &new).await["node_count"], 3);
    assert!(connected(&app, &other, "4", "5").await);
}

async fn get_text(app: &Router, path: &str) -> String {
    let request = Request::get(path).body(Body::empty()).unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let bytes = to_bytes(response.into_body(), 1 << 22).await.unwrap();
    String::from_utf8(bytes.to_vec()).unwrap()
}

#[tokio::test]
async fn the_original_identity_is_restored_only_when_it_is_free() {
    let dir = TempDir::new("restore-original");
    let app = server(&dir);
    let (id, _) = backed_up(&app, "b").await;
    let keep = Some(json!({"keep_graph_id": true}));
    let taken = post(&app, "/v1/backups/b/restore", keep.clone()).await;
    assert_eq!(taken.status, StatusCode::CONFLICT);
    assert_eq!(taken.code(), "graph_id_taken");
    assert_eq!(graph_ids(&app).await, std::slice::from_ref(&id));

    let deleted = send(&app, "DELETE", &format!("/v1/graphs/{id}"), &[], None).await;
    assert_eq!(deleted.status, StatusCode::NO_CONTENT, "{:?}", deleted.body);
    let restored = post(&app, "/v1/backups/b/restore", keep).await;
    assert_eq!(restored.status, StatusCode::CREATED, "{:?}", restored.body);
    assert_eq!(restored.id(), id);
    assert_eq!(stats(&app, &id).await["node_count"], 3);
    drop(app);
    let app = server(&dir);
    assert_eq!(stats(&app, &id).await["node_count"], 3);
    assert!(!connected(&app, &id, "2", "3").await);
}

#[tokio::test]
async fn corrupt_or_incomplete_backups_are_refused_before_anything_is_written() {
    let dir = TempDir::new("restore-corrupt");
    let app = server(&dir);
    let (id, _) = backed_up(&app, "c").await;
    batch(&app, &id, json!([{"op": "add_node", "node": "9"}])).await;
    let backup = post(
        &app,
        &format!("/v1/graphs/{id}/backups"),
        Some(json!({"backup_id": "with-records"})),
    )
    .await;
    assert_eq!(backup.status, StatusCode::CREATED, "{:?}", backup.body);
    let before = (graph_ids(&app).await, graph_dirs(&dir));

    // A truncated segment: refused on its length.
    let segments = dir.backups().join("with-records").join("segments");
    let segment = std::fs::read_dir(&segments)
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    let bytes = std::fs::read(&segment).unwrap();
    std::fs::write(&segment, &bytes[..bytes.len() - 5]).unwrap();
    let truncated = post(&app, "/v1/backups/with-records/restore", None).await;
    assert_eq!(
        truncated.status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{:?}",
        truncated.body
    );
    assert_eq!(truncated.code(), "backup_corrupt");
    // One flipped byte, same length: refused on its digest.
    let mut flipped = bytes.clone();
    let last = flipped.len() - 1;
    flipped[last] ^= 0xff;
    std::fs::write(&segment, &flipped).unwrap();
    let corrupt = post(&app, "/v1/backups/with-records/restore", None).await;
    assert_eq!(corrupt.code(), "backup_corrupt");
    // No manifest: incomplete, never a backup.
    std::fs::remove_file(dir.backups().join("c").join("MANIFEST")).unwrap();
    let incomplete = post(&app, "/v1/backups/c/restore", None).await;
    assert_eq!(incomplete.status, StatusCode::CONFLICT);
    assert_eq!(incomplete.code(), "backup_incomplete");
    assert!(
        get(&app, "/v1/backups").await.body["backups"]
            .as_array()
            .unwrap()
            .len()
            == 1
    );

    assert_eq!((graph_ids(&app).await, graph_dirs(&dir)), before);
    let metrics = get_text(&app, "/metrics").await;
    assert!(
        metrics.contains(
            r#"knotrel_backup_operations_total{operation="restore",outcome="refused"} 3"#
        ),
        "{metrics}"
    );
}

#[tokio::test]
async fn a_crash_during_a_restore_publishes_nothing() {
    let dir = TempDir::new("restore-crash");
    let app = server(&dir);
    let (id, _) = backed_up(&app, "k").await;
    drop(app);
    // A restore that crashed after materializing its files and before the
    // catalog publication: a complete graph directory with no catalog entry.
    let staged = "g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90";
    let source = dir.graph_dir(&id);
    copy_tree(&source, &dir.graph_dir(staged));
    let app = server(&dir);
    assert!(!dir.graph_dir(staged).exists(), "startup removes it");
    assert_eq!(graph_ids(&app).await, [id]);
    // The backup still restores.
    let restored = post(&app, "/v1/backups/k/restore", None).await;
    assert_eq!(restored.status, StatusCode::CREATED, "{:?}", restored.body);
}

fn copy_tree(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for entry in std::fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let target = to.join(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            copy_tree(&entry.path(), &target);
        } else if entry.file_name() != "LOCK"
            && !entry.file_name().to_string_lossy().ends_with(".lock")
        {
            std::fs::copy(entry.path(), target).unwrap();
        }
    }
}

#[tokio::test]
async fn a_restore_retried_with_its_key_returns_the_same_graph() {
    let dir = TempDir::new("restore-key");
    let app = server(&dir);
    backed_up(&app, "r").await;
    let key = [("idempotency-key", "restore-1")];
    let first = send(&app, "POST", "/v1/backups/r/restore", &key, None).await;
    assert_eq!(first.status, StatusCode::CREATED, "{:?}", first.body);
    let again = send(&app, "POST", "/v1/backups/r/restore", &key, None).await;
    assert_eq!(again.status, StatusCode::CREATED);
    assert_eq!(again.id(), first.id());
    let reused = send(
        &app,
        "POST",
        "/v1/backups/r/restore",
        &key,
        Some(json!({"keep_graph_id": true})),
    )
    .await;
    assert_eq!(reused.code(), "idempotency_key_reused");
    assert_eq!(graph_ids(&app).await.len(), 2);
}

#[tokio::test]
async fn backup_requests_are_checked() {
    let dir = TempDir::new("checks");
    let app = server(&dir);
    let id = durable_graph(&app).await;
    let path = format!("/v1/graphs/{id}/backups");
    for body in [
        json!({"backup_id": "../x"}),
        json!({"backup_id": ""}),
        json!({"other": 1}),
    ] {
        let reply = post(&app, &path, Some(body)).await;
        assert_eq!(
            reply.status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{:?}",
            reply.body
        );
    }
    let first = post(&app, &path, Some(json!({"backup_id": "same"}))).await;
    assert_eq!(first.status, StatusCode::CREATED, "{:?}", first.body);
    let again = post(&app, &path, Some(json!({"backup_id": "same"}))).await;
    assert_eq!(again.code(), "backup_exists");
    // Only catalogued durable and snapshot graphs.
    let standalone = post(&app, "/v1/graphs", Some(json!({}))).await.id();
    let unsupported = post(&app, &format!("/v1/graphs/{standalone}/backups"), None).await;
    assert_eq!(unsupported.code(), "backup_unsupported");
    let managed = post(&app, "/v1/graphs", Some(json!({"mode": "source_managed"})))
        .await
        .id();
    let nothing = post(&app, &format!("/v1/graphs/{managed}/backups"), None).await;
    assert_eq!(nothing.status, StatusCode::CONFLICT);
    assert_eq!(nothing.code(), "nothing_to_back_up");
    let missing = post(
        &app,
        "/v1/graphs/g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90/backups",
        None,
    )
    .await;
    assert_eq!(missing.code(), "graph_not_found");
    let bad_limit = get(&app, "/v1/backups?limit=0").await;
    assert_eq!(bad_limit.status, StatusCode::UNPROCESSABLE_ENTITY);
    // Cluster scope needs cluster mode; node scope is the default.
    let cluster = get(&app, "/v1/backups?scope=cluster").await;
    assert_eq!(cluster.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(cluster.code(), "invalid_request");
    let node = get(&app, "/v1/backups?scope=node").await;
    assert_eq!(node.status, StatusCode::OK);
    assert!(node.body.get("nodes").is_none(), "{}", node.body);

    // Without a backup directory, every route is disabled.
    drop(app);
    let app = router_with_config(ServerConfig::default().with_data_dir(dir.data()).unwrap());
    for (method, path) in [
        ("POST", path.as_str()),
        ("GET", "/v1/backups"),
        ("GET", "/v1/backups/same"),
        ("POST", "/v1/backups/same/restore"),
    ] {
        let reply = send(&app, method, path, &[], None).await;
        assert_eq!(reply.status, StatusCode::CONFLICT, "{method} {path}");
        assert_eq!(reply.code(), "backups_disabled");
    }
}

#[test]
fn the_backup_directory_is_validated() {
    let dir = TempDir::new("config");
    quiet();
    let error = ServerConfig::default()
        .with_backup_dir(dir.backups())
        .unwrap_err();
    assert!(
        error.to_string().contains("requires KNOTREL_DATA_DIR"),
        "{error}"
    );
    let with_data = || ServerConfig::default().with_data_dir(dir.data()).unwrap();
    for overlapping in [dir.data().join("backups"), dir.0.clone()] {
        let error = with_data().with_backup_dir(&overlapping).unwrap_err();
        assert!(error.to_string().contains("overlaps"), "{error}");
    }
    let error = with_data().with_backup_dir("").unwrap_err();
    assert!(error.to_string().contains("KNOTREL_BACKUP_DIR"), "{error}");
    let config = with_data().with_backup_dir(dir.backups()).unwrap();
    assert_eq!(
        config.backup_dir(),
        Some(std::fs::canonicalize(dir.backups()).unwrap().as_path())
    );
}

const ACME: [(&str, &str); 3] = [
    ("x-knotrel-auth-subject", "svc"),
    ("x-knotrel-auth-tenant", "acme"),
    ("x-knotrel-auth-roles", "read,mutate,graph-admin"),
];
const GLOBEX: [(&str, &str); 3] = [
    ("x-knotrel-auth-subject", "other"),
    ("x-knotrel-auth-tenant", "globex"),
    ("x-knotrel-auth-roles", "read,mutate,graph-admin"),
];
const OPERATOR: [(&str, &str); 2] = [
    ("x-knotrel-auth-subject", "ops"),
    ("x-knotrel-auth-roles", "graph-admin,tenant-admin"),
];

#[tokio::test]
async fn backups_stay_within_their_tenant() {
    let dir = TempDir::new("tenants");
    let app = tenant_server(&dir);
    let created = send(
        &app,
        "POST",
        "/v1/graphs",
        &ACME,
        Some(json!({"mode": "durable"})),
    )
    .await;
    assert_eq!(created.status, StatusCode::CREATED, "{:?}", created.body);
    let id = created.id();
    let backup = send(
        &app,
        "POST",
        &format!("/v1/graphs/{id}/backups"),
        &ACME,
        Some(json!({"backup_id": "acme-1"})),
    )
    .await;
    assert_eq!(backup.status, StatusCode::CREATED, "{:?}", backup.body);
    assert_eq!(backup.body["tenant"], "acme");

    // Another tenant sees nothing and restores nothing.
    let other = send(&app, "GET", "/v1/backups/acme-1", &GLOBEX, None).await;
    assert_eq!(other.code(), "backup_not_found");
    let listed = send(&app, "GET", "/v1/backups", &GLOBEX, None).await;
    assert!(listed.body["backups"].as_array().unwrap().is_empty());
    let stolen = send(&app, "POST", "/v1/backups/acme-1/restore", &GLOBEX, None).await;
    assert_eq!(stolen.status, StatusCode::NOT_FOUND);
    let backup_other = send(
        &app,
        "POST",
        &format!("/v1/graphs/{id}/backups"),
        &GLOBEX,
        None,
    )
    .await;
    assert_eq!(backup_other.code(), "graph_not_found");
    // Without graph-admin: forbidden.
    let reader = [
        ("x-knotrel-auth-subject", "r"),
        ("x-knotrel-auth-tenant", "acme"),
        ("x-knotrel-auth-roles", "read"),
    ];
    let forbidden = send(&app, "POST", "/v1/backups/acme-1/restore", &reader, None).await;
    assert_eq!(forbidden.status, StatusCode::FORBIDDEN);
    // A tenant administrator restores into the backup's tenant only.
    let wrong = send(
        &app,
        "POST",
        "/v1/backups/acme-1/restore?tenant=globex",
        &OPERATOR,
        None,
    )
    .await;
    assert_eq!(wrong.code(), "backup_not_found");
    let restored = send(
        &app,
        "POST",
        "/v1/backups/acme-1/restore?tenant=acme",
        &OPERATOR,
        None,
    )
    .await;
    assert_eq!(restored.status, StatusCode::CREATED, "{:?}", restored.body);
    assert_eq!(restored.body["tenant"], "acme");
    let mine = send(
        &app,
        "GET",
        &format!("/v1/graphs/{}", restored.id()),
        &ACME,
        None,
    )
    .await;
    assert_eq!(mine.status, StatusCode::OK);
}

#[tokio::test]
async fn a_snapshot_graph_restores_at_its_source_position_and_is_not_ready() {
    let dir = TempDir::new("snapshot");
    let app = server(&dir);
    let id = post(&app, "/v1/graphs", Some(json!({"mode": "source_managed"})))
        .await
        .id();
    let instance = {
        let request = Request::get("/v1/stats").body(Body::empty()).unwrap();
        let response = app.clone().oneshot(request).await.unwrap();
        response.headers()["x-knotrel-instance-id"]
            .to_str()
            .unwrap()
            .to_owned()
    };
    let feed = |route: &'static str, mut body: Value| {
        let app = app.clone();
        let id = id.clone();
        let instance = instance.clone();
        async move {
            let fields = body.as_object_mut().unwrap();
            fields.insert("instance_id".into(), json!(instance));
            fields.insert("feeder_session_id".into(), json!("feeder-1"));
            fields.insert("feeder_epoch".into(), json!(1));
            if route != "session" {
                fields.insert("graph_id".into(), json!(id));
            }
            send(
                &app,
                "POST",
                &format!("/v1/graphs/{id}/feeder/{route}"),
                &[("x-knotrel-instance-id", instance.as_str())],
                Some(body),
            )
            .await
        }
    };
    assert_eq!(
        feed("session", json!({"lease_duration_ms": 30_000}))
            .await
            .status,
        StatusCode::OK
    );
    let import = feed(
        "import",
        json!({"mode": "create_only", "source_id": "source-1", "source_epoch": "epoch-1",
               "source_position": "pos-10", "nodes": ["1", "2", "3"],
               "edges": [{"source": "1", "target": "2"}]}),
    )
    .await;
    assert_eq!(import.status, StatusCode::CREATED, "{:?}", import.body);
    let snapshot = post(&app, &format!("/v1/graphs/{id}/snapshots"), None).await;
    assert_eq!(snapshot.status, StatusCode::OK, "{:?}", snapshot.body);
    let backup = post(
        &app,
        &format!("/v1/graphs/{id}/backups"),
        Some(json!({"backup_id": "snap"})),
    )
    .await;
    assert_eq!(backup.status, StatusCode::CREATED, "{:?}", backup.body);
    assert_eq!(backup.body["kind"], "external_snapshot");

    let restored = post(&app, "/v1/backups/snap/restore", None).await;
    assert_eq!(restored.status, StatusCode::CREATED, "{:?}", restored.body);
    assert_eq!(restored.body["persistence"], "snapshot");
    let new = restored.id();
    let restored_stats = stats(&app, &new).await;
    assert_eq!(restored_stats["node_count"], 3, "{restored_stats:?}");
    // Never ready by itself: a restored snapshot reads as `stale` until a
    // feeder lease covers it, then waits for its feeder's barrier.
    assert_eq!(restored_stats["sync_status"], "stale", "{restored_stats:?}");
    assert_eq!(restored_stats["source_position"], "pos-10");
}

#[tokio::test]
async fn malformed_requests_are_refused_before_the_backup_directory() {
    let dir = TempDir::new("malformed");
    let app = server(&dir);
    let (id, _) = backed_up(&app, "m").await;
    let create = format!("/v1/graphs/{id}/backups");
    for (method, path) in [
        ("POST", format!("{create}?other=1")),
        ("POST", format!("{create}?tenant=acme")),
        ("GET", "/v1/backups?other=1".to_owned()),
        ("GET", "/v1/backups?tenant=acme".to_owned()),
        ("GET", "/v1/backups?limit=x".to_owned()),
        ("GET", "/v1/backups/m?other=1".to_owned()),
        ("GET", "/v1/backups/m?tenant=acme".to_owned()),
        ("POST", "/v1/backups/m/restore?other=1".to_owned()),
        ("POST", "/v1/backups/m/restore?tenant=acme".to_owned()),
    ] {
        let reply = send(&app, method, &path, &[], None).await;
        assert_eq!(
            reply.status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{method} {path}"
        );
    }
    let body = post(
        &app,
        "/v1/backups/m/restore",
        Some(json!({"keep_graph_id": 1})),
    )
    .await;
    assert_eq!(body.status, StatusCode::UNPROCESSABLE_ENTITY);
    let long_key = "k".repeat(65);
    let key = send(
        &app,
        "POST",
        "/v1/backups/m/restore",
        &[("idempotency-key", long_key.as_str())],
        None,
    )
    .await;
    assert_eq!(key.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(graph_ids(&app).await, [id]);
}

#[tokio::test]
async fn listing_skips_what_is_not_a_backup_and_reports_a_lost_directory() {
    let dir = TempDir::new("listing");
    let app = server(&dir);
    backed_up(&app, "l").await;
    std::fs::write(dir.backups().join("notes.txt"), b"not a backup").unwrap();
    std::fs::create_dir_all(dir.backups().join("partial")).unwrap();
    let listed = get(&app, "/v1/backups").await;
    assert_eq!(listed.body["backups"].as_array().unwrap().len(), 1);
    std::fs::remove_dir_all(dir.backups()).unwrap();
    let lost = get(&app, "/v1/backups").await;
    assert_eq!(lost.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(lost.code(), "unavailable");
}

#[tokio::test]
async fn a_deleted_restore_answers_its_retry_with_404() {
    let dir = TempDir::new("restore-deleted");
    let app = server(&dir);
    backed_up(&app, "d").await;
    let key = [("idempotency-key", "restore-d")];
    let first = send(&app, "POST", "/v1/backups/d/restore", &key, None).await;
    assert_eq!(first.status, StatusCode::CREATED, "{:?}", first.body);
    let path = format!("/v1/graphs/{}", first.id());
    assert_eq!(
        send(&app, "DELETE", &path, &[], None).await.status,
        StatusCode::NO_CONTENT
    );
    let retry = send(&app, "POST", "/v1/backups/d/restore", &key, None).await;
    assert_eq!(retry.status, StatusCode::NOT_FOUND);
    assert_eq!(retry.code(), "graph_not_found");
}

#[tokio::test]
async fn a_restore_respects_the_server_graph_limit() {
    let dir = TempDir::new("restore-limit");
    let app = server(&dir);
    let (id, _) = backed_up(&app, "full").await;
    drop(app);
    let app = router_with_config(
        ServerConfig::default()
            .with_max_graphs(1)
            .unwrap()
            .with_data_dir(dir.data())
            .unwrap()
            .with_backup_dir(dir.backups())
            .unwrap(),
    );
    let refused = post(&app, "/v1/backups/full/restore", None).await;
    assert_eq!(refused.status, StatusCode::CONFLICT, "{:?}", refused.body);
    assert_eq!(refused.code(), "graph_quota_exceeded");
    assert_eq!(graph_ids(&app).await, [id]);
    assert_eq!(graph_dirs(&dir), 1, "the restored files are removed");
}

#[tokio::test]
async fn a_backup_this_server_cannot_open_is_refused() {
    let dir = TempDir::new("restore-settings");
    let app = server(&dir);
    let created = post(
        &app,
        "/v1/graphs",
        Some(json!({"mode": "durable", "engine": "ett"})),
    )
    .await;
    assert_eq!(created.status, StatusCode::CREATED, "{:?}", created.body);
    let id = created.id();
    batch(&app, &id, json!([{"op": "add_node", "node": "1"}])).await;
    let backup = post(
        &app,
        &format!("/v1/graphs/{id}/backups"),
        Some(json!({"backup_id": "ett"})),
    )
    .await;
    assert_eq!(backup.status, StatusCode::CREATED, "{:?}", backup.body);
    let deleted = send(&app, "DELETE", &format!("/v1/graphs/{id}"), &[], None).await;
    assert_eq!(deleted.status, StatusCode::NO_CONTENT);
    drop(app);
    // Topology lifecycle needs an engine that supports it; ett does not.
    let app = router_with_config(
        ServerConfig::default()
            .with_topology_lifecycle(true)
            .unwrap()
            .with_data_dir(dir.data())
            .unwrap()
            .with_backup_dir(dir.backups())
            .unwrap(),
    );
    let refused = post(&app, "/v1/backups/ett/restore", None).await;
    assert_eq!(refused.status, StatusCode::CONFLICT, "{:?}", refused.body);
    assert_eq!(refused.code(), "backup_unsupported");
    assert_eq!(graph_dirs(&dir), 0);
}

#[tokio::test]
async fn a_restore_over_the_memory_budget_is_refused_before_anything_is_written() {
    let dir = TempDir::new("restore-memory");
    let app = server(&dir);
    backed_up(&app, "b").await;
    drop(app);
    quiet();
    let app = router_with_config(
        ServerConfig::default()
            .with_memory_budget(512)
            .unwrap()
            .with_data_dir(dir.data())
            .unwrap()
            .with_backup_dir(dir.backups())
            .unwrap(),
    );
    let before = graph_dirs(&dir);
    let refused = post(&app, "/v1/backups/b/restore", None).await;
    assert_eq!(refused.status, StatusCode::CONFLICT, "{:?}", refused.body);
    // The catalogued graph already fills the budget.
    assert_eq!(refused.code(), "memory_budget_exceeded");
    assert_eq!(graph_dirs(&dir), before);
}

fn state_version(stats: &Value) -> u64 {
    stats["state_version"].as_str().unwrap().parse().unwrap()
}

#[tokio::test]
async fn a_replace_restores_the_backup_after_every_seen_position() {
    let dir = TempDir::new("replace");
    let app = server(&dir);
    let (id, _) = backed_up(&app, "orders-1").await;
    let before = state_version(&stats(&app, &id).await);
    assert_eq!(before, 6);
    let path = format!("/v1/graphs/{id}/replace");
    let replaced = post(&app, &path, Some(json!({"backup_id": "orders-1"}))).await;
    assert_eq!(replaced.status, StatusCode::OK, "{:?}", replaced.body);
    assert_eq!(replaced.body["id"], id.as_str());
    assert_eq!(replaced.body["name"], "orders");
    assert_eq!(replaced.body["restore"]["backup_id"], "orders-1");
    // E (4) shifted past the replaced graph's position (6).
    assert_eq!(replaced.body["restore"]["end_position"], "11");
    // The backup's content, at a state version after every one seen.
    let after = stats(&app, &id).await;
    assert_eq!(
        (after["node_count"].clone(), after["edge_count"].clone()),
        (json!(3), json!(1))
    );
    assert_eq!(state_version(&after), 11);
    assert!(!connected(&app, &id, "2", "3").await);
    assert_eq!(graph_ids(&app).await, std::slice::from_ref(&id));
    let graphs = dir.data().join("graphs");
    assert!(!graphs.join(format!("{id}.replace")).exists());
    assert!(!graphs.join(format!("{id}.replaced")).exists());
    // Writes continue from there, durably.
    batch(&app, &id, json!([{"op": "add_node", "node": "9"}])).await;
    assert_eq!(state_version(&stats(&app, &id).await), 12);
    drop(app);
    let app = server(&dir);
    let restarted = stats(&app, &id).await;
    assert_eq!(restarted["node_count"], 4);
    assert_eq!(state_version(&restarted), 12);
    // A backup of the replaced graph replaces it again.
    let again = post(&app, &path, Some(json!({"backup_id": "orders-1"}))).await;
    assert_eq!(again.status, StatusCode::OK, "{:?}", again.body);
    assert_eq!(again.body["restore"]["end_position"], "17");
}

#[tokio::test]
async fn a_replace_refuses_another_graphs_backup_and_leaves_the_graph_unchanged() {
    let dir = TempDir::new("replace-refused");
    let app = server(&dir);
    let (id, _) = backed_up(&app, "orders-1").await;
    let other = durable_graph(&app).await;
    let path = |id: &str| format!("/v1/graphs/{id}/replace");
    let mismatch = post(&app, &path(&other), Some(json!({"backup_id": "orders-1"}))).await;
    assert_eq!(mismatch.status, StatusCode::CONFLICT, "{:?}", mismatch.body);
    assert_eq!(mismatch.code(), "backup_unsupported");
    assert!(
        mismatch.body["message"].as_str().unwrap().contains(&id),
        "{:?}",
        mismatch.body
    );
    let missing = post(&app, &path(&id), Some(json!({"backup_id": "nope"}))).await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
    for body in [
        None,
        Some(json!({})),
        Some(json!({"backup_id": "orders-1", "x": 1})),
    ] {
        let reply = post(&app, &path(&id), body).await;
        assert_eq!(
            reply.status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{:?}",
            reply.body
        );
    }
    let unknown = post(
        &app,
        &path("g_unknown"),
        Some(json!({"backup_id": "orders-1"})),
    )
    .await;
    assert_eq!(unknown.status, StatusCode::NOT_FOUND);
    // A damaged backup is refused before the graph is touched.
    let segments = dir.backups().join("orders-1").join("checkpoint");
    let mut bytes = std::fs::read(&segments).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 1;
    std::fs::write(&segments, bytes).unwrap();
    let corrupt = post(&app, &path(&id), Some(json!({"backup_id": "orders-1"}))).await;
    assert_eq!(
        corrupt.status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{:?}",
        corrupt.body
    );
    assert_eq!(corrupt.code(), "backup_corrupt");
    let unchanged = stats(&app, &id).await;
    assert_eq!(unchanged["node_count"], 4);
    assert_eq!(state_version(&unchanged), 6);
    assert!(connected(&app, &id, "2", "3").await);
    assert!(
        !dir.data()
            .join("graphs")
            .join(format!("{id}.replace"))
            .exists()
    );
    batch(&app, &id, json!([{"op": "add_node", "node": "9"}])).await;
}

#[tokio::test]
async fn a_replace_needs_a_backup_of_the_graphs_own_kind() {
    let dir = TempDir::new("replace-kind");
    let app = server(&dir);
    let (durable, _) = backed_up(&app, "orders-1").await;
    let fed = SnapshotGraph::ready(&app, "compact-bfs").await;
    fed.backup("snap-1").await;
    for (id, backup) in [(&fed.id, "orders-1"), (&durable, "snap-1")] {
        let reply = post(
            &app,
            &format!("/v1/graphs/{id}/replace"),
            Some(json!({"backup_id": backup})),
        )
        .await;
        assert_eq!(reply.status, StatusCode::CONFLICT, "{:?}", reply.body);
        assert_eq!(reply.code(), "backup_unsupported");
    }
    // The backup of another snapshot graph.
    let other = SnapshotGraph::ready(&app, "compact-bfs").await;
    let mismatch = other.replace("snap-1").await;
    assert_eq!(mismatch.status, StatusCode::CONFLICT, "{:?}", mismatch.body);
    assert_eq!(mismatch.code(), "backup_unsupported");
    fed.assert_unchanged().await;
    assert_eq!(stats(&app, &durable).await["node_count"], 4);
}

/// The stats of graph `id` once its restore at startup has finished.
async fn settled_stats(app: &Router, id: &str) -> Value {
    for _ in 0..500 {
        let reply = get(app, &format!("/v1/graphs/{id}/stats")).await;
        if reply.status != StatusCode::SERVICE_UNAVAILABLE {
            return reply.body;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("graph {id} is still restoring");
}

/// The engines of every graph-level test.
const ENGINES: [&str; 4] = ["compact-bfs", "ett", "hdt", "cluster-forest"];

/// The server instance, from the response headers of the default graph.
async fn instance_id(app: &Router) -> String {
    let request = Request::get("/v1/stats").body(Body::empty()).unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    response.headers()["x-knotrel-instance-id"]
        .to_str()
        .unwrap()
        .to_owned()
}

/// A created `external/snapshot` graph and its feeder (session `feeder-1`,
/// epoch 1, source `source-1` at epoch `epoch-1`).
struct SnapshotGraph<'a> {
    app: &'a Router,
    id: String,
    instance: String,
}

impl<'a> SnapshotGraph<'a> {
    /// A graph of `engine` imported at `pos-10` with nodes 1–3 and edge
    /// 1–2, made ready by a barrier, then snapshotted.
    async fn ready(app: &'a Router, engine: &str) -> Self {
        let created = post(
            app,
            "/v1/graphs",
            Some(json!({"mode": "source_managed", "engine": engine, "name": "edges"})),
        )
        .await;
        assert_eq!(created.status, StatusCode::CREATED, "{:?}", created.body);
        let graph = Self {
            app,
            id: created.id(),
            instance: instance_id(app).await,
        };
        let session = graph
            .feed("session", json!({"lease_duration_ms": 60_000}))
            .await;
        assert_eq!(session.status, StatusCode::OK, "{:?}", session.body);
        let import = graph
            .feed(
                "import",
                json!({"mode": "create_only", "source_id": "source-1",
                       "source_epoch": "epoch-1", "source_position": "pos-10",
                       "nodes": ["1", "2", "3"], "edges": [{"source": "1", "target": "2"}]}),
            )
            .await;
        assert_eq!(import.status, StatusCode::CREATED, "{:?}", import.body);
        let barrier = graph.barrier(1, 0, "pos-10").await;
        assert_eq!(barrier.status, StatusCode::OK, "{:?}", barrier.body);
        let snapshot = post(app, &format!("/v1/graphs/{}/snapshots", graph.id), None).await;
        assert_eq!(snapshot.status, StatusCode::OK, "{:?}", snapshot.body);
        graph
    }

    /// Posts `body` to feeder route `route`, with the session fields.
    async fn feed(&self, route: &str, mut body: Value) -> Reply {
        let fields = body.as_object_mut().unwrap();
        fields.insert("instance_id".into(), json!(self.instance));
        fields.insert("feeder_session_id".into(), json!("feeder-1"));
        fields.insert("feeder_epoch".into(), json!(1));
        if route != "session" {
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

    async fn barrier(&self, generation: u64, sequence: u64, position: &str) -> Reply {
        self.feed(
            "barrier",
            json!({"generation": generation, "barrier_delivery_sequence": sequence,
                   "barrier_source_position": position}),
        )
        .await
    }

    /// Event 1 of `generation`: link 2–3 at `pos-11`.
    async fn link_2_3(&self, generation: u64) -> Reply {
        self.feed(
            "events",
            json!({"generation": generation, "source_id": "source-1", "source_epoch": "epoch-1",
                   "events": [{"event_id": format!("e-{generation}"), "delivery_sequence": 1,
                               "prev_delivery_sequence": 0, "source_position": "pos-11",
                               "prev_source_position": "pos-10", "op": "link",
                               "source": "2", "target": "3"}]}),
        )
        .await
    }

    async fn backup(&self, backup_id: &str) {
        let backup = post(
            self.app,
            &format!("/v1/graphs/{}/backups", self.id),
            Some(json!({ "backup_id": backup_id })),
        )
        .await;
        assert_eq!(backup.status, StatusCode::CREATED, "{:?}", backup.body);
        assert_eq!(backup.body["kind"], "external_snapshot");
    }

    async fn replace(&self, backup_id: &str) -> Reply {
        post(
            self.app,
            &format!("/v1/graphs/{}/replace", self.id),
            Some(json!({ "backup_id": backup_id })),
        )
        .await
    }

    async fn stats(&self) -> Value {
        stats(self.app, &self.id).await
    }

    /// Still generation 1 after the import, ready, with nodes 1–3 and edge
    /// 1–2, and no staged replace left.
    async fn assert_unchanged(&self) {
        let stats = self.stats().await;
        assert_eq!(stats["generation"], 1, "{stats:?}");
        assert_eq!(stats["sync_status"], "ready", "{stats:?}");
        assert_eq!(
            (stats["node_count"].clone(), stats["edge_count"].clone()),
            (json!(3), json!(1)),
            "{stats:?}"
        );
        assert_eq!(stats["source_position"], "pos-10", "{stats:?}");
    }
}

#[tokio::test]
async fn an_external_snapshot_graph_is_replaced_in_place_and_waits_for_its_barrier() {
    for engine in ENGINES {
        let dir = TempDir::new(&format!("replace-snapshot-{engine}"));
        let app = server(&dir);
        let graph = SnapshotGraph::ready(&app, engine).await;
        graph.backup("snap").await;
        // After the backup: edge 2–3 at pos-11.
        let linked = graph.link_2_3(1).await;
        assert_eq!(linked.status, StatusCode::OK, "{engine}: {:?}", linked.body);
        let before = graph.stats().await;
        assert_eq!(before["edge_count"], 2, "{engine}");
        assert_eq!(before["source_position"], "pos-11", "{engine}");

        let replaced = graph.replace("snap").await;
        assert_eq!(
            replaced.status,
            StatusCode::OK,
            "{engine}: {:?}",
            replaced.body
        );
        assert_eq!(replaced.body["id"], graph.id.as_str());
        assert_eq!(replaced.body["name"], "edges");
        assert_eq!(replaced.body["engine"], engine);
        assert_eq!(replaced.body["persistence"], "snapshot");
        assert_eq!(replaced.body["restore"]["backup_id"], "snap");
        assert_eq!(replaced.body["restore"]["records_replayed"], 0);

        // The backup's content and source position, in the next generation,
        // catching up: never ready before the feeder's barrier.
        let after = graph.stats().await;
        assert_eq!(
            (after["node_count"].clone(), after["edge_count"].clone()),
            (json!(3), json!(1)),
            "{engine}: {after:?}"
        );
        assert_eq!(after["generation"], 2, "{engine}: {after:?}");
        assert_eq!(after["source_position"], "pos-10", "{engine}: {after:?}");
        assert_eq!(after["state_version"], "0", "{engine}: {after:?}");
        assert_eq!(after["applied_delivery_sequence"], 0, "{engine}: {after:?}");
        assert_eq!(after["sync_status"], "catching_up", "{engine}: {after:?}");
        assert!(
            after["restored_snapshot"].is_object(),
            "{engine}: {after:?}"
        );
        assert!(!connected(&app, &graph.id, "2", "3").await, "{engine}");
        assert!(
            !dir.data()
                .join("graphs")
                .join(format!("{}.replace", graph.id))
                .exists()
        );
        assert!(
            !dir.data()
                .join("graphs")
                .join(format!("{}.replaced", graph.id))
                .exists()
        );

        // The feeder keeps its session: its old generation is stale, and it
        // resumes from the reported position.
        let stale = graph.link_2_3(1).await;
        assert_eq!(
            stale.status,
            StatusCode::CONFLICT,
            "{engine}: {:?}",
            stale.body
        );
        assert_eq!(stale.code(), "stale_generation", "{engine}");
        let barrier = graph.barrier(2, 0, "pos-10").await;
        assert_eq!(
            barrier.status,
            StatusCode::OK,
            "{engine}: {:?}",
            barrier.body
        );
        assert_eq!(graph.stats().await["sync_status"], "ready", "{engine}");
        let resumed = graph.link_2_3(2).await;
        assert_eq!(
            resumed.status,
            StatusCode::OK,
            "{engine}: {:?}",
            resumed.body
        );
        assert!(connected(&app, &graph.id, "2", "3").await, "{engine}");

        // After a restart the graph restores the backup's snapshot, its
        // newest, and catches up again.
        let id = graph.id.clone();
        drop(graph);
        drop(app);
        let app = server(&dir);
        let restarted = settled_stats(&app, &id).await;
        assert_eq!(restarted["edge_count"], 1, "{engine}: {restarted:?}");
        assert_eq!(
            restarted["source_position"], "pos-10",
            "{engine}: {restarted:?}"
        );
        assert_eq!(restarted["sync_status"], "stale", "{engine}: {restarted:?}");
    }
}

#[tokio::test]
async fn a_refused_snapshot_replace_leaves_the_graph_unchanged() {
    let dir = TempDir::new("replace-snapshot-refused");
    let app = server(&dir);
    let graph = SnapshotGraph::ready(&app, "ett").await;
    graph.backup("snap").await;
    let missing = graph.replace("nope").await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
    // A damaged backup is refused before the graph is touched.
    // The snapshot is the set's `checkpoint` file.
    let snapshot = dir.backups().join("snap").join("checkpoint");
    let mut bytes = std::fs::read(&snapshot).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 1;
    std::fs::write(&snapshot, bytes).unwrap();
    let corrupt = graph.replace("snap").await;
    assert_eq!(
        corrupt.status,
        StatusCode::UNPROCESSABLE_ENTITY,
        "{:?}",
        corrupt.body
    );
    assert_eq!(corrupt.code(), "backup_corrupt");
    graph.assert_unchanged().await;
    assert!(
        !dir.data()
            .join("graphs")
            .join(format!("{}.replace", graph.id))
            .exists()
    );
    // The feeder carries on in its generation.
    let linked = graph.link_2_3(1).await;
    assert_eq!(linked.status, StatusCode::OK, "{:?}", linked.body);
}

#[tokio::test]
async fn a_snapshot_replace_over_the_memory_budget_leaves_the_graph_unchanged() {
    let dir = TempDir::new("replace-snapshot-memory");
    let app = server(&dir);
    let id = {
        let graph = SnapshotGraph::ready(&app, "compact-bfs").await;
        graph.backup("snap").await;
        graph.id.clone()
    };
    drop(app);
    quiet();
    let app = router_with_config(
        ServerConfig::default()
            .with_memory_budget(512)
            .unwrap()
            .with_data_dir(dir.data())
            .unwrap()
            .with_backup_dir(dir.backups())
            .unwrap(),
    );
    let before = settled_stats(&app, &id).await;
    assert_eq!(before["edge_count"], 1, "{before:?}");
    let refused = post(
        &app,
        &format!("/v1/graphs/{id}/replace"),
        Some(json!({"backup_id": "snap"})),
    )
    .await;
    assert_eq!(refused.status, StatusCode::CONFLICT, "{:?}", refused.body);
    assert_eq!(refused.code(), "memory_budget_exceeded");
    let after = stats(&app, &id).await;
    assert_eq!(after["generation"], before["generation"]);
    assert_eq!(after["edge_count"], 1);
    assert!(
        !dir.data()
            .join("graphs")
            .join(format!("{id}.replace"))
            .exists()
    );
}

#[tokio::test]
async fn an_unloaded_snapshot_graph_is_loaded_then_replaced_within_its_budget() {
    let dir = TempDir::new("replace-snapshot-bounded");
    let config = || {
        ServerConfig::default()
            .with_memory_budget(64 << 20)
            .unwrap()
            .with_data_dir(dir.data())
            .unwrap()
            .with_backup_dir(dir.backups())
            .unwrap()
    };
    quiet();
    let app = router_with_config(config());
    let created = post(
        &app,
        "/v1/graphs",
        Some(json!({"mode": "source_managed", "residency": "bounded"})),
    )
    .await;
    assert_eq!(created.status, StatusCode::CREATED, "{:?}", created.body);
    let graph = SnapshotGraph {
        app: &app,
        id: created.id(),
        instance: instance_id(&app).await,
    };
    let session = graph
        .feed("session", json!({"lease_duration_ms": 60_000}))
        .await;
    assert_eq!(session.status, StatusCode::OK, "{:?}", session.body);
    let import = graph
        .feed(
            "import",
            json!({"mode": "create_only", "source_id": "source-1", "source_epoch": "epoch-1",
                   "source_position": "pos-10", "nodes": ["1", "2"],
                   "edges": [{"source": "1", "target": "2"}]}),
        )
        .await;
    assert_eq!(import.status, StatusCode::CREATED, "{:?}", import.body);
    let snapshot = post(&app, &format!("/v1/graphs/{}/snapshots", graph.id), None).await;
    assert_eq!(snapshot.status, StatusCode::OK, "{:?}", snapshot.body);
    graph.backup("snap").await;
    let id = graph.id.clone();
    drop(graph);
    drop(app);
    // After a restart the `bounded` graph is registered unloaded.
    let app = router_with_config(config());
    let resource = get(&app, &format!("/v1/graphs/{id}")).await;
    assert_eq!(
        resource.body["residency_state"], "unloaded",
        "{:?}",
        resource.body
    );
    let replaced = post(
        &app,
        &format!("/v1/graphs/{id}/replace"),
        Some(json!({"backup_id": "snap"})),
    )
    .await;
    assert_eq!(replaced.status, StatusCode::OK, "{:?}", replaced.body);
    assert_eq!(
        replaced.body["residency_state"], "resident",
        "{:?}",
        replaced.body
    );
    let after = stats(&app, &id).await;
    assert_eq!(after["edge_count"], 1, "{after:?}");
    assert_eq!(after["source_position"], "pos-10", "{after:?}");
    // Loaded as generation 1, replaced as generation 2.
    assert_eq!(after["generation"], 2, "{after:?}");
    assert_eq!(get(&app, "/v1/stats").await.status, StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_admitted_during_a_replace_complete_before_it() {
    let dir = TempDir::new("replace-writes");
    let app = server(&dir);
    let id = durable_graph(&app).await;
    // Enough records that staging takes a while.
    for chunk in 0..40 {
        let operations: Vec<Value> = (0..25)
            .map(|n| json!({"op": "add_node", "node": (100_000 + chunk * 25 + n).to_string()}))
            .collect();
        batch(&app, &id, Value::Array(operations)).await;
    }
    let backup = post(
        &app,
        &format!("/v1/graphs/{id}/backups"),
        Some(json!({"backup_id": "big"})),
    )
    .await;
    assert_eq!(backup.status, StatusCode::CREATED, "{:?}", backup.body);
    let writer = {
        let app = app.clone();
        let id = id.clone();
        tokio::spawn(async move {
            for n in 0..200 {
                batch(
                    &app,
                    &id,
                    json!([{"op": "add_node", "node": (900_000 + n).to_string()}]),
                )
                .await;
            }
        })
    };
    let replaced = post(
        &app,
        &format!("/v1/graphs/{id}/replace"),
        Some(json!({"backup_id": "big"})),
    )
    .await;
    assert_eq!(replaced.status, StatusCode::OK, "{:?}", replaced.body);
    writer.await.unwrap();
    // Whatever the interleaving: the replace's end position follows every
    // write admitted before it, and later writes follow it.
    let end: u64 = replaced.body["restore"]["end_position"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let after = stats(&app, &id).await;
    let written_after = after["node_count"].as_u64().unwrap() - 1000;
    assert_eq!(state_version(&after), end + written_after);
    assert!(end > 1000);
}

#[tokio::test]
async fn a_graph_comes_back_after_the_loss_of_its_whole_data_directory() {
    let dir = TempDir::new("node-loss");
    let app = server(&dir);
    let (id, _) = backed_up(&app, "b").await;
    drop(app);
    // The node is gone: only the backup directory survives.
    std::fs::remove_dir_all(dir.data()).unwrap();
    let app = server(&dir);
    assert!(graph_ids(&app).await.is_empty());
    let restored = post(
        &app,
        "/v1/backups/b/restore",
        Some(json!({"keep_graph_id": true})),
    )
    .await;
    assert_eq!(restored.status, StatusCode::CREATED, "{:?}", restored.body);
    assert_eq!(restored.id(), id);
    let at_e = stats(&app, &id).await;
    assert_eq!(
        (at_e["node_count"].clone(), at_e["edge_count"].clone()),
        (json!(3), json!(1))
    );
    assert_eq!(state_version(&at_e), 4);
    batch(&app, &id, json!([{"op": "add_node", "node": "7"}])).await;
    drop(app);
    let app = server(&dir);
    assert_eq!(stats(&app, &id).await["node_count"], 4);
}

#[tokio::test]
async fn a_replace_over_the_memory_budget_leaves_the_graph_unchanged() {
    let dir = TempDir::new("replace-memory");
    let app = server(&dir);
    let (id, _) = backed_up(&app, "b").await;
    drop(app);
    quiet();
    let app = router_with_config(
        ServerConfig::default()
            .with_memory_budget(512)
            .unwrap()
            .with_data_dir(dir.data())
            .unwrap()
            .with_backup_dir(dir.backups())
            .unwrap(),
    );
    let refused = post(
        &app,
        &format!("/v1/graphs/{id}/replace"),
        Some(json!({"backup_id": "b"})),
    )
    .await;
    assert_eq!(refused.status, StatusCode::CONFLICT, "{:?}", refused.body);
    assert_eq!(refused.code(), "memory_budget_exceeded");
    assert_eq!(stats(&app, &id).await["node_count"], 4);
    assert!(
        !dir.data()
            .join("graphs")
            .join(format!("{id}.replace"))
            .exists()
    );
}

/// A keyed batch of three links from `from`, on graph `id`.
async fn keyed_batch(app: &Router, id: &str, key: &str, from: u64) -> Reply {
    let operations: Vec<Value> = (from..from + 3)
        .map(|n| json!({"op": "link", "source": n.to_string(), "target": (n + 1).to_string()}))
        .collect();
    let reply = send(
        app,
        "POST",
        &format!("/v1/graphs/{id}/batch"),
        &[("idempotency-key", key)],
        Some(json!({ "operations": operations })),
    )
    .await;
    assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
    reply
}

fn version_of(reply: &Reply) -> u64 {
    reply.version.as_deref().unwrap().parse().unwrap()
}

/// A durable graph whose keyed batch `k` (positions 0 to 3) is in the
/// backup `backup_id`; one more batch follows the backup (position 6).
async fn keyed_backup(app: &Router, backup_id: &str) -> (String, Reply) {
    let id = durable_graph(app).await;
    let keyed = keyed_batch(app, &id, "k", 1).await;
    assert_eq!(keyed.version.as_deref(), Some("3"));
    let backup = post(
        app,
        &format!("/v1/graphs/{id}/backups"),
        Some(json!({"backup_id": backup_id})),
    )
    .await;
    assert_eq!(backup.status, StatusCode::CREATED, "{:?}", backup.body);
    keyed_batch(app, &id, "after-backup", 20).await;
    (id, keyed)
}

#[tokio::test]
async fn a_restored_graph_replays_a_key_at_the_version_its_batch_committed_at() {
    let dir = TempDir::new("restore-replay");
    let app = server(&dir);
    let (_, keyed) = keyed_backup(&app, "keyed-1").await;
    let restored = post(&app, "/v1/backups/keyed-1/restore", None).await;
    assert_eq!(restored.status, StatusCode::CREATED, "{:?}", restored.body);
    let copy = restored.id();
    keyed_batch(&app, &copy, "new", 40).await;
    assert_eq!(state_version(&stats(&app, &copy).await), 6);
    // The window recorded at E, at the positions of the backup.
    let replayed = keyed_batch(&app, &copy, "k", 1).await;
    assert_eq!(replayed.version, keyed.version);
    assert_eq!(replayed.body, keyed.body);
    assert_eq!(
        state_version(&stats(&app, &copy).await),
        6,
        "applied nothing"
    );
}

#[tokio::test]
async fn a_replaced_graph_replays_a_key_at_its_shifted_position() {
    let dir = TempDir::new("replace-replay");
    let app = server(&dir);
    let (id, keyed) = keyed_backup(&app, "keyed-2").await;
    let path = format!("/v1/graphs/{id}/replace");
    let replaced = post(&app, &path, Some(json!({"backup_id": "keyed-2"}))).await;
    assert_eq!(replaced.status, StatusCode::OK, "{:?}", replaced.body);
    // E (3) shifted past the replaced graph's position (6): 10.
    assert_eq!(replaced.body["restore"]["end_position"], "10");
    keyed_batch(&app, &id, "new", 40).await;
    assert_eq!(state_version(&stats(&app, &id).await), 13);
    // The batch's record and its window entry are shifted alike: its
    // position in the graph's log is now 3 + 7, a version no other content
    // ever had, and the documented arithmetic gives the shifted start.
    let replayed = keyed_batch(&app, &id, "k", 1).await;
    assert_eq!(version_of(&replayed), version_of(&keyed) + 7);
    assert_eq!(version_of(&replayed) - 3, 7, "start = version - changes");
    assert!(
        replayed.etag.as_deref().unwrap().contains(".10."),
        "{:?}",
        replayed.etag
    );
    assert_eq!(replayed.body, keyed.body);
    assert_eq!(
        state_version(&stats(&app, &id).await),
        13,
        "applied nothing"
    );
}
