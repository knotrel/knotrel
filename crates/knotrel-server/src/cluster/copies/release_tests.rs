//! Releases of quarantined copies on nodes of one process sharing an
//! in-memory control plane: what comes back, that the copy never changes,
//! and that a refused or failed release creates nothing.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use knotrel_cluster::{
    Conflict, ControlPlane, ControlPlaneError, Epoch, GraphState, MemoryControlPlane,
};
use knotrel_runtime::TenantId;
use serde_json::{Value, json};
use tower::ServiceExt;

use super::*;
use crate::migration::test_support::{
    Build, Feeder, Node, Process, create, fed, link, node, node_built, post_json, stats,
};
use crate::scripted_plane::ScriptedPlane;

/// The links of a durable graph under test: a path from 0 to 5.
const LINKS: u64 = 5;

async fn release_with(node: &Node, id: &str, key: Option<&str>) -> (StatusCode, Value) {
    let mut request = Request::post(format!("/v1/cluster/copies/{id}/release"));
    if let Some(key) = key {
        request = request.header("idempotency-key", key);
    }
    let request = request.body(Body::empty()).unwrap();
    let response = node.app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

async fn quarantine(node: &Node, id: &str) {
    let tenant = TenantId::local_default();
    node.cluster().quarantine_durably(&tenant, id).await;
}

/// A durable graph of `node` with [`LINKS`] links.
async fn ledger(node: &Node) -> String {
    let body = json!({"mode": "durable", "name": "ledger", "metadata": {"team": "core"}});
    let id = create(node, body).await;
    for source in 0..LINKS {
        link(node, &id, source).await;
    }
    id
}

fn dir(node: &Node, id: &str) -> PathBuf {
    let layout = node.cluster().data_dir().catalog().layout().clone();
    layout.graph(&GraphId::parse(id).unwrap()).dir
}

/// The contents of every graph file in `dir`, lock files excluded.
fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(files(&path));
        } else if path.extension().is_some_and(|end| end != "lock") {
            found.insert(path.clone(), std::fs::read(&path).unwrap());
        }
    }
    found
}

/// The graph directories of `node`.
fn directories(node: &Node) -> usize {
    let layout = node.cluster().data_dir().catalog().layout().clone();
    std::fs::read_dir(layout.graphs_dir()).unwrap().count()
}

async fn connected(node: &Node, id: &str, source: u64, target: u64) -> Value {
    let query =
        json!({"op": "connected", "source": source.to_string(), "target": target.to_string()});
    let (status, body) = post_json(&node.app, &format!("/v1/graphs/{id}/operations"), query).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body["connected"].clone()
}

#[tokio::test]
async fn a_released_durable_copy_is_a_new_graph_and_the_copy_stays() {
    let plane = MemoryControlPlane::new();
    let mut process = Process::start(&plane, "n1", Build::default).await;
    let id = ledger(process.node()).await;
    // Released from a snapshot and the records after it, too.
    let path = format!("/v1/graphs/{id}/snapshots");
    let (status, body) = post_json(&process.node().app, &path, json!({})).await;
    assert!(status.is_success(), "{body}");
    link(process.node(), &id, LINKS).await;
    quarantine(process.node(), &id).await;
    // While the copy is still loaded, and once it no longer is.
    for restarted in [false, true] {
        if restarted {
            process.crash().await;
            process.restart().await;
        }
        let n1 = process.node();
        let before = files(&dir(n1, &id));
        let (status, body) = release_with(n1, &id, None).await;
        assert_eq!(status, StatusCode::CREATED, "{body}");
        let new = body["id"].as_str().unwrap();
        assert_ne!(new, id);
        assert_eq!(body["name"], "ledger");
        assert_eq!(body["metadata"], json!({"team": "core"}));
        let summary = &body["release"];
        assert_eq!(summary["copy_of"], id.as_str());
        assert_eq!(summary["recorded_by"], "n1");
        assert_eq!(summary["epoch"], "1");
        assert_eq!(summary["generation"], Value::Null);
        assert_eq!(summary["position"], (LINKS + 1).to_string());
        assert_eq!(summary["truncated_bytes"], 0);

        assert_eq!(connected(n1, new, 0, LINKS + 1).await, true);
        link(n1, new, LINKS + 1).await;
        let graph = knotrel_cluster::GraphId::new(new).unwrap();
        let entry = n1.client.graph(graph).await.unwrap().unwrap().value;
        assert_eq!(
            (entry.state, entry.epoch),
            (GraphState::Active, Epoch::new(1))
        );
        // The copy: quarantined, unchanged, and still released again.
        assert_eq!(files(&dir(n1, &id)), before);
        let copies = n1.cluster().copies();
        assert_eq!(copies.len(), 1);
        assert_eq!(copies[0].graph.graph_id, id);
        assert_eq!(copies[0].state, CopyState::Quarantined);
        assert_ne!(stats(n1, &id).await.status, StatusCode::OK);
    }
}

#[tokio::test]
async fn a_released_source_managed_copy_waits_for_its_feeder() {
    let plane = MemoryControlPlane::new();
    let n1 = node(&plane, "n1").await;
    let id = fed(&n1, 2).await;
    let empty = create(&n1, json!({"mode": "source_managed"})).await;
    let path = format!("/v1/graphs/{id}/snapshots");
    let (status, body) = post_json(&n1.app, &path, json!({})).await;
    assert!(status.is_success(), "{body}");
    quarantine(&n1, &id).await;
    let (status, body) = release_with(&n1, &id, None).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let new = body["id"].as_str().unwrap();
    assert_ne!(body["status"], "ready", "{body}");
    assert!(body["release"]["generation"].is_string(), "{body}");
    let feeder = Feeder::on(&n1, new).await;
    let session = feeder.session().await;
    assert_eq!(session.status, StatusCode::OK, "{}", session.body);

    // A copy that never had a snapshot holds nothing to release.
    quarantine(&n1, &empty).await;
    let before = directories(&n1);
    let (status, body) = release_with(&n1, &empty, None).await;
    assert_eq!(
        (status, &body["code"]),
        (StatusCode::UNPROCESSABLE_ENTITY, &json!("copy_corrupt"))
    );
    assert_eq!(directories(&n1), before);
}

#[tokio::test]
async fn a_corrupt_copy_is_refused_and_creates_nothing() {
    let plane = MemoryControlPlane::new();
    let n1 = node(&plane, "n1").await;
    let id = ledger(&n1).await;
    quarantine(&n1, &id).await;
    let wal = dir(&n1, &id).join("wal");
    let segment = files(&wal).into_keys().next().unwrap();
    let mut bytes = std::fs::read(&segment).unwrap();
    // The segment's header: not a torn tail.
    bytes[10] ^= 0xff;
    std::fs::write(&segment, &bytes).unwrap();
    let before = directories(&n1);
    let (status, body) = release_with(&n1, &id, None).await;
    assert_eq!(
        (status, &body["code"]),
        (StatusCode::UNPROCESSABLE_ENTITY, &json!("copy_corrupt")),
        "{body}"
    );
    assert_eq!(directories(&n1), before);
    assert_eq!(n1.cluster().copies().len(), 1);
    assert_eq!(std::fs::read(&segment).unwrap(), bytes);
}

#[tokio::test]
async fn a_torn_tail_is_left_out_and_reported() {
    let plane = MemoryControlPlane::new();
    let n1 = node(&plane, "n1").await;
    let id = ledger(&n1).await;
    quarantine(&n1, &id).await;
    let wal = dir(&n1, &id).join("wal");
    let segment = files(&wal).into_keys().next().unwrap();
    let mut bytes = std::fs::read(&segment).unwrap();
    bytes.truncate(bytes.len() - 3);
    std::fs::write(&segment, &bytes).unwrap();
    let (status, body) = release_with(&n1, &id, None).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let new = body["id"].as_str().unwrap();
    assert_eq!(body["release"]["position"], (LINKS - 1).to_string());
    assert!(body["release"]["truncated_bytes"].as_u64().unwrap() > 0);
    assert_eq!(connected(&n1, new, 0, LINKS - 1).await, true);
    assert_eq!(std::fs::read(&segment).unwrap(), bytes);
}

#[tokio::test]
async fn only_a_quarantined_copy_is_released() {
    let plane = MemoryControlPlane::new();
    let mut process = Process::start(&plane, "n1", Build::default).await;
    let id = ledger(process.node()).await;
    let (status, body) = release_with(process.node(), &id, None).await;
    assert_eq!(
        (status, &body["code"]),
        (StatusCode::NOT_FOUND, &json!("graph_not_found"))
    );
    let (status, _) = release_with(process.node(), "nonsense", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    // Another node's copy is adopted, not released.
    process.crash().await;
    process.restart_as("n3").await;
    let (status, body) = release_with(process.node(), &id, None).await;
    assert_eq!(
        (status, &body["code"]),
        (StatusCode::CONFLICT, &json!("release_refused"))
    );
}

#[tokio::test]
async fn a_retried_release_answers_the_same_graph() {
    let plane = MemoryControlPlane::new();
    let n1 = node(&plane, "n1").await;
    let (id, other) = (ledger(&n1).await, ledger(&n1).await);
    quarantine(&n1, &id).await;
    quarantine(&n1, &other).await;
    let (status, first) = release_with(&n1, &id, Some("k1")).await;
    assert_eq!(status, StatusCode::CREATED, "{first}");
    let graphs = directories(&n1);
    let (status, again) = release_with(&n1, &id, Some("k1")).await;
    assert_eq!((status, &again["id"]), (StatusCode::CREATED, &first["id"]));
    assert_eq!(directories(&n1), graphs);
    let (status, body) = release_with(&n1, &other, Some("k1")).await;
    assert_eq!(
        (status, &body["code"]),
        (
            StatusCode::UNPROCESSABLE_ENTITY,
            &json!("idempotency_key_reused")
        )
    );
    assert_eq!(directories(&n1), graphs);
}

#[tokio::test]
async fn a_release_over_a_quota_creates_nothing() {
    let plane = MemoryControlPlane::new();
    let script = Arc::new(ScriptedPlane::new(plane.connect()));
    let build = Build {
        plane: Some(Arc::clone(&script) as Arc<dyn ControlPlane>),
        ..Build::default()
    };
    let n1 = node_built(&plane, "n1", build).await;
    let id = ledger(&n1).await;
    quarantine(&n1, &id).await;
    let before = directories(&n1);
    let quota = ControlPlaneError::Conflict(Conflict::TenantQuotaExceeded { limit: 1 });
    script.fail("create_graph", quota, 1);
    let (status, body) = release_with(&n1, &id, None).await;
    assert_eq!(
        (status, &body["code"]),
        (StatusCode::CONFLICT, &json!("graph_quota_exceeded"))
    );
    assert_eq!(directories(&n1), before);
    let (status, body) = release_with(&n1, &id, None).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}

#[cfg(unix)]
#[tokio::test]
async fn a_release_that_cannot_write_creates_nothing() {
    use std::os::unix::fs::PermissionsExt;
    let plane = MemoryControlPlane::new();
    let n1 = node(&plane, "n1").await;
    let id = ledger(&n1).await;
    quarantine(&n1, &id).await;
    let graphs = dir(&n1, &id).parent().unwrap().to_owned();
    let before = directories(&n1);
    let mode = |mode| std::fs::set_permissions(&graphs, PermissionsExt::from_mode(mode)).unwrap();
    mode(0o500);
    let (status, body) = release_with(&n1, &id, None).await;
    mode(0o700);
    assert_eq!(
        (status, &body["code"]),
        (StatusCode::SERVICE_UNAVAILABLE, &json!("unavailable")),
        "{body}"
    );
    assert_eq!(directories(&n1), before);
    let (status, body) = release_with(&n1, &id, None).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}

#[tokio::test]
async fn a_full_disk_is_named_in_the_answer() {
    for error in [
        BackupError::Log(WalError::Io {
            op: knotrel_storage::IoOp::Write,
            kind: ErrorKind::StorageFull,
        }),
        BackupError::Store(StoreError::Io {
            op: knotrel_storage::IoOp::Write,
            kind: ErrorKind::StorageFull,
        }),
    ] {
        let response = copy_error("g", &error);
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        assert!(String::from_utf8_lossy(&bytes).contains("no room for a second copy"));
    }
}
