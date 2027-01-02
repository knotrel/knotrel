//! Restores on nodes of one process sharing an in-memory control plane: the
//! restored graph is the restoring node's in the cluster catalog, a retry
//! finds it, a refused one leaves nothing, and a crash at any step loses
//! neither the content nor the catalog's agreement with it.

use std::sync::Arc;

use knotrel_cluster::{
    Conflict, ControlPlane, ControlPlaneError, Epoch, GraphState as CatalogState,
    MemoryControlPlane,
};
use serde_json::{Value, json};

use super::*;
use crate::cluster::placement::Site;
use crate::migration::recovery::Recovery;
use crate::migration::requests::round;
use crate::migration::test_support::{
    Build, Node, Process, TempDir, create, get_json, link, node_built, post_json,
};
use crate::scripted_plane::ScriptedPlane;

fn graph(id: &str) -> knotrel_cluster::GraphId {
    knotrel_cluster::GraphId::new(id).unwrap()
}

/// The nodes of the graph every test backs up: a path of four.
pub(super) const LINKS: u64 = 3;

fn with_backups(dir: &TempDir) -> Build {
    let dir = dir.0.clone();
    Build {
        listening: true,
        // A slow disk must not outlast the lease.
        keep_lease: true,
        server: Some(Box::new(move |config: crate::ServerConfig| {
            config.with_backup_dir(dir).unwrap()
        })),
        ..Build::default()
    }
}

/// A durable graph of `node` with [`LINKS`] links, and a backup of it.
pub(super) async fn backed_up(node: &Node) -> (String, String) {
    let id = create(node, json!({"mode": "durable", "name": "ledger"})).await;
    for source in 0..LINKS {
        link(node, &id, source).await;
    }
    let (status, body) = post_json(&node.app, &format!("/v1/graphs/{id}/backups"), json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    (id, body["backup_id"].as_str().unwrap().to_owned())
}

/// `POST /v1/backups/{backup}/restore` on `node` with an `Idempotency-Key`.
async fn restore_with(
    node: &Node,
    backup: &str,
    key: Option<&str>,
    body: Value,
) -> (StatusCode, Value) {
    use tower::ServiceExt;
    let mut request = axum::http::Request::post(format!("/v1/backups/{backup}/restore"))
        .header("content-type", "application/json");
    if let Some(key) = key {
        request = request.header("idempotency-key", key);
    }
    let request = request
        .body(axum::body::Body::from(body.to_string()))
        .unwrap();
    let response = node.app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

/// Asserts that `node` serves `id` with the backup's content.
pub(super) async fn serves(node: &Node, id: &str) {
    let query = json!({"op": "connected", "source": "0", "target": LINKS.to_string()});
    let path = format!("/v1/graphs/{id}/operations");
    let (status, body) = post_json(&node.app, &path, query).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["connected"], true, "{body}");
}

/// The local catalog's graphs of `node`.
fn local(node: &Node) -> usize {
    let data_dir = node.config.persistence().unwrap();
    data_dir.catalog().snapshot().graphs().count()
}

#[tokio::test]
async fn a_restored_graph_is_served_known_to_every_node_and_can_move() {
    let plane = MemoryControlPlane::new();
    let backups = TempDir::new("restore-cluster");
    let n0 = node_built(&plane, "n0", with_backups(&backups)).await;
    let n1 = node_built(&plane, "n1", Build::default()).await;
    let (source, backup) = backed_up(&n0).await;

    let (status, body) = restore_with(&n0, &backup, None, json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let id = body["id"].as_str().unwrap().to_owned();
    assert_ne!(id, source);
    serves(&n0, &id).await;
    let entry = n0.client.graph(graph(&id)).await.unwrap().unwrap().value;
    assert_eq!(entry.state, CatalogState::Active);
    assert_eq!(entry.epoch, Epoch::new(1));
    // Another node knows the graph and its owner.
    let (status, body) = get_json(&n1.app, &format!("/v1/graphs/{id}")).await;
    assert_eq!((status, &body["name"]), (StatusCode::OK, &json!("ledger")));
    let (status, body) = get_json(&n1.app, &format!("/v1/graphs/{id}/stats")).await;
    assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{body}");
    // It is written and moved like any other graph.
    link(&n0, &id, LINKS).await;
    let path = format!("/v1/cluster/graphs/{id}/move");
    let (status, body) = post_json(&n0.app, &path, json!({"destination": "n1"})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    round(&n1.service, &Graphs::new(&n1.config)).await;
    serves(&n1, &id).await;
}

#[tokio::test]
async fn a_retried_restore_answers_the_same_graph_and_leaves_no_copy() {
    let plane = MemoryControlPlane::new();
    let backups = TempDir::new("restore-retry");
    let n0 = node_built(&plane, "n0", with_backups(&backups)).await;
    let (source, backup) = backed_up(&n0).await;
    let (status, first) = restore_with(&n0, &backup, Some("k1"), json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{first}");
    let (status, again) = restore_with(&n0, &backup, Some("k1"), json!({})).await;
    assert_eq!((status, &again["id"]), (StatusCode::CREATED, &first["id"]));
    assert_eq!(local(&n0), 2);
    // The key with another request.
    let keep = json!({"keep_graph_id": true});
    let (status, body) = restore_with(&n0, &backup, Some("k1"), keep.clone()).await;
    assert_ne!(status, StatusCode::CREATED, "{body}");
    // The identity of a graph the cluster still has.
    let (status, body) = restore_with(&n0, &backup, None, keep).await;
    assert_eq!(
        (status, &body["code"]),
        (StatusCode::CONFLICT, &json!("graph_id_taken"))
    );
    assert_eq!(local(&n0), 2);
    serves(&n0, &source).await;
}

#[tokio::test]
async fn the_identity_of_a_graph_owned_elsewhere_is_taken() {
    let plane = MemoryControlPlane::new();
    let backups = TempDir::new("restore-taken");
    let n0 = node_built(&plane, "n0", with_backups(&backups)).await;
    let n1 = node_built(&plane, "n1", with_backups(&backups)).await;
    let (source, backup) = backed_up(&n0).await;
    let keep = json!({"keep_graph_id": true});
    let (status, body) = restore_with(&n1, &backup, None, keep).await;
    assert_eq!(
        (status, &body["code"]),
        (StatusCode::CONFLICT, &json!("graph_id_taken"))
    );
    assert_eq!(local(&n1), 0);
    serves(&n0, &source).await;
}

#[tokio::test]
async fn a_restore_the_catalog_refuses_leaves_nothing_and_an_unknown_one_keeps_its_copy() {
    let plane = MemoryControlPlane::new();
    let backups = TempDir::new("restore-refused");
    let script = Arc::new(ScriptedPlane::new(plane.connect()));
    let build = Build {
        plane: Some(Arc::clone(&script) as Arc<dyn ControlPlane>),
        ..with_backups(&backups)
    };
    let n0 = node_built(&plane, "n0", build).await;
    let (_, backup) = backed_up(&n0).await;

    let quota = ControlPlaneError::Conflict(Conflict::TenantQuotaExceeded { limit: 1 });
    script.fail("create_graph", quota, 1);
    let (status, body) = restore_with(&n0, &backup, None, json!({})).await;
    assert_eq!(
        (status, &body["code"]),
        (StatusCode::CONFLICT, &json!("graph_quota_exceeded"))
    );
    assert_eq!(local(&n0), 1);

    // The answer was lost: the entry may exist, so the copy stays.
    let lost = ControlPlaneError::OutcomeUnknown("scripted".into());
    script.fail("create_graph", lost, 1);
    let (status, body) = restore_with(&n0, &backup, None, json!({})).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(local(&n0), 2);
}

/// How far a restore got before the crash.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Step {
    /// The graph is in the node's own catalog only.
    Restored,
    /// Its entry is in the cluster catalog.
    Placed,
    /// The node claimed it.
    Claimed,
}

#[tokio::test]
async fn a_crash_during_a_restore_never_leaves_an_empty_graph() {
    let plane = MemoryControlPlane::new();
    let backups = TempDir::new("restore-crash");
    let n0 = node_built(&plane, "n0", with_backups(&backups)).await;
    let (_, backup) = backed_up(&n0).await;
    let tenant = TenantId::local_default();
    let mut n1 = Process::start(&plane, "n1", Build::default).await;
    for step in [Step::Restored, Step::Placed, Step::Claimed] {
        let node = n1.node();
        let graphs = Graphs::new(&node.config);
        let request = RestoreRequest {
            tenant: tenant.clone(),
            key: None,
            digest: [0; 32],
            keep_graph_id: false,
            backup_id: backup.clone(),
            share: Share::new(backups.0.clone(), std::time::Duration::from_secs(30)),
        };
        let restored = restore_blocking(&node.service, &graphs, &request)
            .map_err(|(response, _)| response.status())
            .unwrap();
        let id = restored.id.as_str().to_owned();
        let cluster = node.cluster();
        if step != Step::Restored {
            let handle = node.service.runtime().get(&tenant, &restored.id).unwrap();
            let record = crate::cluster::encode_record(&handle.record(), restored.residency);
            let scope = crate::cluster::cluster_tenant(&tenant);
            cluster
                .place(scope, graph(&id), record, None, 0, Site::Here(None))
                .await
                .unwrap();
        }
        if step == Step::Claimed {
            cluster
                .claim(&tenant, &graph(&id), Epoch::ZERO)
                .await
                .unwrap();
        }
        // The crashed process holds the data directory no longer.
        drop(graphs);
        n1.crash().await;
        n1.restart().await;

        let node = n1.node();
        let graphs = Arc::new(Graphs::new(&node.config));
        // The task that finishes creations placed on this node leaves the
        // graph to the recovery, whichever comes first.
        crate::graphs::finish_cluster_creation(&node.service, &graphs, graph(&id)).await;
        let mut recovery = Recovery::scan(&graphs);
        let mut settled = false;
        for _ in 0..50 {
            settled = recovery.round(&node.service, &graphs).await;
            if settled {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        }
        assert!(settled, "{step:?}");
        let entry = node.client.graph(graph(&id)).await.unwrap();
        if step == Step::Restored {
            // Never announced: kept, and not served.
            assert!(entry.is_none());
            let kept = node.config.persistence().unwrap().catalog().snapshot();
            let lifecycle = kept.graph(&id).map(|graph| graph.lifecycle);
            assert_eq!(
                lifecycle,
                Some(knotrel_storage::catalog::GraphLifecycle::Quarantined)
            );
            continue;
        }
        assert_eq!(entry.unwrap().value.state, CatalogState::Active, "{step:?}");
        serves(node, &id).await;
    }
}

/// Nodes may share one backup directory (ADR 0054): a graph's backups follow
/// it when it moves, for a restore and for a replace.
#[tokio::test]
async fn a_shared_backup_directory_follows_a_moved_graph() {
    let plane = MemoryControlPlane::new();
    let shared = TempDir::new("shared-backups");
    let n0 = node_built(&plane, "n0", with_backups(&shared)).await;
    let n1 = node_built(&plane, "n1", with_backups(&shared)).await;
    let (id, backup) = backed_up(&n0).await;
    link(&n0, &id, LINKS).await;
    let path = format!("/v1/cluster/graphs/{id}/move");
    let (status, body) = post_json(&n0.app, &path, json!({"destination": "n1"})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    round(&n1.service, &Graphs::new(&n1.config)).await;
    serves(&n1, &id).await;

    // The new owner lists it, restores it as a new graph and goes back to it.
    let list = format!("/v1/backups?graph_id={id}");
    let (_, body) = get_json(&n1.app, &list).await;
    assert_eq!(body["backups"][0]["backup_id"], json!(backup), "{body}");
    let (status, body) = restore_with(&n1, &backup, None, json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    serves(&n1, body["id"].as_str().unwrap()).await;
    let connected = json!({"op": "connected", "source": "0", "target": (LINKS + 1).to_string()});
    let query = format!("/v1/graphs/{id}/operations");
    let (_, body) = post_json(&n1.app, &query, connected.clone()).await;
    assert_eq!(body["connected"], true, "{body}");
    let replace = format!("/v1/graphs/{id}/replace");
    let (status, body) = post_json(&n1.app, &replace, json!({"backup_id": backup})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    serves(&n1, &id).await;
    let (_, body) = post_json(&n1.app, &query, connected).await;
    assert_ne!(body["connected"], true, "{body}");

    // A name is used once, whichever node takes the backup, and the refusal
    // leaves the first one whole.
    let backups = format!("/v1/graphs/{id}/backups");
    let (status, body) = post_json(&n1.app, &backups, json!({"backup_id": backup})).await;
    assert_eq!(
        (status, &body["code"]),
        (StatusCode::CONFLICT, &json!("backup_exists"))
    );
    let (status, body) = post_json(&n1.app, &backups, json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let (_, body) = get_json(&n0.app, &list).await;
    assert_eq!(body["backups"].as_array().unwrap().len(), 2, "{body}");
    let (status, body) = restore_with(&n0, &backup, None, json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}
