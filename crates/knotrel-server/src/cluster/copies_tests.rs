//! Copies kept without serving them, and the operator's adoption of a lost
//! owner's graphs, on nodes of one process sharing an in-memory control
//! plane.

use std::sync::Arc;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use knotrel_cluster::{
    CatalogEntry, ClusterNodeId, Conflict, ControlPlane, ControlPlaneError, Epoch, GraphState,
    LeaseTtl, MemoryControlPlane, NodeRegistration,
};
use knotrel_storage::catalog::{GraphLifecycle, OwnershipStamp};
use serde_json::{Value, json};
use tower::ServiceExt;

use super::*;
use crate::cluster::Adoption;
use crate::migration::test_support::{
    Build, Node, Process, create, link, node_built, post_json, try_link,
};
use crate::scripted_plane::ScriptedPlane;

/// Logs every event to nowhere for the current thread, so the fields of
/// log statements are evaluated.
fn quiet_logs() -> tracing::subscriber::DefaultGuard {
    tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(std::io::sink)
            .with_max_level(tracing::Level::TRACE)
            .finish(),
    )
}

const UNKNOWN: &str = "g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90";

fn graph(id: &str) -> knotrel_cluster::GraphId {
    knotrel_cluster::GraphId::new(id).unwrap()
}

fn stamp(node: &str, epoch: u64) -> OwnershipStamp {
    OwnershipStamp {
        node: node.into(),
        epoch,
    }
}

fn local(id: &str) -> knotrel_runtime::GraphId {
    knotrel_runtime::GraphId::parse(id).unwrap()
}

async fn send(app: &Router, method: &str, path: &str) -> (StatusCode, Value) {
    let request = Request::builder()
        .method(method)
        .uri(path)
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn copies(node: &Node) -> Value {
    let (status, body) = send(&node.app, "GET", "/v1/cluster/copies").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body
}

async fn adopt(node: &Node, id: &str) -> (StatusCode, Value) {
    send(&node.app, "POST", &format!("/v1/cluster/graphs/{id}/adopt")).await
}

async fn purge(node: &Node, id: &str) -> (StatusCode, Value) {
    send(&node.app, "DELETE", &format!("/v1/cluster/copies/{id}")).await
}

async fn entry(node: &Node, id: &str) -> CatalogEntry {
    node.client.graph(graph(id)).await.unwrap().unwrap().value
}

fn lifecycle(node: &Node, id: &str) -> Option<GraphLifecycle> {
    let catalog = node.config.persistence().unwrap().catalog().snapshot();
    catalog.graph(id).map(|graph| graph.lifecycle)
}

/// A node `n1` with a durable graph, crashed (its lease gone), and a node
/// `n3` started on its data directory.
async fn lost_owner(plane: &MemoryControlPlane) -> (Process, String) {
    let mut process = Process::start(plane, "n1", Build::default).await;
    let id = create(process.node(), json!({"mode": "durable"})).await;
    link(process.node(), &id, 0).await;
    process.crash().await;
    process.restart_as("n3").await;
    (process, id)
}

#[tokio::test]
async fn a_lost_owners_graph_is_adopted_from_its_data() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let (process, id) = lost_owner(&plane).await;
    let n3 = process.node();
    // n1's copy: listed, not served, and left alone by the automatic
    // adoption.
    let body = copies(n3).await;
    assert_eq!(body["node"], "n3");
    assert_eq!(
        body["copies"],
        json!([{"id": id, "tenant": null, "state": "foreign", "recorded_by": "n1", "epoch": "1"}])
    );
    assert_eq!(
        try_link(n3, &id, 5).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    let tenant = knotrel_runtime::TenantId::local_default();
    assert_eq!(
        n3.cluster()
            .adopt(&tenant, &graph(&id), &stamp("n1", 1))
            .await,
        Adoption::Foreign
    );
    // As after an adoption whose answer was lost, then a restart: left to
    // the operator, who sends it again.
    assert_eq!(
        n3.cluster()
            .adopt(&tenant, &graph(&id), &stamp("n3", 2))
            .await,
        Adoption::Foreign
    );

    let (status, body) = adopt(n3, &id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, json!({"id": id, "owner": "n3", "epoch": "2"}));
    let adopted = entry(n3, &id).await;
    assert_eq!(adopted.owner.as_str(), "n3");
    assert_eq!(adopted.epoch, Epoch::new(2));
    // n3 serves it, with n1's data, and no longer lists it.
    assert_eq!(try_link(n3, &id, 5).await.0, StatusCode::OK);
    assert_eq!(copies(n3).await["copies"], json!([]));
    let (status, body) = adopt(n3, &id).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "adoption_refused");
    assert!(
        body["message"]
            .as_str()
            .unwrap()
            .contains("owns the graph already")
    );
}

#[tokio::test]
async fn an_adoption_needs_a_lost_owner_and_a_live_entry() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let (process, id) = lost_owner(&plane).await;
    let n3 = process.node();
    // The owner is back (here, registered again by hand).
    let client = plane.connect();
    let lease = client
        .grant_lease(LeaseTtl::from_secs(60).unwrap())
        .await
        .unwrap()
        .lease;
    client
        .register_node(NodeRegistration {
            node: ClusterNodeId::new("n1").unwrap(),
            lease,
            client_url: "https://n1.example:8080".into(),
            internal_url: "http://n1.internal:9090".into(),
            advertised: String::new(),
        })
        .await
        .unwrap();
    let (status, body) = adopt(n3, &id).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["message"].as_str().unwrap().contains("registered"),
        "{body}"
    );
    client.revoke_lease(lease).await.unwrap();
    // A graph being deleted is not adopted.
    let current = client.graph(graph(&id)).await.unwrap().unwrap();
    client
        .mark_deleting(graph(&id), current.revision)
        .await
        .unwrap();
    let (status, body) = adopt(n3, &id).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["message"].as_str().unwrap().contains("deleted"),
        "{body}"
    );
    // Its copy can be removed instead; it is loaded, so the runtime
    // deletes it.
    let (status, body) = purge(n3, &id).await;
    assert!(status.is_success(), "{status} {body}");
    assert_eq!(lifecycle(n3, &id), None);
    assert_eq!(copies(n3).await["copies"], json!([]));
    let (status, body) = purge(n3, &id).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    // Its entry is gone.
    let current = client.graph(graph(&id)).await.unwrap().unwrap();
    let n3_id = ClusterNodeId::new("n3").unwrap();
    client
        .remove_graph(graph(&id), current.revision, n3_id)
        .await
        .unwrap();
    let (status, body) = adopt(n3, &id).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
}

#[tokio::test]
async fn a_quarantined_copy_is_listed_and_removed_never_adopted() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let mut process = Process::start(&plane, "n1", Build::default).await;
    let id = create(process.node(), json!({"mode": "durable"})).await;
    let tenant = knotrel_runtime::TenantId::local_default();
    process
        .node()
        .cluster()
        .quarantine_durably(&tenant, &id)
        .await;
    // After a restart the quarantined copy is not loaded.
    process.crash().await;
    process.restart().await;
    let n1 = process.node();
    let body = copies(n1).await;
    assert_eq!(body["copies"][0]["state"], "quarantined");
    assert_eq!(body["copies"][0]["recorded_by"], "n1");
    let (status, body) = adopt(n1, &id).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let dir = n1
        .config
        .persistence()
        .unwrap()
        .catalog()
        .layout()
        .graph(&local(&id))
        .dir;
    assert!(dir.exists());
    let (status, body) = purge(n1, &id).await;
    assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
    assert!(!dir.exists());
    assert_eq!(lifecycle(n1, &id), None);
    assert_eq!(copies(n1).await["copies"], json!([]));
}

#[cfg(unix)]
#[tokio::test]
async fn a_copy_whose_files_cannot_be_removed_is_removed_at_the_next_start() {
    use std::os::unix::fs::PermissionsExt;
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let mut process = Process::start(&plane, "n1", Build::default).await;
    let id = create(process.node(), json!({"mode": "durable"})).await;
    let tenant = knotrel_runtime::TenantId::local_default();
    process
        .node()
        .cluster()
        .quarantine_durably(&tenant, &id)
        .await;
    process.crash().await;
    process.restart().await;
    let persistence = process.node().config.persistence().unwrap();
    let dir = persistence.catalog().layout().graph(&local(&id)).dir;
    let parent = dir.parent().unwrap().to_owned();
    let mode = |mode| std::fs::set_permissions(&parent, std::fs::Permissions::from_mode(mode));
    mode(0o555).unwrap();
    let (status, body) = purge(process.node(), &id).await;
    mode(0o755).unwrap();
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(
        lifecycle(process.node(), &id),
        Some(GraphLifecycle::Deleting)
    );
    process.crash().await;
    process.restart().await;
    assert!(!dir.exists());
    assert_eq!(lifecycle(process.node(), &id), None);
}

#[tokio::test]
async fn a_creation_its_lost_owner_never_confirmed_is_adopted_and_activated() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let script = Arc::new(ScriptedPlane::new(plane.connect()));
    let build = Build {
        plane: Some(Arc::clone(&script) as Arc<dyn ControlPlane>),
        // No step waits for the lease to run out: keep it, for loaded runners.
        keep_lease: true,
        ..Build::default()
    };
    let n1 = node_built(&plane, "n1", build).await;
    let unavailable = || ControlPlaneError::Unavailable("scripted".into());
    // A creation whose activation failed: the entry stays `loading`.
    script.fail("activate_graph", unavailable(), 1);
    let (status, _) = post_json(&n1.app, "/v1/graphs", json!({"mode": "durable"})).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let catalog = n1.config.persistence().unwrap().catalog().snapshot();
    let id = catalog.graphs().next().unwrap().graph_id.clone();
    // The catalog then names n9, which took the creation over and was lost
    // (as if n1 had been started on n9's data directory).
    let client = plane.connect();
    let n1_id = ClusterNodeId::new("n1").unwrap();
    let n9 = ClusterNodeId::new("n9").unwrap();
    n1.cluster().forget(&id);
    client
        .release(graph(&id), n1_id.clone(), Epoch::new(1))
        .await
        .unwrap();
    let lease = client
        .grant_lease(LeaseTtl::from_secs(60).unwrap())
        .await
        .unwrap()
        .lease;
    client
        .register_node(NodeRegistration {
            node: n9.clone(),
            lease,
            client_url: "https://n9.example:8080".into(),
            internal_url: "http://n9.internal:9090".into(),
            advertised: String::new(),
        })
        .await
        .unwrap();
    let request = knotrel_cluster::ClaimRequest {
        graph: graph(&id),
        node: n9.clone(),
        lease,
        expected_epoch: Epoch::new(1),
    };
    client.adopt(request, n1_id.clone()).await.unwrap();
    client
        .release(graph(&id), n9.clone(), Epoch::new(2))
        .await
        .unwrap();
    client.revoke_lease(lease).await.unwrap();
    n1.config
        .persistence()
        .unwrap()
        .catalog()
        .transaction()
        .publish_ownership(&local(&id), stamp("n9", 2))
        .unwrap();

    script.fail("adopt", unavailable(), 1);
    let (status, body) = adopt(&n1, &id).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "cluster_unavailable");
    // The activation may fail: the adoption stands, and the entry stays
    // `loading`.
    script.fail("activate_graph", unavailable(), 1);
    let (status, body) = adopt(&n1, &id).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["epoch"], "3");
    let adopted = entry(&n1, &id).await;
    assert_eq!(adopted.owner, n1_id);
    assert_eq!(adopted.state, GraphState::Loading);
}

#[tokio::test]
async fn copies_this_node_serves_or_does_not_keep_are_refused() {
    let _debug = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_test_writer()
            .with_max_level(tracing::Level::WARN)
            .finish(),
    );
    let plane = MemoryControlPlane::new();
    // Its lease is kept: on a loaded runner the create could otherwise
    // come after the unrenewed lease ran out, and be refused.
    let n1 = node_built(
        &plane,
        "n1",
        Build {
            keep_lease: true,
            ..Build::default()
        },
    )
    .await;
    let id = create(&n1, json!({"mode": "durable"})).await;
    for target in ["not-a-graph", UNKNOWN, id.as_str()] {
        let (status, body) = purge(&n1, target).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{target}: {body}");
        assert_eq!(body["code"], "graph_not_found", "{target}");
    }
    let (status, _) = adopt(&n1, "not-a-graph").await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, body) = adopt(&n1, UNKNOWN).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "adoption_refused");
    // A foreign copy whose graph the catalog no longer has.
    n1.config
        .persistence()
        .unwrap()
        .catalog()
        .transaction()
        .publish_ownership(&local(&id), stamp("n9", 1))
        .unwrap();
    n1.cluster().forget(&id);
    let current = n1.client.graph(graph(&id)).await.unwrap().unwrap();
    n1.client
        .mark_deleting(graph(&id), current.revision)
        .await
        .unwrap();
    let current = n1.client.graph(graph(&id)).await.unwrap().unwrap();
    n1.client
        .remove_graph(
            graph(&id),
            current.revision,
            ClusterNodeId::new("n1").unwrap(),
        )
        .await
        .unwrap();
    let (status, body) = adopt(&n1, &id).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}

#[tokio::test]
async fn control_plane_failures_of_an_adoption_are_told_apart() {
    let plane = MemoryControlPlane::new();
    let script = Arc::new(ScriptedPlane::new(plane.connect()));
    let build = Build {
        plane: Some(Arc::clone(&script) as Arc<dyn ControlPlane>),
        // No step waits for the lease to run out: keep it, for loaded runners.
        keep_lease: true,
        ..Build::default()
    };
    let n1 = node_built(&plane, "n1", build).await;
    let id = create(&n1, json!({"mode": "durable"})).await;
    // A copy recorded by n9, which the catalog names as a lost owner.
    n1.config
        .persistence()
        .unwrap()
        .catalog()
        .transaction()
        .publish_ownership(&local(&id), stamp("n9", 1))
        .unwrap();
    n1.cluster().forget(&id);
    let n1_id = ClusterNodeId::new("n1").unwrap();
    n1.client
        .release(graph(&id), n1_id.clone(), Epoch::new(1))
        .await
        .unwrap();
    script.fail(
        "graph",
        ControlPlaneError::Unavailable("scripted".into()),
        1,
    );
    let (status, body) = adopt(&n1, &id).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "cluster_unavailable");
    // The catalog names n1, a registered node that is not the recorder.
    let (status, body) = adopt(&n1, &id).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert!(
        body["message"]
            .as_str()
            .unwrap()
            .contains("owns the graph already"),
        "{body}"
    );
}

#[test]
fn adopted_copies_are_checked_against_the_catalog() {
    let this = ClusterNodeId::new("n3").unwrap();
    let mut entry = CatalogEntry {
        graph: graph(UNKNOWN),
        tenant: knotrel_cluster::TenantId::local_default(),
        owner: ClusterNodeId::new("n1").unwrap(),
        epoch: Epoch::new(4),
        state: GraphState::Active,
        record: "{}".into(),
        created_at_ms: 0,
    };
    assert_eq!(check(&this, &stamp("n1", 4), &entry), Ok(()));
    // A claim the catalog never recorded.
    assert_eq!(check(&this, &stamp("n1", 5), &entry), Ok(()));
    // This node's own adoption, tried again.
    assert_eq!(check(&this, &stamp("n3", 5), &entry), Ok(()));
    assert!(check(&this, &stamp("n3", 4), &entry).is_err());
    assert!(check(&this, &stamp("n2", 4), &entry).is_err());
    assert!(check(&this, &stamp("n1", 3), &entry).is_err());
    assert!(check(&this, &stamp("n1", 6), &entry).is_err());
    entry.state = GraphState::Deleting;
    assert!(check(&this, &stamp("n1", 4), &entry).is_err());
}

#[test]
fn adoption_failures_are_told_apart() {
    let conflict = |conflict| ControlPlaneError::Conflict(conflict);
    let cases = [
        (conflict(Conflict::GraphNotFound), StatusCode::NOT_FOUND),
        (
            conflict(Conflict::ClaimHeld {
                owner: ClusterNodeId::new("n1").unwrap(),
                epoch: Epoch::new(1),
            }),
            StatusCode::CONFLICT,
        ),
        (conflict(Conflict::MigrationInCutover), StatusCode::CONFLICT),
        (
            conflict(Conflict::NotOwner {
                owner: ClusterNodeId::new("n1").unwrap(),
            }),
            StatusCode::CONFLICT,
        ),
        (
            ControlPlaneError::Unavailable("x".into()),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (
            ControlPlaneError::OutcomeUnknown("x".into()),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
    ];
    for (error, status) in cases {
        assert_eq!(adoption_failure(&error).status(), status, "{error}");
    }
}
