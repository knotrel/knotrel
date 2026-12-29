//! The lifetime of graphs whose content does not survive a restart
//! ([ADR 0031] decision 5), on nodes with their background tasks: a
//! `standalone` graph goes, with its catalog entry, when its owner
//! restarts, but outlives a lease lost and claimed again by the same
//! process; a `source_managed` graph without persistence keeps its entry
//! and comes back uninitialized.
//!
//! [ADR 0031]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0031-owner-loss-and-catalog-cleanup.md

use axum::http::StatusCode;
use knotrel_cluster::{CatalogEntry, ControlPlane, Epoch, GraphId, GraphState, MemoryControlPlane};
use serde_json::json;

use super::lost_lease_tests::expire;
use crate::migration::test_support::*;

/// A node that runs its background tasks, as in production.
fn background() -> Build {
    Build {
        background: true,
        ..Build::default()
    }
}

/// The cluster catalog's entry of `id`.
async fn entry(plane: &MemoryControlPlane, id: &str) -> Option<CatalogEntry> {
    let entry = plane.connect().graph(GraphId::new(id).unwrap()).await;
    entry.unwrap().map(|entry| entry.value)
}

/// Whether `node` lists `id` in `GET /v1/graphs`.
async fn lists(node: &Node, id: &str) -> bool {
    let (status, body) = get_json(&node.app, "/v1/graphs").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let graphs = body["graphs"].as_array().unwrap();
    graphs.iter().any(|graph| graph["id"] == id)
}

/// Whether `source` and `target` are connected in `id`, asked on `node`.
async fn connected(node: &Node, id: &str, source: &str, target: &str) -> bool {
    let query = json!({"op": "connected", "source": source, "target": target});
    let (status, body) = post_json(&node.app, &format!("/v1/graphs/{id}/operations"), query).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body["connected"].as_bool().unwrap()
}

/// Waits until `node` completed its recovery and claimed what it owns.
async fn recovered(node: &Node) {
    eventually(async || {
        let (status, _) = get_json(&node.app, "/ready/cluster").await;
        status == StatusCode::OK
    })
    .await;
}

#[tokio::test]
async fn a_standalone_graph_leaves_the_catalog_when_its_owner_restarts() {
    let plane = MemoryControlPlane::new();
    let mut n1 = Process::start(&plane, "n1", background).await;
    let n2 = node_built(&plane, "n2", background()).await;
    let n3 = node_built(&plane, "n3", background()).await;
    let id = create(n1.node(), json!({"mode": "standalone"})).await;
    link(n1.node(), &id, 0).await;
    // A graph of n2, whose owner does not restart, is left alone.
    let other = create(&n2, json!({"mode": "standalone"})).await;
    let path = format!("/v1/graphs/{id}");
    for node in [n1.node(), &n2, &n3] {
        assert_eq!(get_json(&node.app, &path).await.0, StatusCode::OK);
        assert!(lists(node, &id).await);
    }

    n1.crash().await;
    n1.restart().await;
    recovered(n1.node()).await;
    eventually(async || entry(&plane, &id).await.is_none()).await;
    for node in [n1.node(), &n2, &n3] {
        let (status, body) = get_json(&node.app, &path).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert!(!lists(node, &id).await);
        let (status, _, body) = try_link(node, &id, 5).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
        assert!(lists(node, &other).await);
    }
    link(&n2, &other, 0).await;
}

#[tokio::test]
async fn a_standalone_graph_keeps_its_content_when_its_owner_claims_it_again() {
    // No background tasks: the test chooses when n0 loses its lease and
    // when it joins again.
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let id = create(&n0, json!({"mode": "standalone"})).await;
    link(&n0, &id, 0).await;
    assert_eq!(entry(&plane, &id).await.unwrap().epoch, Epoch::new(1));

    // Without a lease nobody serves the graph, but its entry stays.
    expire(&plane, &n0, &n1).await;
    for node in [&n0, &n1] {
        let (status, _, body) = try_link(node, &id, 5).await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    }
    assert!(entry(&plane, &id).await.is_some());

    n0.cluster().join().await.unwrap();
    let kept = entry(&plane, &id).await.unwrap();
    assert_eq!(kept.owner, *n0.cluster().node_id());
    assert_eq!(kept.epoch, Epoch::new(2));
    assert_eq!(kept.state, GraphState::Active);
    // The confirmed link is there, the refused one is not, and new links
    // are accepted.
    assert!(connected(&n0, &id, "0", "1").await);
    let refused = json!({"op": "connected", "source": "5", "target": "6"});
    let path = format!("/v1/graphs/{id}/operations");
    let (status, body) = post_json(&n0.app, &path, refused).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["code"], "unknown_node", "{body}");
    link(&n0, &id, 1).await;
    assert!(connected(&n0, &id, "0", "2").await);
    assert!(lists(&n1, &id).await);
}

#[tokio::test]
async fn a_source_managed_graph_without_persistence_comes_back_uninitialized() {
    let plane = MemoryControlPlane::new();
    let mut n1 = Process::start(&plane, "n1", background).await;
    let n2 = node_built(&plane, "n2", background()).await;
    let body = json!({"mode": "source_managed", "persistence": "none"});
    let id = create(n1.node(), body).await;
    {
        let feeder = Feeder::on(n1.node(), &id).await;
        assert_eq!(feeder.session().await.status, StatusCode::OK);
        assert_eq!(feeder.import().await.status, StatusCode::CREATED);
        assert_eq!(feeder.barrier(0).await.body["result"], "synchronized");
    }
    assert!(connected(n1.node(), &id, "1", "2").await);

    n1.crash().await;
    n1.restart().await;
    let node = n1.node();
    recovered(node).await;
    let kept = entry(&plane, &id).await.expect("the entry is kept");
    assert_eq!(kept.owner, *node.cluster().node_id());
    assert_eq!(kept.epoch, Epoch::new(2));
    assert_eq!(kept.state, GraphState::Active);
    for node in [node, &n2] {
        assert!(lists(node, &id).await);
    }
    // Served by its owner, without its content.
    let query = json!({"op": "connected", "source": "1", "target": "2"});
    let path = format!("/v1/graphs/{id}/operations");
    let reply = send(node, "POST", &path, None, Some(query)).await;
    assert_eq!(reply.status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(reply.code(), "uninitialized", "{}", reply.body);
    // Its feeder rebuilds it.
    let feeder = Feeder::on(node, &id).await;
    assert_eq!(feeder.session().await.status, StatusCode::OK);
    assert_eq!(feeder.import().await.status, StatusCode::CREATED);
    assert_eq!(feeder.barrier(0).await.body["result"], "synchronized");
    assert!(connected(node, &id, "1", "2").await);
}
