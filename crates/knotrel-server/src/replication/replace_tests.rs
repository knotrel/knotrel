//! Replicas on drained nodes: nodes with their background tasks, over internal
//! mutual TLS, on the in-memory control plane.

use axum::http::StatusCode;
use knotrel_cluster::{ControlPlane as _, Drain};
use serde_json::json;

use super::members_tests::{Nodes, build};
use super::network_tests::{IN_SYNC, n, names};
use super::promote_tests::{copy_of, read, replicated, set_and_epoch};
use crate::migration::test_support::*;

async fn drain(nodes: &Nodes, node: &str) {
    let drain = Drain {
        node: n(node),
        force: false,
        requested_at_ms: 0,
    };
    nodes.plane.connect().mark_drain(drain).await.unwrap();
}

/// The replica stays while no other node can take its place, and then until
/// its replacement is in sync.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_leaves_a_drained_node_once_another_is_in_sync() {
    let nodes = replicated(IN_SYNC).await;
    drain(&nodes, "n2").await;
    let service = nodes.n1.node().service.clone();
    let mut stuck = std::collections::HashSet::new();
    super::replace::round(&service, &mut stuck).await;
    assert_eq!(stuck.len(), 1, "no other node");
    drop(service);
    let (set, _) = set_and_epoch(&nodes).await;
    assert_eq!((set.count(), &set.in_sync), (1, &names(&["n1", "n2"])));
    assert!(set.leaving.is_empty());

    let n3 = Process::start(&nodes.plane, "n3", || build("n3")).await;
    let mut seen = Vec::new();
    eventually(async || {
        let (set, _) = set_and_epoch(&nodes).await;
        // Never fewer copies in sync, nor another number of replicas.
        assert!(set.in_sync.len() >= 2 && set.count() == 1, "{set:?}");
        if !set.leaving.is_empty() {
            seen.push(set.leaving);
        }
        set.replicas == names(&["n3"])
    })
    .await;
    assert!(seen.iter().all(|leaving| *leaving == names(&["n2"])));
    link(nodes.n1.node(), &nodes.id, 20).await;
    let copy = copy_of(&nodes);
    eventually(async || !copy.exists()).await;
    // The operator sees that the node can stop.
    eventually(async || {
        let (_, body) = get_json(&nodes.n1.node().app, "/v1/cluster/nodes").await;
        let held = |i: usize| body["nodes"][i]["replicas"].as_u64();
        (held(1), held(2)) == (Some(0), Some(1))
    })
    .await;
    drop(n3);
}

/// A drained leader hands its graph to its replica, and then does not keep the
/// replica that it became.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_of_a_graph_stays_on_its_drained_leader() {
    let nodes = replicated(IN_SYNC).await;
    link(nodes.n1.node(), &nodes.id, 20).await;
    let n3 = Process::start(&nodes.plane, "n3", || build("n3")).await;
    drain(&nodes, "n1").await;
    eventually(async || {
        let entry = nodes.plane.connect().graph(nodes.graph()).await;
        let entry = entry.unwrap().unwrap().value;
        let set = entry.replica_set.unwrap();
        entry.owner == n("n2")
            && set.replicas == names(&["n3"])
            && set.in_sync == names(&["n2", "n3"])
    })
    .await;
    link(nodes.n2.node(), &nodes.id, 30).await;
    let answer = read(&nodes, nodes.n2.node(), 20).await;
    assert_eq!(answer, (StatusCode::OK, json!(true)));
    let persistence = nodes.n1.node().config.persistence().unwrap();
    let copy = persistence.catalog().layout().root().join("replicas");
    eventually(async || !copy.join(&nodes.id).exists()).await;
    assert!(nodes.n1.node().cluster().copies().is_empty());
    drop(n3);
}
