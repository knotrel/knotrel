//! What an operator can do about a lost leader besides a promotion (ADR 0042
//! decision 9): delete its graph, or adopt its disk.

use axum::http::StatusCode;
use knotrel_cluster::ControlPlane as _;
use serde_json::json;

use super::members_tests::Nodes;
use super::network_tests::{IN_SYNC, names};
use super::promote_tests::{ask, copy_of, promote, read, replicated, set_and_epoch, set_aside};
use crate::migration::test_support::*;

const OK: StatusCode = StatusCode::OK;

async fn adopt(node: &Node, nodes: &Nodes) -> (StatusCode, serde_json::Value) {
    let path = format!("/v1/cluster/graphs/{}/adopt", nodes.id);
    let reply = send(node, "POST", &path, None, None).await;
    (reply.status, reply.body)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_graph_of_a_lost_leader_is_deleted_on_its_replicas() {
    let mut nodes = replicated(IN_SYNC).await;
    let copy = copy_of(&nodes);
    nodes.n1.crash().await;
    assert!(copy.exists());
    let path = format!("/v1/graphs/{}", nodes.id);
    let reply = send(nodes.n2.node(), "DELETE", &path, None, None).await;
    assert_eq!(reply.status, StatusCode::NO_CONTENT, "{:?}", reply.body);
    eventually(async || !copy.exists()).await;

    // The old leader keeps its files, and does not bring the graph back.
    nodes.n1.restart().await;
    eventually(async || nodes.n1.node().cluster().copies().len() == 1).await;
    let entry = nodes.plane.connect().graph(nodes.graph()).await;
    assert!(entry.unwrap().is_none());
}

/// A replica that did not see the deletion keeps its copy for the operator.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_missed_the_deletion_lists_its_copy() {
    let mut nodes = replicated(IN_SYNC).await;
    let copy = copy_of(&nodes);
    nodes.n2.crash().await;
    let path = format!("/v1/graphs/{}", nodes.id);
    let reply = send(nodes.n1.node(), "DELETE", &path, None, None).await;
    assert!(reply.status.is_success(), "{:?}", reply.body);
    nodes.n2.restart().await;
    eventually(async || !set_aside(nodes.n2.node()).await.is_empty()).await;
    let aside = set_aside(nodes.n2.node()).await;
    assert_eq!(aside[0]["kind"], "orphan");
    assert!(copy.ends_with(aside[0]["path"].as_str().unwrap()));
}

/// The adopter has every write of the lost leader, and the replica follows it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_disk_of_a_lost_leader_is_adopted() {
    let mut nodes = replicated(IN_SYNC).await;
    link(nodes.n1.node(), &nodes.id, 20).await;
    nodes.n1.crash().await;
    nodes.n1.restart_as("n3").await;
    let (status, body) = adopt(nodes.n1.node(), &nodes).await;
    assert_eq!(status, OK, "{body}");
    eventually(async || set_and_epoch(&nodes).await.0.in_sync == names(&["n2", "n3"])).await;
    link(nodes.n1.node(), &nodes.id, 30).await;
    for source in [20, 30] {
        assert_eq!(
            read(&nodes, nodes.n1.node(), source).await,
            (OK, json!(true))
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_disk_older_than_a_promotion_is_not_adopted() {
    let mut nodes = replicated(IN_SYNC).await;
    let (_, epoch) = set_and_epoch(&nodes).await;
    nodes.n1.crash().await;
    let (status, body) = promote(&nodes, nodes.n2.node(), ask("n2", epoch)).await;
    assert_eq!(status, OK, "{body}");
    nodes.n1.restart_as("n3").await;
    let (status, body) = adopt(nodes.n1.node(), &nodes).await;
    assert_eq!(
        (status, &body["code"]),
        (StatusCode::CONFLICT, &json!("adoption_refused"))
    );
}
