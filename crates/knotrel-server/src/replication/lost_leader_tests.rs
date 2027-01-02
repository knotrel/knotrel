//! What an operator can do about a lost leader besides a promotion (ADR 0042
//! decision 9): delete its graph, or adopt its disk.

use axum::http::StatusCode;
use knotrel_cluster::{ControlPlane as _, Epoch};
use knotrel_runtime::TenantId;
use serde_json::json;

use super::members_tests::Nodes;
use super::network_tests::IN_SYNC;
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
    nodes.members_are(&["n2", "n3"]).await;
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

/// Two requests read the entry of the lost leader: the claim of the one that
/// comes second is refused, and must not stop the graph that the first serves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_second_adoption_leaves_the_graph_served() {
    let mut nodes = replicated(IN_SYNC).await;
    nodes.n1.crash().await;
    nodes.n1.restart_as("n3").await;
    let entry = nodes.plane.connect().graph(nodes.graph()).await;
    let entry = entry.unwrap().unwrap();
    let (status, body) = adopt(nodes.n1.node(), &nodes).await;
    assert_eq!(status, OK, "{body}");
    nodes.members_are(&["n2", "n3"]).await;
    link(nodes.n1.node(), &nodes.id, 20).await;

    let cluster = nodes.n1.node().cluster();
    let tenant = crate::cluster::runtime_tenant(&entry.value.tenant);
    let second = cluster.adopt_lost(&tenant, entry.value.owner.clone(), &entry);
    assert!(second.await.is_err());
    eventually(async || read(&nodes, nodes.n1.node(), 20).await == (OK, json!(true))).await;
    link(nodes.n1.node(), &nodes.id, 30).await;
}

/// The same before this node leads the graph with the claim that it got.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_claim_on_its_way_does_not_forget_the_one_before_it() {
    let nodes = replicated(IN_SYNC).await;
    let (graph, node) = (nodes.graph(), nodes.n1.node());
    let id = crate::graphs::graph_id(&nodes.id).unwrap();
    let handle = node.service.runtime().get(&TenantId::local_default(), &id);
    let handle = handle.unwrap();
    let (leading, epoch) = (super::serve::Leading::default(), Epoch::new(7));
    leading.withhold(&graph, &handle);
    assert!(leading.to_lead().is_empty());
    leading.claimed_knowing(&graph, epoch, None);
    leading.withhold(&graph, &handle);
    assert_eq!(leading.to_lead(), [(graph.clone(), epoch, None)]);
    // Led now, with the other claim still on its way.
    leading.settled(&graph, epoch);
    assert!(leading.to_lead().is_empty() && leading.is_waiting(&graph));
    leading.claimed_knowing(&graph, Epoch::new(8), None);
    leading.settled(&graph, Epoch::new(8));
    assert!(!leading.is_waiting(&graph));
}
