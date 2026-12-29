//! Drains carried out by the drained node, on nodes of one process sharing
//! an in-memory control plane.

use std::sync::Arc;
use std::time::Duration;

use knotrel_cluster::{
    ClusterNodeId, Conflict, ControlPlane, ControlPlaneError, Drain, GraphId, GraphState,
    MemoryControlPlane,
};
use serde_json::json;

use super::*;
use crate::graphs::Graphs;
use crate::migration::test_support::{
    Build, Node, create, eventually, keep_lease, link, listening, node, node_built,
};
use crate::scripted_plane::ScriptedPlane;

fn graph(id: &str) -> GraphId {
    GraphId::new(id).unwrap()
}

/// Marks `name` as being drained, with `force`.
async fn drain(node: &Node, name: &str, force: bool) {
    let drain = Drain {
        node: ClusterNodeId::new(name).unwrap(),
        force,
        requested_at_ms: 0,
    };
    node.client.mark_drain(drain).await.unwrap();
}

/// The destination of `id`'s move request, if any.
async fn destination(node: &Node, id: &str) -> Option<String> {
    let request = node.client.move_request(graph(id)).await.unwrap();
    request.map(|request| request.value.destination.as_str().to_owned())
}

async fn state(node: &Node, id: &str) -> GraphState {
    let entry = node.client.graph(graph(id)).await.unwrap().unwrap();
    entry.value.state
}

async fn owner(node: &Node, id: &str) -> String {
    let entry = node.client.graph(graph(id)).await.unwrap().unwrap();
    entry.value.owner.as_str().to_owned()
}

/// Carries out the move requests naming `node`.
async fn carry_out(node: &Node) {
    let graphs = Graphs::new(&node.config);
    super::super::requests::round(&node.service, &graphs).await;
}

#[tokio::test]
async fn a_drain_passes_over_a_node_at_its_tenant_quota() {
    let plane = MemoryControlPlane::new();
    let n0 = listening(&plane, "n0").await;
    // n1 holds at most one graph of each tenant.
    let quota = Build {
        server: Some(Box::new(|config: crate::ServerConfig| {
            config.with_tenant_quotas(1, 64, 4).unwrap()
        })),
        ..Build::default()
    };
    let n1 = node_built(&plane, "n1", quota).await;
    let n2 = node(&plane, "n2").await;
    for node in [&n0, &n1, &n2] {
        keep_lease(node);
    }
    let durable = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &durable, 0).await;
    // n1 has the most room, but already holds the tenant's one graph.
    let held = create(&n1, json!({"mode": "durable"})).await;
    assert_eq!(owner(&n0, &held).await, "n1");
    for _ in 0..2 {
        let more = create(&n2, json!({"mode": "durable"})).await;
        assert_eq!(owner(&n0, &more).await, "n2");
    }
    n1.cluster().advertise().await.unwrap();
    n2.cluster().advertise().await.unwrap();
    drain(&n0, "n0", false).await;
    round(n0.cluster()).await;
    assert_eq!(destination(&n0, &durable).await.as_deref(), Some("n2"));
    carry_out(&n2).await;
    assert_eq!(owner(&n0, &durable).await, "n2");
}

/// Nodes that each take at most `quota` graphs of a tenant.
fn tenant_quota(quota: usize, listening: bool) -> Build {
    Build {
        server: Some(Box::new(move |config: crate::ServerConfig| {
            config.with_tenant_quotas(quota, 64, 4).unwrap()
        })),
        listening,
        ..Build::default()
    }
}

#[tokio::test]
async fn a_drain_round_counts_each_requested_move_once_against_the_tenant_quota() {
    let plane = MemoryControlPlane::new();
    let n0 = node_built(&plane, "n0", tenant_quota(4, true)).await;
    let n1 = node_built(&plane, "n1", tenant_quota(4, false)).await;
    let n2 = node_built(&plane, "n2", tenant_quota(4, false)).await;
    for node in [&n0, &n1, &n2] {
        keep_lease(node);
    }
    let mut drained = Vec::new();
    for _ in 0..4 {
        let id = create(&n0, json!({"mode": "durable"})).await;
        assert_eq!(owner(&n0, &id).await, "n0");
        drained.push(id);
    }
    for node in [&n1, &n2] {
        for _ in 0..2 {
            let id = create(node, json!({"mode": "durable"})).await;
            assert_eq!(owner(&n0, &id).await, node.cluster().node_id().as_str());
        }
        node.cluster().advertise().await.unwrap();
    }
    // n1 and n2 each take two more of the tenant's graphs: one round
    // requests the move of all four, the moves it requests counted once.
    drain(&n0, "n0", false).await;
    round(n0.cluster()).await;
    let mut destinations = Vec::new();
    for id in &drained {
        destinations.push(destination(&n0, id).await.expect("a move is requested"));
    }
    destinations.sort();
    assert_eq!(destinations, ["n1", "n1", "n2", "n2"]);
}

#[tokio::test]
async fn a_drained_node_moves_its_graphs_away() {
    let plane = MemoryControlPlane::new();
    let n0 = listening(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let n2 = node(&plane, "n2").await;
    keep_lease(&n0);
    keep_lease(&n1);
    keep_lease(&n2);
    let durable = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &durable, 0).await;
    let memory = create(&n0, json!({})).await;
    // Without a drain, nothing happens.
    round(n0.cluster()).await;
    assert_eq!(destination(&n0, &durable).await, None);

    drain(&n0, "n0", false).await;
    round(n0.cluster()).await;
    // The node with the most room, then the smaller identifier.
    assert_eq!(destination(&n0, &durable).await.as_deref(), Some("n1"));
    // A graph that cannot move stays.
    assert_eq!(destination(&n0, &memory).await, None);
    assert_eq!(state(&n0, &memory).await, GraphState::Active);
    // A requested move is left to its destination.
    round(n0.cluster()).await;
    assert_eq!(destination(&n0, &durable).await.as_deref(), Some("n1"));
    carry_out(&n1).await;
    assert_eq!(owner(&n0, &durable).await, "n1");
    assert_eq!(destination(&n0, &durable).await, None);
    // The old owner deletes its copy: it keeps none, and its capacity
    // falls to 0, which the next round advertises to placement.
    eventually(async || {
        let capacity = n0.cluster().capacity();
        (capacity.graphs, capacity.kept_copies) == (0, 0)
    })
    .await;
    assert!(n0.cluster().copies().is_empty());
    round(n0.cluster()).await;
    assert_eq!(destination(&n0, &durable).await, None);
    let nodes = n0.client.nodes().await.unwrap();
    let n0_id = ClusterNodeId::new("n0").unwrap();
    let advertised = nodes.iter().find(|node| node.value.node == n0_id).unwrap();
    let capacity = Capacity::decode(&advertised.value.advertised).unwrap();
    assert_eq!((capacity.graphs, capacity.kept_copies), (0, 0));
    assert_eq!(capacity.room().graphs, Some(capacity.max_graphs));

    // A forced drain deletes what cannot move.
    drain(&n0, "n0", true).await;
    round(n0.cluster()).await;
    assert_eq!(state(&n0, &memory).await, GraphState::Deleting);
    round(n0.cluster()).await;
    drop(n2);
}

/// A drained source on a scripted control plane, and two other nodes.
async fn scripted() -> (MemoryControlPlane, Node, Arc<ScriptedPlane>, Node, Node) {
    let plane = MemoryControlPlane::new();
    let script = Arc::new(ScriptedPlane::new(plane.connect()));
    let build = Build {
        plane: Some(Arc::clone(&script) as Arc<dyn ControlPlane>),
        listening: true,
        ..Build::default()
    };
    let n0 = node_built(&plane, "n0", build).await;
    let n1 = node(&plane, "n1").await;
    let n2 = node(&plane, "n2").await;
    keep_lease(&n0);
    (plane, n0, script, n1, n2)
}

/// Withdraws `id`'s move request.
async fn withdraw(node: &Node, id: &str) {
    let request = node.client.move_request(graph(id)).await.unwrap().unwrap();
    node.client
        .remove_move(graph(id), request.revision)
        .await
        .unwrap();
}

#[tokio::test]
async fn a_destination_found_full_or_changed_is_passed_over() {
    let (_plane, n0, script, _n1, _n2) = scripted().await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    drain(&n0, "n0", false).await;
    let full = || ControlPlaneError::Conflict(Conflict::CapacityExceeded { reservations: 1 });
    script.fail("request_move", full(), 1);
    round(n0.cluster()).await;
    assert_eq!(destination(&n0, &id).await.as_deref(), Some("n2"));
    withdraw(&n0, &id).await;

    let changed = || ControlPlaneError::Conflict(Conflict::RevisionMismatch { current: None });
    script.fail("request_move", changed(), 1);
    round(n0.cluster()).await;
    assert_eq!(destination(&n0, &id).await.as_deref(), Some("n1"));
    withdraw(&n0, &id).await;

    // Every destination found full, or changing at each attempt: the next
    // round tries again.
    script.fail("request_move", full(), 2);
    round(n0.cluster()).await;
    assert_eq!(destination(&n0, &id).await, None);
    script.fail("request_move", changed(), ATTEMPTS);
    round(n0.cluster()).await;
    assert_eq!(destination(&n0, &id).await, None);
    round(n0.cluster()).await;
    assert_eq!(destination(&n0, &id).await.as_deref(), Some("n1"));

    let telemetry = n0.cluster().telemetry();
    let placed = |outcome| telemetry.placements(Placing::Drain, outcome);
    assert_eq!(placed(Placed::Remote), 3);
    assert_eq!(placed(Placed::NoRoom), 1);
    assert_eq!(placed(Placed::Fallback), 1);
    assert_eq!(telemetry.reservation_refusals("capacity"), 3);
    assert_eq!(
        telemetry.reservation_refusals("changed"),
        1 + ATTEMPTS as u64
    );
}

#[tokio::test]
async fn a_drain_waits_for_room_and_a_readable_control_plane() {
    let (_plane, n0, script, _n1, _n2) = scripted().await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    drain(&n0, "n0", false).await;
    let unavailable = || ControlPlaneError::Unavailable("scripted".into());
    for method in ["drain", "graph", "nodes", "drains", "request_move"] {
        script.fail(method, unavailable(), 1);
        round(n0.cluster()).await;
        assert_eq!(destination(&n0, &id).await, None, "{method}");
    }
    // Every other node is drained too: no node has room.
    drain(&n0, "n1", false).await;
    drain(&n0, "n2", false).await;
    round(n0.cluster()).await;
    assert_eq!(destination(&n0, &id).await, None);
    let telemetry = n0.cluster().telemetry();
    let placed = |outcome| telemetry.placements(Placing::Drain, outcome);
    assert_eq!(placed(Placed::NoRoom), 1);
    // The nodes, the drains and the move request; the unread marker and
    // catalog entry left nothing to place.
    assert_eq!(placed(Placed::Error), 3);
    assert_eq!(placed(Placed::Remote), 0);
}

#[tokio::test]
async fn the_drained_node_moves_its_graphs_on_its_own() {
    let plane = MemoryControlPlane::new();
    let background = || Build {
        background: true,
        listening: true,
        ..Build::default()
    };
    let n0 = node_built(&plane, "n0", background()).await;
    // Created while n0 is alone, so it is created there and nothing else
    // runs meanwhile.
    let id = create(&n0, json!({"mode": "durable"})).await;
    let n1 = node_built(&plane, "n1", background()).await;
    drain(&n0, "n0", false).await;
    // Generous for slow runners: a drain round runs every five seconds.
    for _ in 0..600 {
        if owner(&n0, &id).await == "n1" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(owner(&n0, &id).await, "n1");
    // The task ends once the service is gone.
    assert!(!tick(None).await);
    drop(n1);
}

#[tokio::test]
async fn anti_affinity_spreads_a_drained_tenants_graphs() {
    let plane = MemoryControlPlane::new();
    let script = Arc::new(ScriptedPlane::new(plane.connect()));
    let build = Build {
        plane: Some(Arc::clone(&script) as Arc<dyn ControlPlane>),
        listening: true,
        settings: Some(Box::new(|settings: crate::ClusterSettings| {
            settings.with_anti_affinity(crate::AntiAffinity::Tenant)
        })),
        ..Build::default()
    };
    let n0 = node_built(&plane, "n0", build).await;
    keep_lease(&n0);
    // Created while n0 is alone, so both stay there.
    let first = create(&n0, json!({"mode": "durable"})).await;
    let second = create(&n0, json!({"mode": "durable"})).await;
    let _n1 = node(&plane, "n1").await;
    let _n2 = node(&plane, "n2").await;
    drain(&n0, "n0", false).await;
    // The tenant's graphs cannot be counted: the next round tries again.
    let unavailable = ControlPlaneError::Unavailable("scripted".into());
    script.fail("list_graphs", unavailable, 2);
    round(n0.cluster()).await;
    assert_eq!(destination(&n0, &first).await, None);
    assert_eq!(destination(&n0, &second).await, None);
    // Both nodes have the same room: the second graph goes to the node
    // without one of the tenant's graphs.
    round(n0.cluster()).await;
    let mut destinations = vec![
        destination(&n0, &first).await.unwrap(),
        destination(&n0, &second).await.unwrap(),
    ];
    destinations.sort();
    assert_eq!(destinations, ["n1", "n2"]);
}
