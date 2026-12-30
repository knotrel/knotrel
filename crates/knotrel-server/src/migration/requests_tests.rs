//! Move requests carried out by their destination, on nodes of one
//! process sharing an in-memory control plane.

use std::sync::Arc;
use std::time::Duration;

use axum::http::StatusCode;
use knotrel_cluster::{
    ClusterNodeId, ControlPlane, ControlPlaneError, GraphId, MemoryControlPlane, MoveRequestState,
};
use serde_json::json;

use super::*;
use crate::cluster::placement::Capacity;
use crate::migration::test_support::{
    Build, Node, begin, create, eventually, keep_lease, link, listening, node, node_built,
    post_json,
};
use crate::scripted_plane::ScriptedPlane;

fn graphs(node: &Node) -> Graphs {
    Graphs::new(&node.config)
}

fn graph(id: &str) -> GraphId {
    GraphId::new(id).unwrap()
}

/// Requests, through `node`, the move of `id` to `destination`.
async fn request(node: &Node, id: &str, destination: &str) {
    let path = format!("/v1/cluster/graphs/{id}/move");
    let (status, body) = post_json(&node.app, &path, json!({ "destination": destination })).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
}

/// The state of `id`'s move request, if any.
async fn state(node: &Node, id: &str) -> Option<MoveRequestState> {
    let request = node.client.move_request(graph(id)).await.unwrap();
    request.map(|request| request.value.state)
}

async fn owner(node: &Node, id: &str) -> String {
    let entry = node.client.graph(graph(id)).await.unwrap().unwrap();
    entry.value.owner.as_str().to_owned()
}

/// The data directory's root of `node`.
fn root(node: &Node) -> std::path::PathBuf {
    node.config
        .persistence()
        .unwrap()
        .catalog()
        .layout()
        .root()
        .to_owned()
}

/// Whether n1 holds the claim of `id`.
async fn claimed_by_n1(node: &Node, id: &str) -> bool {
    let claim = node.client.claim_of(graph(id)).await.unwrap();
    claim.is_some_and(|claim| claim.value.owner.as_str() == "n1")
}

async fn reserved(node: &Node, on: &str) -> usize {
    let on = ClusterNodeId::new(on).unwrap();
    node.client.reservations(on).await.unwrap().len()
}

/// A source serving its internal routes, a destination, and a durable
/// graph on the source; both keep their leases.
async fn pair(plane: &MemoryControlPlane) -> (Node, Node, String) {
    let n0 = listening(plane, "n0").await;
    let n1 = node(plane, "n1").await;
    keep_lease(&n0);
    keep_lease(&n1);
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 0).await;
    (n0, n1, id)
}

/// A node that holds at most one graph of each tenant
/// (`KNOTREL_TENANT_MAX_GRAPHS=1`).
fn one_graph_per_tenant() -> Build {
    Build {
        server: Some(Box::new(|config: crate::ServerConfig| {
            config.with_tenant_quotas(1, 64, 4).unwrap()
        })),
        ..Build::default()
    }
}

#[tokio::test]
async fn a_destination_at_its_tenant_quota_fails_the_request_before_the_cutover() {
    let plane = MemoryControlPlane::new();
    let n0 = listening(&plane, "n0").await;
    let n1 = node_built(&plane, "n1", one_graph_per_tenant()).await;
    keep_lease(&n0);
    keep_lease(&n1);
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 0).await;
    // n1 holds the tenant's one graph it takes.
    let held = create(&n1, json!({"mode": "durable"})).await;
    assert_eq!(owner(&n0, &held).await, "n1");
    request(&n0, &id, "n1").await;
    round(&n1.service, &graphs(&n1)).await;
    // The request fails with the reason, before the source stopped its
    // writes: no move was recorded, the graph stays with its owner, and
    // nothing of it is left on n1.
    let Some(MoveRequestState::Failed { reason }) = state(&n0, &id).await else {
        panic!("the request did not fail");
    };
    assert!(reason.contains("tenant graph quota"), "{reason}");
    assert!(n0.client.migration(graph(&id)).await.unwrap().is_none());
    assert_eq!(owner(&n0, &id).await, "n0");
    assert_eq!(reserved(&n0, "n1").await, 0);
    let tenant = knotrel_runtime::TenantId::local_default();
    let parsed = crate::graphs::graph_id(&id).unwrap();
    assert!(n1.service.runtime().get(&tenant, &parsed).is_err());
    assert_eq!(n1.cluster().telemetry().moves(), [0, 1, 0, 0, 0]);
    link(&n0, &id, 10).await;
}

#[tokio::test]
async fn a_requested_move_is_carried_out_by_its_destination() {
    let plane = MemoryControlPlane::new();
    let (n0, n1, id) = pair(&plane).await;
    request(&n0, &id, "n1").await;
    assert_eq!(reserved(&n0, "n1").await, 1);
    // The source and other nodes leave it to the destination.
    round(&n0.service, &graphs(&n0)).await;
    assert_eq!(state(&n0, &id).await, Some(MoveRequestState::Pending));

    round(&n1.service, &graphs(&n1)).await;
    assert_eq!(owner(&n0, &id).await, "n1");
    assert_eq!(state(&n0, &id).await, None);
    assert_eq!(reserved(&n0, "n1").await, 0);
    // The destination counts the graph in the capacity it advertises.
    let registration = n0.client.node(ClusterNodeId::new("n1").unwrap()).await;
    let advertised = registration.unwrap().unwrap().value.advertised;
    assert_eq!(Capacity::decode(&advertised).unwrap().graphs, 1);
    link(&n1, &id, 10).await;
    // Counted once, by the destination.
    round(&n1.service, &graphs(&n1)).await;
    assert_eq!(n1.cluster().telemetry().moves(), [1, 0, 0, 0, 0]);
    assert_eq!(n0.cluster().telemetry().moves(), [0; 5]);
}

#[tokio::test]
async fn a_requested_move_that_fails_is_marked_failed() {
    let plane = MemoryControlPlane::new();
    // The source does not serve its internal routes: the copy fails.
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    keep_lease(&n0);
    let id = create(&n0, json!({"mode": "durable"})).await;
    request(&n0, &id, "n1").await;
    round(&n1.service, &graphs(&n1)).await;
    let Some(MoveRequestState::Failed { reason }) = state(&n0, &id).await else {
        panic!("the request did not fail");
    };
    assert!(reason.contains("copy failed"), "{reason}");
    assert_eq!(owner(&n0, &id).await, "n0");
    assert_eq!(reserved(&n0, "n1").await, 0);
    // A failed request is not tried again, nor counted again.
    round(&n1.service, &graphs(&n1)).await;
    assert_eq!(n1.cluster().telemetry().moves(), [0, 0, 0, 1, 0]);
    assert!(matches!(
        state(&n0, &id).await,
        Some(MoveRequestState::Failed { .. })
    ));
}

#[tokio::test]
async fn a_request_whose_graph_is_here_already_is_removed() {
    let plane = MemoryControlPlane::new();
    let (n0, n1, id) = pair(&plane).await;
    request(&n0, &id, "n1").await;
    // The move committed, and the node stopped before it removed the
    // request.
    migrate(&n1.service, &graphs(&n1), &id).await.unwrap();
    round(&n1.service, &graphs(&n1)).await;
    assert_eq!(state(&n0, &id).await, None);
    assert_eq!(reserved(&n0, "n1").await, 0);
}

#[tokio::test]
async fn a_move_under_way_is_left_to_finish() {
    let plane = MemoryControlPlane::new();
    let (n0, n1, id) = pair(&plane).await;
    request(&n0, &id, "n1").await;
    begin(&n1, &id).await;
    round(&n1.service, &graphs(&n1)).await;
    assert_eq!(state(&n0, &id).await, Some(MoveRequestState::Pending));
    assert_eq!(owner(&n0, &id).await, "n0");
}

#[tokio::test]
async fn an_unreadable_catalog_leaves_requests_for_the_next_round() {
    let plane = MemoryControlPlane::new();
    let n0 = listening(&plane, "n0").await;
    let script = Arc::new(ScriptedPlane::new(plane.connect()));
    let build = Build {
        plane: Some(Arc::clone(&script) as Arc<dyn ControlPlane>),
        ..Build::default()
    };
    let n1 = node_built(&plane, "n1", build).await;
    keep_lease(&n0);
    keep_lease(&n1);
    let id = create(&n0, json!({"mode": "durable"})).await;
    request(&n0, &id, "n1").await;
    let unavailable = || ControlPlaneError::Unavailable("scripted".into());
    script.fail("move_requests", unavailable(), 1);
    round(&n1.service, &graphs(&n1)).await;
    script.fail("migration", unavailable(), 1);
    round(&n1.service, &graphs(&n1)).await;
    assert_eq!(state(&n0, &id).await, Some(MoveRequestState::Pending));
    // Then it moves.
    round(&n1.service, &graphs(&n1)).await;
    assert_eq!(owner(&n0, &id).await, "n1");
    assert_eq!(state(&n0, &id).await, None);
}

#[tokio::test]
async fn the_destination_carries_requests_out_on_its_own() {
    let plane = MemoryControlPlane::new();
    let n0 = listening(&plane, "n0").await;
    keep_lease(&n0);
    let build = Build {
        background: true,
        ..Build::default()
    };
    let n1 = node_built(&plane, "n1", build).await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    request(&n0, &id, "n1").await;
    // Generous for slow runners: a round runs every second.
    for _ in 0..600 {
        if state(&n0, &id).await.is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(state(&n0, &id).await, None);
    assert_eq!(owner(&n0, &id).await, "n1");
    // The task ends once the service is gone.
    assert!(!tick(None, &graphs(&n1)).await);
}

#[tokio::test]
async fn a_move_whose_outcome_is_unknown_is_settled_in_the_background_not_failed() {
    let plane = MemoryControlPlane::new();
    let (n0, n1, id) = pair(&plane).await;
    request(&n0, &id, "n1").await;
    // A move of the graph to n1 is recorded, and its outcome is unknown.
    let _recorded = begin(&n1, &id).await;
    let pending = n1.client.move_request(graph(&id)).await.unwrap().unwrap();
    failed(&n1.service, &graphs(&n1), &pending, MoveError::Unsettled).await;
    // The request is not failed: the move is settled in a task of its own,
    // which ends the uncommitted move; the graph stays with its owner.
    assert_eq!(state(&n0, &id).await, Some(MoveRequestState::Pending));
    eventually(async || n0.client.migration(graph(&id)).await.unwrap().is_none()).await;
    assert_eq!(owner(&n0, &id).await, "n0");
    // A next round carries the request out: the first one, unless the task
    // is still deleting what the ended move left.
    eventually(async || {
        round(&n1.service, &graphs(&n1)).await;
        owner(&n0, &id).await == "n1"
    })
    .await;
    link(&n1, &id, 10).await;
}

/// What an earlier move of `id` to `node` that ended without the commit
/// leaves until it is settled: its intent file and its copy.
fn leave_a_copy(node: &Node, id: &str) -> [std::path::PathBuf; 2] {
    let copy = crate::migration::transfer::copy_dir(&root(node), id);
    let intent = crate::migration::transfer::intent_file(&root(node), id);
    std::fs::create_dir_all(&copy).unwrap();
    std::fs::write(&intent, b"").unwrap();
    [copy, intent]
}

#[tokio::test]
async fn a_copy_left_by_an_ended_move_does_not_fail_the_next_one() {
    // The source of an earlier move restarted in the cutover, aborted the
    // move and cleared its record; n1 has not settled the move yet (#489).
    let plane = MemoryControlPlane::new();
    let (n0, n1, id) = pair(&plane).await;
    let left = leave_a_copy(&n1, &id);
    request(&n0, &id, "n1").await;
    round(&n1.service, &graphs(&n1)).await;
    assert_eq!(state(&n0, &id).await, None);
    assert_eq!(owner(&n0, &id).await, "n1");
    assert!(left.iter().all(|path| !path.exists()));
    link(&n1, &id, 10).await;
}

#[tokio::test]
async fn a_move_is_never_settled_while_another_task_holds_the_graph() {
    let plane = MemoryControlPlane::new();
    let (n0, n1, id) = pair(&plane).await;
    let left = leave_a_copy(&n1, &id);
    request(&n0, &id, "n1").await;
    let parsed = crate::graphs::graph_id(&id).unwrap();
    let held = n1.cluster().hold_move(&parsed).unwrap();
    assert!(n1.cluster().hold_move(&parsed).is_none());
    // Neither the requests' round nor the settling of the earlier move
    // touches the graph, and the request stays pending.
    round(&n1.service, &graphs(&n1)).await;
    assert!(!super::super::destination::recover(&n1.service, &graphs(&n1), parsed).await);
    assert_eq!(state(&n0, &id).await, Some(MoveRequestState::Pending));
    assert_eq!(owner(&n0, &id).await, "n0");
    assert!(left.iter().all(|path| path.exists()));
    // Once the graph is free, the next round carries the request out.
    drop(held);
    round(&n1.service, &graphs(&n1)).await;
    assert_eq!(owner(&n0, &id).await, "n1");
    link(&n1, &id, 10).await;
}

#[tokio::test]
async fn an_earlier_copy_that_cannot_be_deleted_fails_the_request_with_the_reason() {
    let plane = MemoryControlPlane::new();
    let (n0, n1, id) = pair(&plane).await;
    // What was left is not marked as a migration's copy: it is not deleted.
    let [copy, _intent] = leave_a_copy(&n1, &id);
    let unknown = copy.join("unknown");
    std::fs::write(&unknown, b"not a copy's file").unwrap();
    request(&n0, &id, "n1").await;
    round(&n1.service, &graphs(&n1)).await;
    let Some(MoveRequestState::Failed { reason }) = state(&n0, &id).await else {
        panic!("the request did not fail");
    };
    assert!(reason.contains("cannot be deleted"), "{reason}");
    assert!(unknown.exists());
    assert_eq!(owner(&n0, &id).await, "n0");
}

#[tokio::test]
async fn recovery_does_not_wait_for_a_new_move_once_the_earlier_one_is_settled() {
    let plane = MemoryControlPlane::new();
    let (_n0, n1, id) = pair(&plane).await;
    let left = leave_a_copy(&n1, &id);
    let parsed = crate::graphs::graph_id(&id).unwrap();
    let recover = async || {
        super::super::destination::recover(&n1.service, &graphs(&n1), parsed.clone()).await
    };
    let held = n1.cluster().hold_move(&parsed).unwrap();
    // The earlier move may still be there: a restarted node is not ready.
    assert!(!recover().await);
    // Its holder settled it and carries out a new move, whose copy and
    // intent file are not touched: the node's recovery is done with it.
    held.settled();
    assert!(recover().await);
    assert!(left.iter().all(|path| path.exists()));
    // The next holder starts from an unsettled move again.
    drop(held);
    let _held = n1.cluster().hold_move(&parsed).unwrap();
    assert!(!recover().await);
}

#[tokio::test]
async fn a_takeover_that_cannot_finish_does_not_hold_up_other_requests() {
    let plane = MemoryControlPlane::new();
    let (n0, n1, stuck) = pair(&plane).await;
    let other = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &other, 0).await;
    // The stuck graph cannot be installed on n1 after its commit.
    let blocker = root(&n1).join("graphs").join(&stuck);
    std::fs::create_dir_all(blocker.parent().unwrap()).unwrap();
    std::fs::write(&blocker, b"not a graph directory").unwrap();
    request(&n0, &stuck, "n1").await;
    request(&n0, &other, "n1").await;
    // One round carries both requests out, without waiting for the stuck
    // takeover.
    tokio::time::timeout(Duration::from_secs(20), round(&n1.service, &graphs(&n1)))
        .await
        .expect("the round waited for the stuck takeover");
    assert_eq!(owner(&n0, &other).await, "n1");
    link(&n1, &other, 10).await;
    assert_eq!(owner(&n0, &stuck).await, "n1");
    assert!(!claimed_by_n1(&n1, &stuck).await);
    // Once the installation can succeed, the takeover finishes by itself.
    std::fs::remove_file(&blocker).unwrap();
    eventually(async || claimed_by_n1(&n1, &stuck).await).await;
    link(&n1, &stuck, 10).await;
}

#[test]
fn a_failure_reason_is_cut_at_a_character_boundary() {
    let long = MoveError::Refused("é".repeat(MAX_MOVE_REASON_BYTES));
    let cut = reason(&long);
    assert!(cut.len() <= MAX_MOVE_REASON_BYTES);
    assert!(cut.starts_with("the move cannot start: é"));
    let short = MoveError::Ended;
    assert_eq!(reason(&short), short.to_string());
}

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

/// Catalogues, through the plane of `node`, an active graph `id` on n0
/// whose identifier is a valid cluster one but no local one, and requests
/// its move to n1.
async fn malformed_request(node: &Node, id: &str) -> knotrel_cluster::Versioned<MoveRequest> {
    use knotrel_cluster::{
        ClaimRequest, Epoch, NewGraph, NewMoveRequest, ReservationRequest, Room, TenantId,
    };
    let n0 = ClusterNodeId::new("n0").unwrap();
    let n1 = ClusterNodeId::new("n1").unwrap();
    let source = node.client.node(n0.clone()).await.unwrap().unwrap();
    node.client
        .create_graph(NewGraph {
            graph: graph(id),
            tenant: TenantId::local_default(),
            record: "{}".into(),
            owner: n0.clone(),
            creation: None,
            tenant_max_graphs: None,
            reservation: ReservationRequest {
                bytes: 0,
                registration: source.revision,
                room: Room::UNBOUNDED,
            },
            replica_set: None,
            now_ms: 0,
        })
        .await
        .unwrap();
    node.client
        .claim(ClaimRequest {
            graph: graph(id),
            node: n0.clone(),
            lease: source.value.lease,
            expected_epoch: Epoch::ZERO,
        })
        .await
        .unwrap();
    node.client
        .activate_graph(graph(id), n0, Epoch::new(1))
        .await
        .unwrap();
    let destination = node.client.node(n1.clone()).await.unwrap().unwrap();
    node.client
        .request_move(NewMoveRequest {
            graph: graph(id),
            destination: n1,
            reservation: ReservationRequest {
                bytes: 0,
                registration: destination.revision,
                room: Room::UNBOUNDED,
            },
            now_ms: 0,
        })
        .await
        .unwrap()
}

#[tokio::test]
async fn a_request_naming_no_local_graph_is_failed_and_the_next_one_is_carried_out() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let (n0, n1, id) = pair(&plane).await;
    // Sorted before the valid identifier: read first.
    let bad = "bad-graph";
    malformed_request(&n0, bad).await;
    request(&n0, &id, "n1").await;
    round(&n1.service, &graphs(&n1)).await;
    let Some(MoveRequestState::Failed { reason }) = state(&n0, bad).await else {
        panic!("the request naming no local graph did not fail");
    };
    assert_eq!(reason, NOT_LOCAL);
    assert_eq!(owner(&n0, bad).await, "n0");
    assert_eq!(n1.cluster().telemetry().moves(), [1, 1, 0, 0, 0]);
    // The valid request after it is carried out in the same round.
    assert_eq!(owner(&n0, &id).await, "n1");
    assert_eq!(state(&n0, &id).await, None);
    assert_eq!(reserved(&n0, "n1").await, 0);
    link(&n1, &id, 10).await;
}

#[tokio::test]
async fn an_unsettled_move_naming_no_local_graph_is_failed_not_settled() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    keep_lease(&n0);
    let pending = malformed_request(&n0, "bad-graph").await;
    failed(&n1.service, &graphs(&n1), &pending, MoveError::Unsettled).await;
    assert!(matches!(
        state(&n0, "bad-graph").await,
        Some(MoveRequestState::Failed { .. })
    ));
    assert_eq!(reserved(&n0, "n1").await, 0);
}

#[tokio::test]
async fn failed_moves_are_counted_by_cause() {
    let plane = MemoryControlPlane::new();
    let (n0, n1, id) = pair(&plane).await;
    let errors = [
        MoveError::Ended,
        MoveError::ControlPlane(ControlPlaneError::Unavailable("down".into())),
        MoveError::Install("no space".into()),
    ];
    for error in errors {
        request(&n0, &id, "n1").await;
        let pending = n0.client.move_request(graph(&id)).await.unwrap().unwrap();
        failed(&n1.service, &graphs(&n1), &pending, error).await;
    }
    assert_eq!(n1.cluster().telemetry().moves(), [0, 0, 1, 0, 2]);
}
