//! A move that aborts closes the source's export at once, on every path: the
//! destination aborts, its copy fails, the source aborts a cutover that
//! outlasted its bound, the destination or the source restarts, and a failed
//! move request is withdrawn and requested again.
//!
//! Test nodes check their exports only every hour ([`NO_EXPORT_CHECK`]), so
//! an export seen closed within a test's bounded wait was closed by the
//! watch of the control plane, not by the safety net; no test depends on
//! how fast the runner is. After each abort the source keeps serving writes
//! and reads, and a later move of the same graph completes.

use axum::http::StatusCode;
use knotrel_cluster::{BoxFuture, MemoryControlPlane, MoveRequestState};
use serde_json::json;

use super::tests::{graph, internal_url, prepared, root};
use super::*;
use crate::migration::recovery::Recovery;
use crate::migration::requests::round;
use crate::migration::test_support::*;
use crate::migration::transfer::PeerError;

/// How many times a test tries a move again that a hurried source aborted
/// because its cutover outlasted the short bound on a slow runner.
const MOVE_ATTEMPTS: usize = 5;

/// Waits, within [`eventually`]'s bound, until `node` no longer exports
/// `request`. Test nodes have no safety net within that bound
/// ([`NO_EXPORT_CHECK`]), so the watch closed it.
pub(super) async fn closed_at_once(node: &Node, request: &TransferRequest) {
    eventually(async || !node.exports.is_open(request)).await;
}

/// Checks that `node` serves `id`: a write is applied, then a read sees it.
pub(super) async fn serves(node: &Node, id: &str, source: u64) {
    eventually(async || try_link(node, id, source).await.0 == StatusCode::OK).await;
    let query = json!({
        "op": "connected",
        "source": source.to_string(),
        "target": (source + 1).to_string(),
    });
    let path = format!("/v1/graphs/{id}/operations");
    let (status, body) = post_json(&node.app, &path, query).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["connected"], true, "{body}");
}

/// Moves `id` to `n1` with a whole move and checks that `n1` serves it. A
/// move the source aborts ([`MoveError::Ended`]: a hurried source's cutover
/// outlasted its bound on a slow runner) is tried again, a few times.
async fn moves_again(n1: &Node, id: &str) {
    let graphs = Graphs::new(&n1.config);
    for attempt in 1.. {
        let moved = migrate(&n1.service, &graphs, id).await;
        if attempt >= MOVE_ATTEMPTS || !matches!(moved, Err(MoveError::Ended)) {
            moved.unwrap();
            break;
        }
    }
    let entry = n1.client.graph(graph(id)).await.unwrap().unwrap().value;
    assert_eq!(entry.owner.as_str(), "n1");
    serves(n1, id, 50).await;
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

/// A source serving its internal routes, whose cutover bound is short: a
/// test waits it out where an admitted write outlasts it, and a later move
/// commits within it unless the runner is very slow (then it is tried
/// again, [`MOVE_ATTEMPTS`]). A loaded runner can take longer than a few
/// hundred milliseconds for a whole move.
fn hurried() -> Build {
    Build {
        settings: Some(Box::new(|settings: crate::ClusterSettings| {
            settings
                .with_cutover_timeout(Duration::from_secs(2))
                .unwrap()
        })),
        listening: true,
        ..Build::default()
    }
}

/// A transport whose record requests fail: the copy fails after the
/// export is open.
struct FailingRecords(HttpPeer);

impl TransferPeer for FailingRecords {
    fn open(&self) -> BoxFuture<'_, Result<CommitPosition, PeerError>> {
        self.0.open()
    }

    fn checkpoint(&self) -> BoxFuture<'_, Result<Vec<u8>, PeerError>> {
        self.0.checkpoint()
    }

    fn records(
        &self,
        _after: CommitPosition,
        _up_to: Option<CommitPosition>,
        _max_bytes: u64,
    ) -> BoxFuture<'_, Result<Vec<u8>, PeerError>> {
        let failed = Err(PeerError::Unavailable("cut off".to_owned()));
        Box::pin(std::future::ready(failed))
    }
}

#[tokio::test]
async fn the_destination_aborting_closes_the_export_at_once() {
    let plane = MemoryControlPlane::new();
    let (n0, n1, id) = pair(&plane).await;
    let (mut mv, request) = begin(&n1, &id).await;
    let peer = HttpPeer::new(
        &crate::internal::InternalClient::plain(),
        &internal_url(&n1).await,
        request.clone(),
    )
    .unwrap();
    peer.open().await.unwrap();
    assert!(n0.exports.is_open(&request));

    assert_eq!(
        mv.abort(&n1.client).await.unwrap(),
        DestinationStatus::Aborted
    );
    closed_at_once(&n0, &request).await;
    assert!(matches!(peer.checkpoint().await, Err(PeerError::Refused)));
    serves(&n0, &id, 10).await;
    moves_again(&n1, &id).await;
}

#[tokio::test]
async fn a_failed_copy_closes_the_export_at_once() {
    let plane = MemoryControlPlane::new();
    let (n0, n1, id) = pair(&plane).await;
    let (graphs, root) = (Graphs::new(&n1.config), root(&n1));
    let this = prepared(&n1, &graphs, &id, &root).await;
    let (mut mv, request) = begin(&n1, &id).await;
    let peer = HttpPeer::new(
        &crate::internal::InternalClient::plain(),
        &internal_url(&n1).await,
        request.clone(),
    )
    .unwrap();
    let error = this
        .catch_up(&mv, Arc::new(FailingRecords(peer)))
        .await
        .unwrap_err();
    assert!(n0.exports.is_open(&request));

    // The destination gives the move up, as `migrate` does.
    let error = this.give_up(&mut mv, error).await;
    assert!(matches!(error, MoveError::Copy(_)), "{error}");
    closed_at_once(&n0, &request).await;
    assert!(!copy_dir(&root, &id).exists());
    serves(&n0, &id, 10).await;
    moves_again(&n1, &id).await;
}

#[tokio::test]
async fn a_cutover_the_source_aborts_closes_the_export_at_once() {
    let plane = MemoryControlPlane::new();
    let n0 = node_built(&plane, "n0", hurried()).await;
    let n1 = node(&plane, "n1").await;
    keep_lease(&n0);
    keep_lease(&n1);
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 0).await;
    let (_mv, request) = begin(&n1, &id).await;
    let peer = HttpPeer::new(
        &crate::internal::InternalClient::plain(),
        &internal_url(&n1).await,
        request.clone(),
    )
    .unwrap();
    peer.open().await.unwrap();
    // An admitted write outlasts the cutover bound: the source aborts.
    let ticket = n0.cluster().gates().admit(&id, n0.cluster().now()).unwrap();
    assert!(matches!(peer.cutover().await, Err(PeerError::Refused)));
    closed_at_once(&n0, &request).await;
    drop(ticket);
    serves(&n0, &id, 10).await;
    moves_again(&n1, &id).await;
}

/// Recovers the moves of the restarted node of `process`, in rounds.
async fn recover(process: &Process) {
    let node = process.node();
    let graphs = Graphs::new(&node.config);
    let mut recovery = Recovery::scan(&graphs);
    for _ in 0..50 {
        if recovery.round(&node.service, &graphs).await {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("the moves were not recovered: {recovery:?}");
}

#[tokio::test]
async fn a_destination_restart_closes_the_export_once_it_aborts_the_move() {
    let plane = MemoryControlPlane::new();
    let n0 = listening(&plane, "n0").await;
    keep_lease(&n0);
    let mut n1 = Process::start(&plane, "n1", || Build {
        keep_lease: true,
        ..Build::default()
    })
    .await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 0).await;
    let request = {
        let n1 = n1.node();
        let (graphs, root) = (Graphs::new(&n1.config), root(n1));
        let this = prepared(n1, &graphs, &id, &root).await;
        this.record_intent().unwrap();
        let (mv, request) = begin(n1, &id).await;
        let peer = HttpPeer::new(
            &crate::internal::InternalClient::plain(),
            &internal_url(n1).await,
            request.clone(),
        )
        .unwrap();
        drop(this.catch_up(&mv, Arc::new(peer)).await.unwrap());
        request
    };
    assert!(n0.exports.is_open(&request));

    // The crash alone leaves the move open; the restarted destination
    // aborts it.
    n1.crash().await;
    assert!(n0.exports.is_open(&request));
    n1.restart().await;
    recover(&n1).await;
    closed_at_once(&n0, &request).await;
    serves(&n0, &id, 10).await;
    moves_again(n1.node(), &id).await;
}

#[tokio::test]
async fn a_restarted_source_holds_no_export_and_moves_again() {
    let plane = MemoryControlPlane::new();
    let mut n0 = Process::start(&plane, "n0", || Build {
        listening: true,
        keep_lease: true,
        ..Build::default()
    })
    .await;
    let n1 = node(&plane, "n1").await;
    keep_lease(&n1);
    let id = create(n0.node(), json!({"mode": "durable"})).await;
    link(n0.node(), &id, 0).await;
    let (graphs, root) = (Graphs::new(&n1.config), root(&n1));
    let this = prepared(&n1, &graphs, &id, &root).await;
    let (mut mv, request) = begin(&n1, &id).await;
    let peer = HttpPeer::new(
        &crate::internal::InternalClient::plain(),
        &internal_url(&n1).await,
        request.clone(),
    )
    .unwrap();
    drop(this.catch_up(&mv, Arc::new(peer)).await.unwrap());
    assert!(n0.node().exports.is_open(&request));

    // The export went with the process; the restarted source aborts the
    // move it can no longer stream.
    n0.crash().await;
    n0.restart().await;
    assert!(!n0.node().exports.exporting(&request.graph));
    recover(&n0).await;
    assert_eq!(
        mv.observe(&n1.client).await.unwrap(),
        DestinationStatus::Aborted
    );
    assert!(matches!(
        this.give_up(&mut mv, MoveError::Ended).await,
        MoveError::Ended
    ));
    serves(n0.node(), &id, 10).await;
    moves_again(&n1, &id).await;
}

#[tokio::test]
async fn a_failed_request_is_withdrawn_and_requested_again() {
    let plane = MemoryControlPlane::new();
    let n0 = node_built(&plane, "n0", hurried()).await;
    let n1 = node(&plane, "n1").await;
    keep_lease(&n0);
    keep_lease(&n1);
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 0).await;
    let path = format!("/v1/cluster/graphs/{id}/move");

    // The move fails at its cutover, which an admitted write outlasts.
    requested(&n0, &path).await;
    let ticket = n0.cluster().gates().admit(&id, n0.cluster().now()).unwrap();
    let state = carried_out(&n0, &n1, &id).await;
    assert!(matches!(state, Some(MoveRequestState::Failed { .. })));
    eventually(async || !n0.exports.exporting(&graph(&id))).await;
    drop(ticket);
    serves(&n0, &id, 10).await;

    // The operator withdraws the failed request and asks again, until the
    // move completes (see [`carried_out`]).
    for attempt in 1.. {
        let (status, body) = internal(&n0.app, "DELETE", &path, &[]).await;
        assert_eq!(status, StatusCode::NO_CONTENT, "{body}");
        requested(&n0, &path).await;
        let state = carried_out(&n0, &n1, &id).await;
        if attempt >= MOVE_ATTEMPTS || state.is_none() {
            assert!(state.is_none(), "{state:?}");
            break;
        }
    }
    let entry = n1.client.graph(graph(&id)).await.unwrap().unwrap().value;
    assert_eq!(entry.owner.as_str(), "n1");
    serves(&n1, &id, 50).await;
}

/// Requests, through `n0`, the move of its graph at `path` to n1.
async fn requested(n0: &Node, path: &str) {
    let (status, body) = post_json(&n0.app, path, json!({"destination": "n1"})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
}

/// Has n1 carry out the move request of `id`, round after round, until it
/// is removed (the move completed: `None`) or failed, within
/// [`eventually`]'s bound. A request a round leaves pending (a move whose
/// outcome was not known yet) is carried out again in the next round.
async fn carried_out(n0: &Node, n1: &Node, id: &str) -> Option<MoveRequestState> {
    let graphs = Graphs::new(&n1.config);
    let mut state = None;
    eventually(async || {
        round(&n1.service, &graphs).await;
        let request = n0.client.move_request(graph(id)).await.unwrap();
        state = request.map(|request| request.value.state);
        !matches!(state, Some(MoveRequestState::Pending))
    })
    .await;
    state
}
