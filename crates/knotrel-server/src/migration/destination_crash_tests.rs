//! A crash of the destination after each step of a move, then its restart
//! and recovery ([`super::super::recovery`]): a move that did not commit is
//! aborted and the source serves again; a committed move ends on the
//! destination; no step leaves two nodes serving the graph. A
//! `source_managed` graph, which moves as one snapshot, is installed after
//! a crash between the commit and the installation without losing its
//! feeder's position.

use axum::http::StatusCode;
use knotrel_cluster::{ClusterNodeId, ControlPlane, MemoryControlPlane, MigrationState};
use serde_json::json;

use super::tests::{graph, internal_url, prepared, root};
use super::*;
use crate::migration::recovery::Recovery;
use crate::migration::test_support::*;

/// The steps of a move on the destination, in order. A test crashes the
/// destination right after one of them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Step {
    /// The intent file is written.
    Intent,
    /// The migration record is open.
    Begun,
    /// The checkpoint and the records are copied.
    Copied,
    /// The source cut its writes over and recorded P.
    CutOver,
    /// The copy is published at P.
    Published,
    /// The move is committed.
    Committed,
    /// Committed, and the copy's files are linked into the graph's
    /// directories, but the graph is not published: a crash inside the
    /// installation.
    Installing,
    /// The copy is installed as a graph of this node.
    Installed,
    /// The destination claimed e + 1.
    Claimed,
}

const STEPS: [Step; 9] = [
    Step::Intent,
    Step::Begun,
    Step::Copied,
    Step::CutOver,
    Step::Published,
    Step::Committed,
    Step::Installing,
    Step::Installed,
    Step::Claimed,
];

/// Runs the move of `id` from n0 to the node of `n1` until `stop`.
async fn run_until(n1: &Node, id: &str, stop: Step) {
    let (graphs, root) = (Graphs::new(&n1.config), root(n1));
    let this = prepared(n1, &graphs, id, &root).await;
    this.record_intent().unwrap();
    if stop == Step::Intent {
        return;
    }
    let (mut mv, request) = begin(n1, id).await;
    if stop == Step::Begun {
        return;
    }
    let peer = Arc::new(
        HttpPeer::new(
            &crate::internal::InternalClient::plain(),
            &internal_url(n1).await,
            request,
        )
        .unwrap(),
    );
    let mut copy = this
        .catch_up(&mv, Arc::clone(&peer) as Arc<dyn TransferPeer>)
        .await
        .unwrap();
    if stop == Step::Copied {
        return;
    }
    let position = this.cut_over(&mut mv, &peer).await.unwrap();
    if stop == Step::CutOver {
        return;
    }
    copy.finish(CommitPosition::new(position.0)).await.unwrap();
    drop(copy);
    if stop == Step::Published {
        return;
    }
    this.commit(&mut mv, position).await.unwrap();
    if stop == Step::Installing {
        // What the installation links before a crash.
        let dirs = data_layout(n1).graph(&this.id);
        let copy = this.copy_dir();
        link_files(&copy.join(knotrel_storage::transfer::WAL_DIR), &dirs.wal).unwrap();
        let snapshots = copy.join(knotrel_storage::transfer::SNAPSHOTS_DIR);
        link_files(&snapshots, &dirs.snapshots).unwrap();
    }
    if stop <= Step::Installing {
        return;
    }
    this.install().await.unwrap();
    if stop == Step::Installed {
        return;
    }
    this.claim(&mut mv).await.unwrap();
}

/// The data directory's layout of `node`.
fn data_layout(node: &Node) -> knotrel_runtime::DataLayout {
    node.config
        .persistence()
        .unwrap()
        .catalog()
        .layout()
        .clone()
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

/// Whether `node` answers that nodes 0 and 1 of `id` are connected.
async fn connected(node: &Node, id: &str) -> bool {
    let query = json!({"op": "connected", "source": "0", "target": "1"});
    let path = format!("/v1/graphs/{id}/operations");
    let (status, body) = post_json(&node.app, &path, query).await;
    status == StatusCode::OK && body["connected"] == true
}

#[tokio::test]
async fn a_destination_crash_at_any_step_ends_with_one_owner() {
    let plane = MemoryControlPlane::new();
    // The steps commit under the bound however slow the runner is.
    let n0 = node_built(&plane, "n0", patient_source()).await;
    let mut n1 = Process::start(&plane, "n1", destination).await;
    for stop in STEPS {
        let id = create(&n0, json!({"mode": "durable"})).await;
        link(&n0, &id, 0).await;
        run_until(n1.node(), &id, stop).await;
        n1.crash().await;
        n1.restart().await;
        recover(&n1).await;

        let n1 = n1.node();
        let root = root(n1);
        assert!(!copy_dir(&root, &id).exists(), "{stop:?}");
        assert!(!intent_file(&root, &id).exists(), "{stop:?}");
        let entry = n1.client.graph(graph(&id)).await.unwrap().unwrap().value;
        if stop <= Step::Published {
            // Aborted: the source serves again, its graph unchanged.
            assert!(n1.client.migration(graph(&id)).await.unwrap().is_none());
            assert_eq!(entry.owner, ClusterNodeId::new("n0").unwrap(), "{stop:?}");
            assert_eq!(entry.epoch, Epoch::new(1), "{stop:?}");
            eventually(async || try_link(&n0, &id, 10).await.0 == StatusCode::OK).await;
            assert!(connected(&n0, &id).await, "{stop:?}");
            continue;
        }
        assert_eq!(entry.owner, ClusterNodeId::new("n1").unwrap(), "{stop:?}");
        // Its claim at epoch 2 went with the crash after Claimed: the
        // restarted node claims epoch 3.
        let epoch = if stop == Step::Claimed { 3 } else { 2 };
        assert_eq!(entry.epoch, Epoch::new(epoch), "{stop:?}");
        assert_eq!(
            try_link(&n0, &id, 10).await.0,
            StatusCode::MISDIRECTED_REQUEST
        );
        // Committed: the destination installed the copy and serves it. A
        // record left committed after the claim stays until a later move
        // replaces it.
        if stop != Step::Claimed {
            assert!(n1.client.migration(graph(&id)).await.unwrap().is_none());
        }
        assert!(connected(n1, &id).await, "{stop:?}");
        link(n1, &id, 10).await;
    }
}

/// A destination that keeps its lease (see [`Build::keep_lease`]).
fn destination() -> Build {
    Build {
        keep_lease: true,
        ..Build::default()
    }
}

/// A source whose cutover bound is short, serving its internal routes: for
/// the tests whose move must end by the bound passing.
fn source() -> Build {
    source_bounded(Duration::from_millis(300))
}

/// A source whose cutover bound outlasts any test, serving its internal
/// routes: for the tests whose move must commit. Under a short bound, a
/// slow runner can let the bound pass while the destination publishes its
/// copy, and the source then aborts the move before the commit.
fn patient_source() -> Build {
    source_bounded(crate::ClusterSettings::MAX_CUTOVER_TIMEOUT)
}

/// A source with cutover bound `bound`, serving its internal routes and
/// keeping its lease: a test that runs for long on a slow runner would
/// otherwise see it stop serving its graphs (409 `graph_not_served` to the
/// destination's cutover).
fn source_bounded(bound: Duration) -> Build {
    Build {
        settings: Some(Box::new(move |settings: crate::ClusterSettings| {
            settings.with_cutover_timeout(bound).unwrap()
        })),
        listening: true,
        keep_lease: true,
        ..Build::default()
    }
}

/// Whether the restarted source quarantined its copy of `id`.
fn quarantined(node: &Node, id: &str) -> bool {
    let quarantined = node.service.runtime().quarantined();
    quarantined.iter().any(|(_, graph)| graph.as_str() == id)
}

/// Whether `node` keeps a copy of `id` in its local catalog, in any state.
fn kept(node: &Node, id: &str) -> bool {
    let cluster = node.service.cluster().unwrap();
    cluster.data_dir().catalog().snapshot().graph(id).is_some()
}

/// A move of `id` to n1 that stands after the source recorded P, and its
/// parts.
struct CutOver<'a> {
    this: Move<'a>,
    mv: DestinationMove,
    /// The copy, until it is published.
    copy: Option<CopyDriver>,
    position: CutoverPosition,
}

async fn cut_over<'a>(n1: &'a Node, graphs: &'a Graphs, id: &str, root: &'a Path) -> CutOver<'a> {
    let this = prepared(n1, graphs, id, root).await;
    let (mut mv, request) = begin(n1, id).await;
    let peer = Arc::new(
        HttpPeer::new(
            &crate::internal::InternalClient::plain(),
            &internal_url(n1).await,
            request,
        )
        .unwrap(),
    );
    let copy = this
        .catch_up(&mv, Arc::clone(&peer) as Arc<dyn TransferPeer>)
        .await
        .unwrap();
    let position = this.cut_over(&mut mv, &peer).await.unwrap();
    CutOver {
        this,
        mv,
        copy: Some(copy),
        position,
    }
}

/// The destination publishes its copy at P.
async fn publish(move_: &mut CutOver<'_>) {
    let mut copy = move_.copy.take().expect("not published yet");
    let position = CommitPosition::new(move_.position.0);
    copy.finish(position).await.unwrap();
}

/// The destination publishes its copy at P and commits.
async fn publish_and_commit(move_: &mut CutOver<'_>) -> Result<(), MoveError> {
    publish(move_).await;
    move_.this.commit(&mut move_.mv, move_.position).await
}

/// Recovers the restarted source of `process` in one round: a cutover is
/// then followed in the background. Returns what is left, the adoption of
/// a graph whose move is still in cutover.
async fn recover_source(process: &Process) -> Recovery {
    let node = process.node();
    let graphs = Graphs::new(&node.config);
    let mut recovery = Recovery::scan(&graphs);
    recovery.round(&node.service, &graphs).await;
    assert!(recovery.moves_resolved());
    recovery
}

#[tokio::test]
async fn a_source_crash_while_copying_aborts_the_move() {
    let plane = MemoryControlPlane::new();
    let mut n0 = Process::start(&plane, "n0", source).await;
    let n1 = node(&plane, "n1").await;
    // n1 outlives the source's crashes and restarts: keep its lease.
    keep_lease(&n1);
    let (graphs, root) = (Graphs::new(&n1.config), root(&n1));
    let id = create(n0.node(), json!({"mode": "durable"})).await;
    link(n0.node(), &id, 0).await;
    let this = prepared(&n1, &graphs, &id, &root).await;
    let (mut mv, request) = begin(&n1, &id).await;
    let peer = Arc::new(
        HttpPeer::new(
            &crate::internal::InternalClient::plain(),
            &internal_url(&n1).await,
            request,
        )
        .unwrap(),
    );
    let copy = this
        .catch_up(&mv, Arc::clone(&peer) as Arc<dyn TransferPeer>)
        .await
        .unwrap();
    drop(copy);
    n0.crash().await;
    n0.restart().await;
    // The restarted source aborts the move it cannot stream any more.
    recover_source(&n0).await;
    let error = this.cut_over(&mut mv, &peer).await.unwrap_err();
    assert!(matches!(error, MoveError::Ended), "{error}");
    assert!(matches!(
        this.give_up(&mut mv, error).await,
        MoveError::Ended
    ));
    assert!(n1.client.migration(graph(&id)).await.unwrap().is_none());
    assert!(!copy_dir(&root, &id).exists());
    let entry = n1.client.graph(graph(&id)).await.unwrap().unwrap().value;
    assert_eq!(entry.owner, ClusterNodeId::new("n0").unwrap());
    // The source's claim went with the crash: the restarted source claims
    // the graph again, at the next epoch, and serves it.
    assert_eq!(entry.epoch, Epoch::new(2));
    assert!(connected(n0.node(), &id).await);
    link(n0.node(), &id, 10).await;
}

/// The lease clock of [`tripped_source`], kept across its restarts.
static SOURCE_CLOCK: std::sync::LazyLock<Arc<TripClock>> = std::sync::LazyLock::new(TripClock::new);

/// A patient source whose bound passes when a test trips its clock,
/// [`SOURCE_CLOCK`], an hour ahead: for the tests that must see the source
/// before and after its bound passed, however slow the runner. Only one
/// test uses it.
fn tripped_source() -> Build {
    Build {
        clock: Some(Arc::clone(&SOURCE_CLOCK) as Arc<dyn knotrel_runtime::LeaseClock>),
        ..patient_source()
    }
}

#[tokio::test]
async fn a_source_crash_after_p_ends_with_one_owner_whoever_wins() {
    let plane = MemoryControlPlane::new();
    let mut n0 = Process::start(&plane, "n0", tripped_source).await;
    let n1 = node(&plane, "n1").await;
    // n1 outlives the source's crashes and restarts: keep its lease.
    keep_lease(&n1);
    let (graphs, root) = (Graphs::new(&n1.config), root(&n1));
    for commit_first in [false, true] {
        let id = create(n0.node(), json!({"mode": "durable"})).await;
        link(n0.node(), &id, 0).await;
        let mut move_ = cut_over(&n1, &graphs, &id, &root).await;
        n0.crash().await;
        n0.restart().await;
        if commit_first {
            // The destination commits before the bound passes again: the
            // restarted source hands the graph over, and deletes its copy
            // once the destination claimed the graph.
            publish_and_commit(&mut move_).await.unwrap();
            recover_source(&n0).await;
            assert!(kept(n0.node(), &id));
            move_.this.take_over(&mut move_.mv).await.unwrap();
            eventually(async || !kept(n0.node(), &id)).await;
            assert!(!quarantined(n0.node(), &id));
            assert!(connected(&n1, &id).await);
            assert_eq!(
                try_link(n0.node(), &id, 10).await.0,
                StatusCode::MISDIRECTED_REQUEST
            );
            continue;
        }
        // The restarted source aborts once the bound passed again, before
        // the destination commits; it cannot claim the graph meanwhile.
        let mut recovery = recover_source(&n0).await;
        assert!(!recovery.is_done());
        SOURCE_CLOCK.arm(0);
        eventually(async || {
            let record = n1.client.migration(graph(&id)).await.unwrap();
            record.is_some_and(|record| record.value.state == MigrationState::Aborted)
        })
        .await;
        let error = publish_and_commit(&mut move_).await.unwrap_err();
        assert!(matches!(error, MoveError::Ended), "{error}");
        move_.this.give_up(&mut move_.mv, error).await;
        assert!(n1.client.migration(graph(&id)).await.unwrap().is_none());
        assert!(!copy_dir(&root, &id).exists());
        assert!(!quarantined(n0.node(), &id));
        let entry = n1.client.graph(graph(&id)).await.unwrap().unwrap().value;
        assert_eq!(entry.owner, ClusterNodeId::new("n0").unwrap());
        assert!(SOURCE_CLOCK.disarm(), "the source's clock jumped");
        // After the abort the source adopts the graph again, under a lease
        // renewed after the jump.
        n0.node().cluster().renew().await.unwrap();
        let graphs0 = Graphs::new(&n0.node().config);
        assert!(recovery.round(&n0.node().service, &graphs0).await);
        assert!(connected(n0.node(), &id).await);
        link(n0.node(), &id, 10).await;
    }
}

#[tokio::test]
async fn a_source_crash_after_the_commit_or_the_release_hands_the_graph_over() {
    let plane = MemoryControlPlane::new();
    let mut n0 = Process::start(&plane, "n0", patient_source).await;
    let n1 = node(&plane, "n1").await;
    // n1 outlives the source's crashes and restarts: keep its lease.
    keep_lease(&n1);
    let (graphs, root) = (Graphs::new(&n1.config), root(&n1));
    for released in [false, true] {
        let id = create(n0.node(), json!({"mode": "durable"})).await;
        link(n0.node(), &id, 0).await;
        let mut move_ = cut_over(&n1, &graphs, &id, &root).await;
        publish_and_commit(&mut move_).await.unwrap();
        if released {
            move_.this.take_over(&mut move_.mv).await.unwrap();
        }
        n0.crash().await;
        n0.restart().await;
        recover_source(&n0).await;
        // A record still committed tells the restarted source to delete its
        // copy once the destination claimed the graph; once cleared, the
        // catalog sends clients to the owner.
        if !released {
            assert!(kept(n0.node(), &id));
            move_.this.take_over(&mut move_.mv).await.unwrap();
            eventually(async || !kept(n0.node(), &id)).await;
        }
        assert!(connected(&n1, &id).await);
        assert_eq!(
            try_link(n0.node(), &id, 10).await.0,
            StatusCode::MISDIRECTED_REQUEST
        );
    }
}

#[tokio::test]
async fn a_copy_quarantined_at_the_handover_is_deleted_after_a_crash() {
    let plane = MemoryControlPlane::new();
    let mut n0 = Process::start(&plane, "n0", patient_source).await;
    let n1 = node(&plane, "n1").await;
    keep_lease(&n1);
    let (graphs, dest_root) = (Graphs::new(&n1.config), root(&n1));
    let id = create(n0.node(), json!({"mode": "durable"})).await;
    link(n0.node(), &id, 0).await;
    let mut move_ = cut_over(&n1, &graphs, &id, &dest_root).await;
    // The source must not learn the commit before it crashes, or it could
    // release its claim and delete its copy first. The restarted process
    // connects again.
    n0.node().client.set_reachable(false);
    publish_and_commit(&mut move_).await.unwrap();
    // The source quarantined its copy at the handover, then crashed before
    // deleting it: the restarted node does not load the copy.
    let tenant = knotrel_runtime::TenantId::local_default();
    n0.node().cluster().quarantine_durably(&tenant, &id).await;
    n0.crash().await;
    n0.restart().await;
    assert!(kept(n0.node(), &id));
    assert_eq!(n0.node().cluster().capacity().kept_copies, 1);
    #[cfg(unix)]
    {
        // Its files cannot be removed: the copy stays quarantined.
        use std::os::unix::fs::PermissionsExt;
        let data_dir = root(n0.node());
        let mode = std::fs::metadata(&data_dir).unwrap().permissions();
        std::fs::set_permissions(&data_dir, std::fs::Permissions::from_mode(0o500)).unwrap();
        let parsed = crate::graphs::graph_id(&id).unwrap();
        crate::graphs::remove_handed_over(&n0.node().service, tenant, parsed).await;
        std::fs::set_permissions(&data_dir, mode).unwrap();
        assert!(kept(n0.node(), &id));
    }
    // The record still holds the commit: the copy is deleted once the
    // destination claimed the graph.
    recover_source(&n0).await;
    assert!(kept(n0.node(), &id));
    move_.this.take_over(&mut move_.mv).await.unwrap();
    eventually(async || !kept(n0.node(), &id)).await;
    assert_eq!(n0.node().cluster().capacity().kept_copies, 0);
    assert!(connected(&n1, &id).await);
}

#[tokio::test]
async fn an_abort_racing_a_commit_whose_answer_was_lost_finds_the_commit() {
    let plane = MemoryControlPlane::new();
    // The source's bound passes when the test says, once the commit is
    // applied, however slow the runner: its clock jumps an hour ahead then.
    // Under a short bound, a slow publish would let the source abort the
    // move before the commit, and keep the graph.
    let clock = TripClock::new();
    let source = Build {
        clock: Some(Arc::clone(&clock) as Arc<dyn knotrel_runtime::LeaseClock>),
        ..patient_source()
    };
    let n0 = node_built(&plane, "n0", source).await;
    let n1 = node(&plane, "n1").await;
    let renewal = keep_lease(&n1);
    let (graphs, root) = (Graphs::new(&n1.config), root(&n1));
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 0).await;
    let mut move_ = cut_over(&n1, &graphs, &id, &root).await;
    publish(&mut move_).await;
    move_.mv.observe(&n1.client).await.unwrap();
    // The commit is applied, but its answer is lost. n1's renewal would
    // take the fault: it stops meanwhile.
    renewal.abort();
    let _ = renewal.await;
    n1.client.inject(knotrel_cluster::Fault::LostAnswer);
    let status = move_.mv.commit(&n1.client, move_.position).await;
    assert!(status.is_err() || status == Ok(DestinationStatus::Uncertain));
    assert_eq!(n1.client.pending_faults(), 0);
    keep_lease(&n1);
    // The source's bound passes, and its abort finds the commit.
    clock.arm(0);
    eventually(async || n0.client.claim_of(graph(&id)).await.unwrap().is_none()).await;
    assert!(clock.disarm(), "the source's clock jumped");
    // The claim is released; the copy stays quarantined until the
    // destination claims the graph.
    assert!(quarantined(&n0, &id));
    // The destination reads the commit, and takes the graph over.
    move_
        .this
        .commit(&mut move_.mv, move_.position)
        .await
        .unwrap();
    assert_eq!(
        move_.this.take_over(&mut move_.mv).await.unwrap(),
        Epoch::new(2)
    );
    assert!(connected(&n1, &id).await);
    // Then the source deletes its copy.
    eventually(async || !kept(&n0, &id)).await;
    assert!(!quarantined(&n0, &id));
}

#[tokio::test]
async fn a_restarted_node_recovers_its_moves_by_itself() {
    let plane = MemoryControlPlane::new();
    let n0 = node_built(&plane, "n0", patient_source()).await;
    let background = || Build {
        background: true,
        ..Build::default()
    };
    let mut n1 = Process::start(&plane, "n1", background).await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 0).await;
    run_until(n1.node(), &id, Step::Committed).await;
    n1.crash().await;
    n1.restart().await;
    // The background task installs the committed copy and claims it, then
    // clears the record and forgets the intent: the graph is served before
    // the intent file goes, so wait for both.
    eventually(async || {
        connected(n1.node(), &id).await && !intent_file(&root(n1.node()), &id).exists()
    })
    .await;
}

#[tokio::test]
async fn an_installation_starts_over_after_an_earlier_attempt() {
    let plane = MemoryControlPlane::new();
    let n0 = node_built(&plane, "n0", patient_source()).await;
    let n1 = node(&plane, "n1").await;
    keep_lease(&n1);
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 0).await;
    // An earlier attempt linked the copy's files, and failed to publish.
    run_until(&n1, &id, Step::Installing).await;
    let (graphs, root) = (Graphs::new(&n1.config), root(&n1));
    let this = prepared(&n1, &graphs, &id, &root).await;
    let n1_id = ClusterNodeId::new("n1").unwrap();
    let mut mv = DestinationMove::recover(&n1.client, graph(&id), &n1_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(this.take_over(&mut mv).await.unwrap(), Epoch::new(2));
    assert!(connected(&n1, &id).await);
}

/// Moves `source_managed` graph `id` from n0 to the node of `n1` until it
/// is committed; with `linked`, also links the copy's snapshot into the
/// graph's directory, as the installation does before it publishes the
/// graph.
async fn commit_image(n1: &Node, id: &str, linked: bool) {
    let (graphs, root) = (Graphs::new(&n1.config), root(n1));
    let this = prepared(n1, &graphs, id, &root).await;
    assert_eq!(this.kind, Kind::Image);
    this.record_intent().unwrap();
    let (mut mv, request) = begin(n1, id).await;
    let peer = Arc::new(
        HttpPeer::new(
            &crate::internal::InternalClient::plain(),
            &internal_url(n1).await,
            request,
        )
        .unwrap(),
    );
    this.copy_image(&mut mv, peer).await.unwrap();
    if linked {
        let snapshots = this
            .copy_dir()
            .join(knotrel_storage::transfer::SNAPSHOTS_DIR);
        link_files(&snapshots, &data_layout(n1).graph(&this.id).snapshots).unwrap();
    }
}

#[tokio::test]
async fn a_committed_image_move_is_installed_after_a_destination_crash() {
    let plane = MemoryControlPlane::new();
    // The image is copied and published after the cutover: under a short
    // bound a slow runner lets the source abort the move before the commit.
    let n0 = node_built(&plane, "n0", patient_source()).await;
    let mut n1 = Process::start(&plane, "n1", destination).await;
    for linked in [false, true] {
        let id = fed(&n0, 1).await;
        let before = stats(&n0, &id).await;
        commit_image(n1.node(), &id, linked).await;
        n1.crash().await;
        n1.restart().await;
        recover(&n1).await;

        let n1 = n1.node();
        let root = root(n1);
        assert!(!copy_dir(&root, &id).exists(), "linked: {linked}");
        assert!(!intent_file(&root, &id).exists(), "linked: {linked}");
        assert!(n1.client.migration(graph(&id)).await.unwrap().is_none());
        let entry = n1.client.graph(graph(&id)).await.unwrap().unwrap().value;
        assert_eq!(entry.owner, ClusterNodeId::new("n1").unwrap());
        assert_eq!(entry.epoch, Epoch::new(2));
        // The graph continues from the snapshot taken at the cutover.
        let after = stats(n1, &id).await;
        for field in [
            "generation",
            "source_position",
            "applied_delivery_sequence",
            "edge_count",
        ] {
            assert_eq!(
                after.body[field], before.body[field],
                "{field}: {}",
                after.body
            );
        }
        assert_eq!(after.version, before.version);
        assert_ne!(after.body["sync_status"], "ready", "{}", after.body);
        // Its feeder resumes on the new owner, and the barrier makes it
        // ready.
        let feeder = Feeder::on(n1, &id).await;
        assert_eq!(feeder.session().await.status, StatusCode::OK);
        let resumed = feeder.event(2).await;
        assert_eq!(resumed.status, StatusCode::OK, "{}", resumed.body);
        let barrier = feeder.barrier(2).await;
        assert_eq!(barrier.body["result"], "synchronized", "{}", barrier.body);
        assert_eq!(stats(n1, &id).await.body["sync_status"], "ready");
    }
}
