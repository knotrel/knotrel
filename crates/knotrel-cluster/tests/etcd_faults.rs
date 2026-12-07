//! Fault injection against a real etcd (#161): the migration coordinator
//! of ADR 0028 on the etcd control plane, with a lease lost before or after
//! the cutover position P, an abort racing a commit from another node, a
//! cutover bound passing while the source cannot reach etcd, and late
//! messages of an older epoch.
//!
//! The full set runs on the in-memory control plane with a controllable
//! clock (`tests/migration.rs` and the server's fault tests); this smaller
//! set checks that etcd's guarded transactions and leases give the same
//! outcomes. A lease expiry is a revocation here, which etcd applies the
//! same way: the lease's keys go in one revision. The coordinator's clock
//! is the `Instant` the test passes in.
//!
//! These tests run only when `KNOTREL_TEST_ETCD_ENDPOINTS` (comma-separated
//! `https://` URLs), `KNOTREL_TEST_ETCD_CA`, `KNOTREL_TEST_ETCD_CERT` and
//! `KNOTREL_TEST_ETCD_KEY` are set; otherwise each test returns at once.
//! With `KNOTREL_TEST_ETCD_REQUIRED=1` a missing setting fails instead.
//! `scripts/start-test-etcd.sh` starts such an etcd.

mod support;

use std::time::{Duration, Instant};

use knotrel_cluster::{
    ClusterNodeId, ControlPlane, ControlPlaneError, CutoverBound, CutoverPosition, DestinationMove,
    DestinationStatus, Epoch, GraphId, MigrationObserver, MigrationState, Observed, SourceMove,
    SourceStatus, TakeOver, TransferRequest, WriteGate,
};
use support::etcd::{Etcd, EtcdNode};

/// The test's etcd under prefix `faults-{name}`, or `None`.
fn etcd(name: &str) -> Option<Etcd> {
    Etcd::new(&format!("faults-{name}"))
}

/// Lease time-to-live of the nodes: long enough that no lease expires by
/// itself during a test.
const TTL: u64 = 60;
const P: CutoverPosition = CutoverPosition(1_000);

fn bound() -> CutoverBound {
    CutoverBound::default()
}

fn graph(name: &str) -> GraphId {
    GraphId::new(name).unwrap()
}

/// A source n0 owning `g` at epoch 1, a destination n1 that opened the
/// move, and the source's side of it, suspended at `now`.
struct Move {
    n0: EtcdNode,
    n1: EtcdNode,
    graph: GraphId,
    dest: DestinationMove,
    source: SourceMove,
    now: Instant,
}

impl Move {
    async fn open(etcd: &Etcd) -> Self {
        let n0 = EtcdNode::join(etcd, "n0", TTL).await;
        let n1 = EtcdNode::join(etcd, "n1", TTL).await;
        let graph = graph("g_moving");
        n0.create(&graph).await;
        let dest = DestinationMove::begin(&n1.cp, graph.clone(), n0.id.clone(), n1.id.clone())
            .await
            .unwrap();
        let now = Instant::now();
        let source = SourceMove::suspend(dest.record().clone(), &n0.id, bound(), now).unwrap();
        Self {
            n0,
            n1,
            graph,
            dest,
            source,
            now,
        }
    }

    /// The source records P; the destination reads it.
    async fn cut_over(&mut self) {
        assert_eq!(
            self.source
                .enter_cutover(&self.n0.cp, P, self.now)
                .await
                .unwrap(),
            SourceStatus::Cutover { position: P }
        );
        assert_eq!(
            self.dest.observe(&self.n1.cp).await.unwrap(),
            DestinationStatus::Cutover { position: P }
        );
    }

    /// The instant just after the cutover bound.
    fn past_the_bound(&self) -> Instant {
        self.now + Duration::from_millis(bound().as_millis() + 1)
    }

    /// The graph's owner and epoch in the catalog.
    async fn owner(&self) -> (ClusterNodeId, Epoch) {
        let entry = self.n1.cp.graph(self.graph.clone()).await.unwrap().unwrap();
        (entry.value.owner, entry.value.epoch)
    }

    /// The node holding the graph's claim, and its epoch.
    async fn claim(&self) -> Option<(ClusterNodeId, Epoch)> {
        let claim = self.n1.cp.claim_of(self.graph.clone()).await.unwrap();
        claim.map(|claim| (claim.value.owner, claim.value.epoch))
    }

    /// The destination claims e + 1 once the source's claim is gone.
    async fn take_over(&mut self) -> Epoch {
        let TakeOver::Ready(ticket) = self
            .dest
            .prepare_claim(&self.n1.cp, self.n1.lease)
            .await
            .unwrap()
        else {
            panic!("the source's claim should be gone");
        };
        let DestinationStatus::Owner { epoch } =
            self.dest.claim(&self.n1.cp, ticket).await.unwrap()
        else {
            panic!("the destination should own the graph");
        };
        epoch
    }
}

#[tokio::test]
async fn a_move_hands_over_and_late_messages_of_the_old_epoch_are_refused() {
    let Some(etcd) = etcd("late") else { return };
    let mut mv = Move::open(&etcd).await;
    let token = mv.dest.token().unwrap().expose_hex();
    mv.cut_over().await;
    assert_eq!(
        mv.dest.commit(&mv.n1.cp, P).await.unwrap(),
        DestinationStatus::Committed
    );
    let now = mv.now;
    assert_eq!(
        mv.source.reconcile(&mv.n0.cp, now).await.unwrap(),
        SourceStatus::HandedOver
    );
    assert_eq!(
        mv.source.release(&mv.n0.cp).await.unwrap(),
        SourceStatus::Released
    );
    assert_eq!(mv.take_over().await, Epoch::new(2));

    // Late messages of epoch 1 change nothing: a release, a claim, a
    // transfer request of the ended move, and a second cutover.
    let late_release = mv
        .n0
        .cp
        .release(mv.graph.clone(), mv.n0.id.clone(), Epoch::new(1));
    assert!(late_release.await.is_err());
    assert!(
        mv.n0
            .cp
            .claim(mv.n0.claim_request(&mv.graph, 1))
            .await
            .is_err()
    );
    assert!(
        mv.n0
            .cp
            .claim(mv.n0.claim_request(&mv.graph, 0))
            .await
            .is_err()
    );
    let late_transfer = mv.n0.cp.verify_transfer(TransferRequest {
        graph: mv.graph.clone(),
        epoch: Epoch::new(1),
        destination: mv.n1.id.clone(),
        token,
    });
    assert!(late_transfer.await.is_err());
    let record = mv.dest.record().clone();
    let revision = record.revision;
    let late_cutover = mv.n0.cp.enter_cutover(mv.graph.clone(), revision, P);
    assert!(late_cutover.await.is_err());
    assert_eq!(mv.claim().await, Some((mv.n1.id.clone(), Epoch::new(2))));
    assert_eq!(mv.owner().await, (mv.n1.id.clone(), Epoch::new(2)));
}

#[tokio::test]
async fn an_abort_racing_a_commit_from_another_node_has_one_outcome() {
    let mut outcomes = std::collections::BTreeSet::new();
    for round in 0..8 {
        // Each round under a prefix of its own.
        let name = format!("race-{round}");
        let Some(etcd) = etcd(&name) else { return };
        let mut mv = Move::open(&etcd).await;
        mv.cut_over().await;
        // The source's bound passed: it aborts while the destination
        // commits, each on its own connection.
        let late = mv.past_the_bound();
        let (abort, commit) = tokio::join!(
            mv.source.reconcile(&mv.n0.cp, late),
            mv.dest.commit(&mv.n1.cp, P)
        );
        let (abort, commit) = (abort.unwrap(), commit.unwrap());
        // Each party learns the outcome the record holds.
        let record = mv.n1.cp.migration(mv.graph.clone()).await.unwrap().unwrap();
        let committed = matches!(record.value.state, MigrationState::Committed { .. });
        let dest = mv.dest.observe(&mv.n1.cp).await.unwrap();
        let source = mv.source.reconcile(&mv.n0.cp, late).await.unwrap();
        if committed {
            assert_eq!(dest, DestinationStatus::Committed, "{round}: {commit:?}");
            assert_eq!(source, SourceStatus::HandedOver, "{round}: {abort:?}");
            mv.source.release(&mv.n0.cp).await.unwrap();
            assert_eq!(mv.take_over().await, Epoch::new(2));
        } else {
            assert_eq!(record.value.state, MigrationState::Aborted);
            assert_eq!(dest, DestinationStatus::Aborted, "{round}: {commit:?}");
            assert_eq!(source, SourceStatus::Resumed, "{round}: {abort:?}");
            assert_eq!(mv.source.gate(late), WriteGate::Open);
            assert_eq!(mv.claim().await, Some((mv.n0.id.clone(), Epoch::new(1))));
        }
        outcomes.insert(committed);
        assert!(!(mv.source.gate(late) == WriteGate::Open && mv.dest.gate() == WriteGate::Open));
        for node in [&mv.n0, &mv.n1] {
            node.cp.revoke_lease(node.lease).await.unwrap();
        }
    }
    assert!(!outcomes.is_empty());
}

#[tokio::test]
async fn a_source_lease_lost_after_p_lets_the_destination_commit_and_claim() {
    let Some(etcd) = etcd("after-p") else { return };
    let mut mv = Move::open(&etcd).await;
    mv.cut_over().await;
    // The source's lease ends after P: its claim goes with it, and it
    // never releases.
    mv.n0.cp.revoke_lease(mv.n0.lease).await.unwrap();
    assert_eq!(mv.claim().await, None);
    assert_eq!(
        mv.dest.commit(&mv.n1.cp, P).await.unwrap(),
        DestinationStatus::Committed
    );
    assert_eq!(mv.take_over().await, Epoch::new(2));

    // The source comes back with a new lease: it learns the commit, and
    // cannot claim the graph at its old epoch.
    mv.n0.rejoin(TTL).await;
    let recovered = SourceMove::recover(&mv.n0.cp, mv.graph.clone(), &mv.n0.id, bound(), mv.now)
        .await
        .unwrap();
    if let Some(mut source) = recovered {
        let status = source.reconcile(&mv.n0.cp, mv.now).await.unwrap();
        assert!(
            matches!(status, SourceStatus::HandedOver | SourceStatus::Lost),
            "{status:?}"
        );
        assert_ne!(source.gate(mv.now), WriteGate::Open);
    }
    assert!(
        mv.n0
            .cp
            .claim(mv.n0.claim_request(&mv.graph, 1))
            .await
            .is_err()
    );
    assert_eq!(mv.claim().await, Some((mv.n1.id.clone(), Epoch::new(2))));
}

#[tokio::test]
async fn a_source_lease_lost_before_p_ends_the_move_without_the_destination() {
    let Some(etcd) = etcd("before-p") else { return };
    let mut mv = Move::open(&etcd).await;
    // The source's lease ends while the destination copies: it cannot
    // record P without its claim.
    mv.n0.cp.revoke_lease(mv.n0.lease).await.unwrap();
    let now = mv.now;
    let cutover = mv.source.enter_cutover(&mv.n0.cp, P, now).await;
    assert!(
        matches!(
            cutover,
            Err(ControlPlaneError::Conflict(_)) | Ok(SourceStatus::Lost)
        ),
        "{cutover:?}"
    );
    assert_ne!(mv.source.gate(now), WriteGate::Open);
    // Without P the destination cannot commit; it aborts.
    assert!(mv.dest.commit(&mv.n1.cp, P).await.is_err());
    assert_eq!(
        mv.dest.abort(&mv.n1.cp).await.unwrap(),
        DestinationStatus::Aborted
    );
    // The source joins again and claims the next epoch.
    mv.n0.rejoin(TTL).await;
    let claim = mv.n0.cp.claim(mv.n0.claim_request(&mv.graph, 1)).await;
    assert_eq!(claim.unwrap().value.epoch, Epoch::new(2));
    assert_eq!(mv.owner().await, (mv.n0.id.clone(), Epoch::new(2)));
}

#[tokio::test]
async fn a_bound_passing_while_etcd_is_unreachable_keeps_the_source_suspended() {
    let Some(etcd) = etcd("cut-off") else { return };
    let mut mv = Move::open(&etcd).await;
    mv.cut_over().await;
    let cut_off = etcd.unreachable();
    let late = mv.past_the_bound();
    // The source cannot reach etcd once its bound passed: it does not
    // know whether the destination committed, so it admits no writes.
    let suspended = WriteGate::Moving {
        retry_after: Duration::from_secs(1),
        reads: true,
    };
    let much_later = late + Duration::from_secs(600);
    for now in [late, much_later] {
        assert_eq!(
            mv.source.reconcile(&cut_off, now).await.unwrap(),
            SourceStatus::Uncertain
        );
        assert_eq!(mv.source.gate(now), suspended);
    }
    // Nobody takes the graph meanwhile: the source's claim stands, and the
    // destination has no commit to claim with.
    assert_eq!(mv.claim().await, Some((mv.n0.id.clone(), Epoch::new(1))));
    assert!(mv.dest.prepare_claim(&mv.n1.cp, mv.n1.lease).await.is_err());
    let mut observer = MigrationObserver::new(ClusterNodeId::new("n2").unwrap(), bound());
    let seen = observer.reconcile(&cut_off, &mv.graph, much_later).await;
    assert!(matches!(seen, Ok(Observed::Uncertain)), "{seen:?}");

    // Reachable again, the source aborts and resumes; the destination
    // learns the abort.
    assert_eq!(
        mv.source.reconcile(&mv.n0.cp, much_later).await.unwrap(),
        SourceStatus::Resumed
    );
    assert_eq!(mv.source.gate(much_later), WriteGate::Open);
    assert_eq!(
        mv.dest.observe(&mv.n1.cp).await.unwrap(),
        DestinationStatus::Aborted
    );
    assert!(mv.dest.commit(&mv.n1.cp, P).await.is_err());
    assert_eq!(mv.owner().await, (mv.n0.id.clone(), Epoch::new(1)));
}
