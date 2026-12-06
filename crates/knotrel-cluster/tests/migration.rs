//! The migration coordinator of ADR 0028 on the in-memory control plane,
//! with a controllable clock: the complete move, the cutover bound, an
//! abort racing a commit, unknown outcomes, an unreachable control plane,
//! and a crash of the source or the destination at every step.
//!
//! Every test checks the handover invariant of ADR 0026: at no point do two
//! nodes have a gate that admits writes, and the graph is never assigned to
//! the destination unless a commit succeeded.

mod support;

use std::time::Duration;

use knotrel_cluster::{
    ClusterNodeId, CutoverBound, CutoverPosition, DestinationMove, DestinationStatus, Epoch, Fault,
    MigrationObserver, MigrationState, Observed, SourceMove, SourceStatus, TakeOver, WriteGate,
};
use support::{Harness, TTL, ready};

const SOURCE: usize = 0;
const DEST: usize = 1;
const OTHER: usize = 2;
const P: CutoverPosition = CutoverPosition(1_000);

fn bound() -> CutoverBound {
    CutoverBound::default()
}

fn id(h: &Harness, index: usize) -> ClusterNodeId {
    h.node(index).id.clone()
}

/// The destination opens the move; the source suspends writes at once.
fn open_and_suspend(h: &Harness) -> (DestinationMove, SourceMove) {
    let dest = ready(DestinationMove::begin(
        h.cp(DEST),
        h.graph.clone(),
        id(h, SOURCE),
        id(h, DEST),
    ))
    .unwrap();
    assert_eq!(dest.status(), DestinationStatus::Copying);
    assert!(dest.token().is_some());
    let source =
        SourceMove::suspend(dest.record().clone(), &id(h, SOURCE), bound(), h.now()).unwrap();
    assert_eq!(source.status(), SourceStatus::Draining);
    (dest, source)
}

/// Opens, suspends and records P.
fn into_cutover(h: &Harness) -> (DestinationMove, SourceMove) {
    let (mut dest, mut source) = open_and_suspend(h);
    assert_eq!(
        ready(source.enter_cutover(h.cp(SOURCE), P, h.now())).unwrap(),
        SourceStatus::Cutover { position: P }
    );
    assert_eq!(
        ready(dest.observe(h.cp(DEST))).unwrap(),
        DestinationStatus::Cutover { position: P }
    );
    (dest, source)
}

fn admits_writes(gate: WriteGate) -> bool {
    gate == WriteGate::Open
}

/// The handover invariant on the gates: at most one party admits writes.
fn assert_single_writer(h: &Harness, source: &SourceMove, dest: &DestinationMove) {
    assert!(
        !(admits_writes(source.gate(h.now())) && admits_writes(dest.gate())),
        "both parties admit writes: {:?} / {:?}",
        source.status(),
        dest.status()
    );
}

fn assert_owner(h: &Harness, index: usize, epoch: u64) {
    let entry = h.entry().value;
    assert_eq!(entry.owner, id(h, index));
    assert_eq!(entry.epoch, Epoch::new(epoch));
}

/// The destination takes over once the source released its claim.
fn take_over(h: &Harness, dest: &mut DestinationMove) -> Epoch {
    let TakeOver::Ready(ticket) =
        ready(dest.prepare_claim(h.cp(DEST), h.node(DEST).lease)).unwrap()
    else {
        panic!("the source's claim should be gone");
    };
    let epoch = ticket.epoch();
    assert_eq!(epoch, Epoch::new(2));
    assert_eq!(
        ready(dest.claim(h.cp(DEST), ticket)).unwrap(),
        DestinationStatus::Owner { epoch }
    );
    epoch
}

// ----- The planned path --------------------------------------------------------

#[test]
fn a_committed_move_hands_over_at_a_new_epoch() {
    let mut h = Harness::new(3);
    let (mut dest, mut source) = open_and_suspend(&h);
    // Copying: the source still serves reads, refuses writes for the bound.
    assert_eq!(
        source.gate(h.now()),
        WriteGate::Moving {
            retry_after: Duration::from_secs(5),
            reads: true
        }
    );
    assert_eq!(dest.gate(), WriteGate::NotOwner);

    h.advance(Duration::from_millis(1_200));
    assert_eq!(
        ready(source.enter_cutover(h.cp(SOURCE), P, h.now())).unwrap(),
        SourceStatus::Cutover { position: P }
    );
    assert_eq!(
        source.gate(h.now()),
        WriteGate::Moving {
            retry_after: Duration::from_millis(3_800),
            reads: true
        }
    );
    // A claim is refused while the record is in cutover, whoever asks.
    assert!(h.reclaim(SOURCE).is_err());

    assert_eq!(
        ready(dest.observe(h.cp(DEST))).unwrap(),
        DestinationStatus::Cutover { position: P }
    );
    // A copy published at another position cannot commit.
    assert!(ready(dest.commit(h.cp(DEST), CutoverPosition(999))).is_err());
    assert_eq!(
        ready(dest.commit(h.cp(DEST), P)).unwrap(),
        DestinationStatus::Committed
    );
    assert_owner(&h, DEST, 1);
    assert!(matches!(
        dest.gate(),
        WriteGate::Moving { reads: false, .. }
    ));
    assert_single_writer(&h, &source, &dest);

    // The destination waits for the source's claim.
    assert!(matches!(
        ready(dest.prepare_claim(h.cp(DEST), h.node(DEST).lease)).unwrap(),
        TakeOver::WaitingForRelease { epoch, .. } if epoch == Epoch::new(1)
    ));
    h.advance(Duration::from_millis(100));
    assert_eq!(
        ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap(),
        SourceStatus::HandedOver
    );
    assert_eq!(source.gate(h.now()), WriteGate::NotOwner);
    assert_eq!(
        ready(source.release(h.cp(SOURCE))).unwrap(),
        SourceStatus::Released
    );
    assert_eq!(take_over(&h, &mut dest), Epoch::new(2));
    assert_owner(&h, DEST, 2);
    assert_eq!(h.claim().unwrap().owner, id(&h, DEST));
    assert_eq!(dest.gate(), WriteGate::Open);
    assert_single_writer(&h, &source, &dest);

    ready(dest.clear(h.cp(DEST))).unwrap();
    assert!(h.record().is_none());
    // A released source stays released.
    assert_eq!(
        ready(source.release(h.cp(SOURCE))).unwrap(),
        SourceStatus::Released
    );
}

#[test]
fn the_destination_claims_after_the_source_lease_expires_without_a_release() {
    let mut h = Harness::new(2);
    let (mut dest, _source) = into_cutover(&h);
    assert_eq!(
        ready(dest.commit(h.cp(DEST), P)).unwrap(),
        DestinationStatus::Committed
    );
    // The source crashes before reading the commit: its claim lasts until
    // its lease expires, and only then may the destination claim.
    h.crash(SOURCE);
    h.advance(TTL / 2);
    assert!(matches!(
        ready(dest.prepare_claim(h.cp(DEST), h.node(DEST).lease)).unwrap(),
        TakeOver::WaitingForRelease { .. }
    ));
    h.advance(TTL / 2 + Duration::from_secs(1));
    assert_eq!(take_over(&h, &mut dest), Epoch::new(2));

    // The restarted source finds the commit: it hands over, its copy is
    // quarantined, and it cannot claim again.
    h.restart(SOURCE);
    let source = ready(SourceMove::recover(
        h.cp(SOURCE),
        h.graph.clone(),
        &id(&h, SOURCE),
        bound(),
        h.now(),
    ))
    .unwrap()
    .unwrap();
    assert_eq!(source.status(), SourceStatus::HandedOver);
    assert!(h.reclaim(SOURCE).is_err());
}

#[test]
fn the_source_resumes_when_the_destination_aborts_before_the_cutover() {
    let mut h = Harness::new(2);
    let (mut dest, mut source) = open_and_suspend(&h);
    assert_eq!(
        ready(dest.abort(h.cp(DEST))).unwrap(),
        DestinationStatus::Aborted
    );
    h.advance(Duration::from_millis(10));
    // Recording P now fails on the aborted record, and the source resumes.
    assert_eq!(
        ready(source.enter_cutover(h.cp(SOURCE), P, h.now())).unwrap(),
        SourceStatus::Resumed
    );
    assert_eq!(source.gate(h.now()), WriteGate::Open);
    assert_owner(&h, SOURCE, 1);
    ready(dest.clear(h.cp(DEST))).unwrap();
    assert!(h.record().is_none());
}

#[test]
fn a_cleared_abort_is_resolved_from_the_catalog() {
    let mut h = Harness::new(2);
    let (mut dest, mut source) = into_cutover(&h);
    assert_eq!(
        ready(dest.abort(h.cp(DEST))).unwrap(),
        DestinationStatus::Aborted
    );
    ready(dest.clear(h.cp(DEST))).unwrap();
    // The source never saw `aborted`; the catalog still names it at epoch 1.
    h.advance(Duration::from_millis(10));
    assert_eq!(
        ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap(),
        SourceStatus::Resumed
    );
}

#[test]
fn a_newer_migration_does_not_confuse_the_source() {
    let mut h = Harness::new(3);
    let (mut dest, mut source) = open_and_suspend(&h);
    ready(dest.abort(h.cp(DEST))).unwrap();
    ready(dest.clear(h.cp(DEST))).unwrap();
    // The same destination opens a new move at the same epoch.
    let again = ready(DestinationMove::begin(
        h.cp(DEST),
        h.graph.clone(),
        id(&h, SOURCE),
        id(&h, DEST),
    ))
    .unwrap();
    h.advance(Duration::from_millis(10));
    // The old move resolves as aborted; the new record is untouched.
    assert_eq!(
        ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap(),
        SourceStatus::Resumed
    );
    let record = h.record().unwrap();
    assert_eq!(record.revision, again.record().revision);
    assert_eq!(record.value.state, MigrationState::Copying);
}

// ----- The bound --------------------------------------------------------------

#[test]
fn the_source_aborts_once_the_bound_passed_and_resumes() {
    let mut h = Harness::new(2);
    let (mut dest, mut source) = into_cutover(&h);
    h.advance(Duration::from_millis(4_999));
    assert_eq!(
        ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap(),
        SourceStatus::Cutover { position: P }
    );
    assert_eq!(
        source.gate(h.now()),
        WriteGate::Moving {
            retry_after: Duration::from_secs(1),
            reads: true
        }
    );
    h.advance(Duration::from_millis(1));
    assert_eq!(source.deadline(), h.now());
    assert_eq!(
        ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap(),
        SourceStatus::Resumed
    );
    assert_eq!(source.gate(h.now()), WriteGate::Open);
    assert_owner(&h, SOURCE, 1);
    // The late commit loses.
    assert_eq!(
        ready(dest.commit(h.cp(DEST), P)).unwrap(),
        DestinationStatus::Aborted
    );
    assert_single_writer(&h, &source, &dest);
}

#[test]
fn a_long_drain_gives_up_without_recording_p() {
    let mut h = Harness::new(2);
    let (mut dest, mut source) = open_and_suspend(&h);
    h.advance(Duration::from_secs(5));
    // The bound passed before the admitted writes finished: P is not
    // recorded, the record is aborted and writes resume.
    assert_eq!(
        ready(source.enter_cutover(h.cp(SOURCE), P, h.now())).unwrap(),
        SourceStatus::Resumed
    );
    assert_eq!(h.record().unwrap().value.state, MigrationState::Aborted);
    assert_eq!(
        ready(dest.observe(h.cp(DEST))).unwrap(),
        DestinationStatus::Aborted
    );
}

#[test]
fn an_expired_bound_with_an_unreachable_control_plane_keeps_writes_suspended() {
    let mut h = Harness::new(3);
    let (_dest, mut source) = into_cutover(&h);
    let mut observer = MigrationObserver::new(id(&h, OTHER), bound());
    assert!(matches!(
        ready(observer.reconcile(h.cp(OTHER), &h.graph, h.now())).unwrap(),
        Observed::Cutover { .. }
    ));

    h.cp(SOURCE).set_reachable(false);
    h.cp(OTHER).set_reachable(false);
    // Before the bound, the cutover simply goes on.
    h.advance(Duration::from_secs(3));
    assert_eq!(
        ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap(),
        SourceStatus::Cutover { position: P }
    );
    for _ in 0..3 {
        h.advance(Duration::from_secs(3));
        assert_eq!(
            ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap(),
            SourceStatus::Uncertain
        );
        assert_eq!(
            source.gate(h.now()),
            WriteGate::Moving {
                retry_after: Duration::from_secs(1),
                reads: true
            }
        );
        assert_eq!(
            ready(observer.reconcile(h.cp(OTHER), &h.graph, h.now())).unwrap(),
            Observed::Uncertain
        );
        // The expiry alone assigns the graph to nobody.
        assert_owner(&h, SOURCE, 1);
        assert_eq!(
            h.record().unwrap().value.state,
            MigrationState::Cutover { position: P }
        );
    }
    // The source's lease lapsed while it was cut off (it could not renew),
    // so its claim is gone; nobody else claimed.
    assert!(h.claim().is_none());
    assert!(h.reclaim(DEST).is_err());

    // Reconnected, the source aborts and the record settles.
    h.cp(SOURCE).set_reachable(true);
    assert_eq!(
        ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap(),
        SourceStatus::Resumed
    );
    assert_owner(&h, SOURCE, 1);
}

#[test]
fn an_undelivered_cutover_resumes_after_the_bound_without_the_control_plane() {
    let mut h = Harness::new(2);
    let (mut dest, mut source) = open_and_suspend(&h);
    h.cp(SOURCE).inject(Fault::Unavailable);
    assert_eq!(
        ready(source.enter_cutover(h.cp(SOURCE), P, h.now())).unwrap(),
        SourceStatus::Draining
    );
    h.cp(SOURCE).set_reachable(false);
    h.advance(Duration::from_secs(2));
    assert_eq!(
        ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap(),
        SourceStatus::Draining
    );
    h.advance(Duration::from_secs(3));
    // P was never recorded, so no commit is possible: writes resume even
    // though the record could not be aborted.
    assert_eq!(
        ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap(),
        SourceStatus::Resumed
    );
    assert_eq!(h.record().unwrap().value.state, MigrationState::Copying);
    assert_eq!(
        ready(dest.observe(h.cp(DEST))).unwrap(),
        DestinationStatus::Copying
    );
    assert!(ready(dest.commit(h.cp(DEST), P)).is_err());
}

#[test]
fn the_destination_may_retry_an_undelivered_cutover_before_the_bound() {
    let h = Harness::new(2);
    let (_dest, mut source) = open_and_suspend(&h);
    h.cp(SOURCE).inject(Fault::Unavailable);
    assert_eq!(
        ready(source.enter_cutover(h.cp(SOURCE), P, h.now())).unwrap(),
        SourceStatus::Draining
    );
    assert_eq!(
        ready(source.enter_cutover(h.cp(SOURCE), P, h.now())).unwrap(),
        SourceStatus::Cutover { position: P }
    );
    // Once recorded, P is not recorded again.
    assert!(ready(source.enter_cutover(h.cp(SOURCE), P, h.now())).is_err());
}

#[test]
fn an_observer_aborts_only_after_its_own_bound() {
    let mut h = Harness::new(3);
    let (mut dest, mut source) = open_and_suspend(&h);
    let mut observer = MigrationObserver::new(id(&h, OTHER), bound());
    // Copying: a third node never aborts.
    assert!(matches!(
        ready(observer.reconcile(h.cp(OTHER), &h.graph, h.now())).unwrap(),
        Observed::Copying(_)
    ));
    ready(source.enter_cutover(h.cp(SOURCE), P, h.now())).unwrap();
    h.advance(Duration::from_secs(2));
    // First seen in cutover now: its bound runs from here.
    let Observed::Cutover { abort_after, .. } =
        ready(observer.reconcile(h.cp(OTHER), &h.graph, h.now())).unwrap()
    else {
        panic!("expected cutover")
    };
    assert_eq!(abort_after, h.now() + Duration::from_secs(5));
    h.advance(Duration::from_secs(4));
    assert!(matches!(
        ready(observer.reconcile(h.cp(OTHER), &h.graph, h.now())).unwrap(),
        Observed::Cutover { .. }
    ));
    h.advance(Duration::from_secs(1));
    assert!(matches!(
        ready(observer.reconcile(h.cp(OTHER), &h.graph, h.now())).unwrap(),
        Observed::Aborted(_)
    ));
    assert_eq!(
        ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap(),
        SourceStatus::Resumed
    );
    assert_eq!(
        ready(dest.observe(h.cp(DEST))).unwrap(),
        DestinationStatus::Aborted
    );
}

// ----- An abort racing a commit -----------------------------------------------

#[test]
fn an_abort_after_a_commit_reports_the_commit() {
    let mut h = Harness::new(3);
    let (mut dest, mut source) = into_cutover(&h);
    let mut observer = MigrationObserver::new(id(&h, OTHER), bound());
    ready(observer.reconcile(h.cp(OTHER), &h.graph, h.now())).unwrap();
    // Everyone read the record at the same revision; the commit wins.
    assert_eq!(
        ready(dest.commit(h.cp(DEST), P)).unwrap(),
        DestinationStatus::Committed
    );
    h.advance(Duration::from_secs(5));
    assert!(matches!(
        ready(observer.reconcile(h.cp(OTHER), &h.graph, h.now())).unwrap(),
        Observed::Committed(_)
    ));
    assert_eq!(
        ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap(),
        SourceStatus::HandedOver
    );
    assert_owner(&h, DEST, 1);
}

#[test]
fn a_commit_after_an_abort_is_refused() {
    let mut h = Harness::new(3);
    let (mut dest, mut source) = into_cutover(&h);
    let mut observer = MigrationObserver::new(id(&h, OTHER), bound());
    ready(observer.reconcile(h.cp(OTHER), &h.graph, h.now())).unwrap();
    h.advance(Duration::from_secs(5));
    // The observer's abort lands first; the destination's commit, sent at
    // the revision it read, loses.
    assert!(matches!(
        ready(observer.reconcile(h.cp(OTHER), &h.graph, h.now())).unwrap(),
        Observed::Aborted(_)
    ));
    assert_eq!(
        ready(dest.commit(h.cp(DEST), P)).unwrap(),
        DestinationStatus::Aborted
    );
    assert_eq!(
        ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap(),
        SourceStatus::Resumed
    );
    assert_owner(&h, SOURCE, 1);
    assert_single_writer(&h, &source, &dest);
}

#[test]
fn a_destination_abort_after_its_lost_commit_learns_the_commit() {
    let h = Harness::new(2);
    let (mut dest, _source) = into_cutover(&h);
    h.cp(DEST).inject(Fault::LostAnswer);
    assert_eq!(
        ready(dest.commit(h.cp(DEST), P)).unwrap(),
        DestinationStatus::Uncertain
    );
    assert!(matches!(
        dest.gate(),
        WriteGate::Moving { reads: false, .. }
    ));
    // Giving up is not possible once the commit applied.
    assert_eq!(
        ready(dest.abort(h.cp(DEST))).unwrap(),
        DestinationStatus::Committed
    );
    assert!(ready(dest.abort(h.cp(DEST))).is_err());
}

// ----- Unknown outcomes ------------------------------------------------------

#[test]
fn a_lost_cutover_answer_keeps_writes_suspended_until_read() {
    let mut h = Harness::new(2);
    let (mut dest, mut source) = open_and_suspend(&h);
    h.cp(SOURCE).inject(Fault::LostAnswer);
    assert_eq!(
        ready(source.enter_cutover(h.cp(SOURCE), P, h.now())).unwrap(),
        SourceStatus::Uncertain
    );
    assert!(matches!(source.gate(h.now()), WriteGate::Moving { .. }));
    h.advance(Duration::from_millis(10));
    assert_eq!(
        ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap(),
        SourceStatus::Cutover { position: P }
    );
    assert_eq!(
        ready(dest.observe(h.cp(DEST))).unwrap(),
        DestinationStatus::Cutover { position: P }
    );
    assert_eq!(
        ready(dest.commit(h.cp(DEST), P)).unwrap(),
        DestinationStatus::Committed
    );
}

#[test]
fn lost_commit_and_claim_answers_are_settled_by_reads() {
    let mut h = Harness::new(2);
    let (mut dest, mut source) = into_cutover(&h);
    h.cp(DEST).inject(Fault::LostAnswer);
    assert_eq!(
        ready(dest.commit(h.cp(DEST), P)).unwrap(),
        DestinationStatus::Uncertain
    );
    assert_eq!(
        ready(dest.observe(h.cp(DEST))).unwrap(),
        DestinationStatus::Committed
    );
    h.advance(Duration::from_millis(10));
    ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap();
    h.cp(SOURCE).inject(Fault::LostAnswer);
    assert_eq!(
        ready(source.release(h.cp(SOURCE))).unwrap(),
        SourceStatus::Released
    );

    let TakeOver::Ready(ticket) =
        ready(dest.prepare_claim(h.cp(DEST), h.node(DEST).lease)).unwrap()
    else {
        panic!("no claim should remain");
    };
    h.cp(DEST).inject(Fault::LostAnswer);
    assert_eq!(
        ready(dest.claim(h.cp(DEST), ticket)).unwrap(),
        DestinationStatus::Owner {
            epoch: Epoch::new(2)
        }
    );
    assert_owner(&h, DEST, 2);
}

#[test]
fn a_lost_begin_answer_is_settled_with_the_token() {
    let h = Harness::new(2);
    h.cp(DEST).inject(Fault::LostAnswer);
    let dest = ready(DestinationMove::begin(
        h.cp(DEST),
        h.graph.clone(),
        id(&h, SOURCE),
        id(&h, DEST),
    ))
    .unwrap();
    assert_eq!(dest.status(), DestinationStatus::Copying);
    assert_eq!(dest.record(), &h.record().unwrap());
}

#[test]
fn an_undelivered_commit_can_be_retried() {
    let h = Harness::new(2);
    let (mut dest, _source) = into_cutover(&h);
    h.cp(DEST).inject(Fault::Unavailable);
    assert_eq!(
        ready(dest.commit(h.cp(DEST), P)).unwrap(),
        DestinationStatus::Cutover { position: P }
    );
    assert_eq!(
        ready(dest.commit(h.cp(DEST), P)).unwrap(),
        DestinationStatus::Committed
    );
}

// ----- Crashes at every step -----------------------------------------------

#[test]
fn a_destination_crash_while_copying_aborts_on_restart() {
    let mut h = Harness::new(2);
    let (dest, _) = open_and_suspend(&h);
    drop(dest);
    h.restart(DEST);
    let dest = ready(DestinationMove::recover(
        h.cp(DEST),
        h.graph.clone(),
        &id(&h, DEST),
    ))
    .unwrap()
    .unwrap();
    assert_eq!(dest.status(), DestinationStatus::Aborted);
    assert!(dest.token().is_none());
    assert_owner(&h, SOURCE, 1);
}

#[test]
fn a_destination_crash_in_cutover_aborts_on_restart_and_the_source_resumes() {
    let mut h = Harness::new(2);
    let (dest, mut source) = into_cutover(&h);
    drop(dest);
    h.crash(DEST);
    h.advance(Duration::from_secs(1));
    let mut dest = ready(DestinationMove::recover(
        h.cp(DEST),
        h.graph.clone(),
        &id(&h, DEST),
    ))
    .unwrap()
    .unwrap();
    assert_eq!(dest.status(), DestinationStatus::Aborted);
    // Before its bound passed, the source learns the abort and resumes.
    assert_eq!(
        ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap(),
        SourceStatus::Resumed
    );
    ready(dest.clear(h.cp(DEST))).unwrap();
    assert_single_writer(&h, &source, &dest);
}

#[test]
fn a_destination_that_never_returns_is_aborted_after_the_bound() {
    let mut h = Harness::new(2);
    let (dest, mut source) = into_cutover(&h);
    drop(dest);
    h.crash(DEST);
    h.advance(Duration::from_secs(5));
    assert_eq!(
        ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap(),
        SourceStatus::Resumed
    );
    assert_owner(&h, SOURCE, 1);
}

#[test]
fn a_destination_crash_after_the_commit_takes_over_on_restart() {
    let mut h = Harness::new(2);
    let (mut dest, mut source) = into_cutover(&h);
    ready(dest.commit(h.cp(DEST), P)).unwrap();
    drop(dest);
    h.crash(DEST);
    h.advance(Duration::from_millis(10));
    ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap();
    ready(source.release(h.cp(SOURCE))).unwrap();
    h.restart(DEST);
    let mut dest = ready(DestinationMove::recover(
        h.cp(DEST),
        h.graph.clone(),
        &id(&h, DEST),
    ))
    .unwrap()
    .unwrap();
    assert_eq!(dest.status(), DestinationStatus::Committed);
    assert_eq!(take_over(&h, &mut dest), Epoch::new(2));
}

#[test]
fn a_source_crash_while_copying_aborts_on_restart() {
    let mut h = Harness::new(2);
    let mut dest = ready(DestinationMove::begin(
        h.cp(DEST),
        h.graph.clone(),
        id(&h, SOURCE),
        id(&h, DEST),
    ))
    .unwrap();
    h.restart(SOURCE);
    let source = ready(SourceMove::recover(
        h.cp(SOURCE),
        h.graph.clone(),
        &id(&h, SOURCE),
        bound(),
        h.now(),
    ))
    .unwrap()
    .unwrap();
    // The streaming hold died with the process: the move is aborted.
    assert_eq!(source.status(), SourceStatus::Resumed);
    assert_eq!(
        ready(dest.observe(h.cp(DEST))).unwrap(),
        DestinationStatus::Aborted
    );
    // The source claims again at a new epoch before serving.
    assert_eq!(h.reclaim(SOURCE).unwrap(), Epoch::new(2));
}

#[test]
fn a_source_crash_while_draining_aborts_on_restart() {
    let mut h = Harness::new(2);
    let (mut dest, source) = open_and_suspend(&h);
    drop(source);
    h.restart(SOURCE);
    let source = ready(SourceMove::recover(
        h.cp(SOURCE),
        h.graph.clone(),
        &id(&h, SOURCE),
        bound(),
        h.now(),
    ))
    .unwrap()
    .unwrap();
    assert_eq!(source.status(), SourceStatus::Resumed);
    assert_eq!(
        ready(dest.observe(h.cp(DEST))).unwrap(),
        DestinationStatus::Aborted
    );
}

#[test]
fn a_source_crash_in_cutover_still_lets_the_destination_commit() {
    let mut h = Harness::new(2);
    let (mut dest, source) = into_cutover(&h);
    drop(source);
    h.crash(SOURCE);
    // The destination holds everything up to P: its commit is valid.
    assert_eq!(
        ready(dest.commit(h.cp(DEST), P)).unwrap(),
        DestinationStatus::Committed
    );
    h.restart(SOURCE);
    // The old lease expired during the restart, so the claim is gone.
    assert_eq!(take_over(&h, &mut dest), Epoch::new(2));
    let source = ready(SourceMove::recover(
        h.cp(SOURCE),
        h.graph.clone(),
        &id(&h, SOURCE),
        bound(),
        h.now(),
    ))
    .unwrap()
    .unwrap();
    assert_eq!(source.status(), SourceStatus::HandedOver);
}

#[test]
fn a_restarted_source_in_cutover_waits_for_the_bound_then_aborts() {
    let mut h = Harness::new(2);
    let (mut dest, source) = into_cutover(&h);
    drop(source);
    h.crash(SOURCE);
    h.advance(Duration::from_secs(1));
    // The destination is slow and has not committed when the source returns.
    h.nodes[SOURCE].up = true;
    let mut source = ready(SourceMove::recover(
        h.cp(SOURCE),
        h.graph.clone(),
        &id(&h, SOURCE),
        bound(),
        h.now(),
    ))
    .unwrap()
    .unwrap();
    assert_eq!(source.status(), SourceStatus::Cutover { position: P });
    h.advance(Duration::from_secs(4));
    assert_eq!(
        ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap(),
        SourceStatus::Cutover { position: P }
    );
    h.advance(Duration::from_secs(1));
    assert_eq!(
        ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap(),
        SourceStatus::Resumed
    );
    assert_eq!(
        ready(dest.commit(h.cp(DEST), P)).unwrap(),
        DestinationStatus::Aborted
    );
}

#[test]
fn a_source_aborts_a_copy_whose_destination_left() {
    let mut h = Harness::new(2);
    let _dest = ready(DestinationMove::begin(
        h.cp(DEST),
        h.graph.clone(),
        id(&h, SOURCE),
        id(&h, DEST),
    ))
    .unwrap();
    let mut observer = MigrationObserver::new(id(&h, SOURCE), bound());
    assert!(matches!(
        ready(observer.reconcile(h.cp(SOURCE), &h.graph, h.now())).unwrap(),
        Observed::Copying(_)
    ));
    h.crash(DEST);
    h.advance(TTL / 2);
    h.advance(TTL / 2 + Duration::from_secs(1));
    assert!(matches!(
        ready(observer.reconcile(h.cp(SOURCE), &h.graph, h.now())).unwrap(),
        Observed::Aborted(_)
    ));
}

#[test]
fn recovery_ignores_moves_of_other_nodes() {
    let h = Harness::new(3);
    assert!(
        ready(DestinationMove::recover(
            h.cp(DEST),
            h.graph.clone(),
            &id(&h, DEST)
        ))
        .unwrap()
        .is_none()
    );
    let _dest = ready(DestinationMove::begin(
        h.cp(DEST),
        h.graph.clone(),
        id(&h, SOURCE),
        id(&h, DEST),
    ))
    .unwrap();
    assert!(
        ready(DestinationMove::recover(
            h.cp(OTHER),
            h.graph.clone(),
            &id(&h, OTHER)
        ))
        .unwrap()
        .is_none()
    );
    assert!(
        ready(SourceMove::recover(
            h.cp(OTHER),
            h.graph.clone(),
            &id(&h, OTHER),
            bound(),
            h.now()
        ))
        .unwrap()
        .is_none()
    );
    assert!(
        ready(MigrationObserver::new(id(&h, OTHER), bound()).reconcile(
            h.cp(OTHER),
            &knotrel_cluster::GraphId::new("g_other").unwrap(),
            h.now()
        ))
        .unwrap()
            == Observed::NoMigration
    );
}

// ----- Misuse ----------------------------------------------------------------

#[test]
fn moves_refuse_steps_out_of_order() {
    let h = Harness::new(2);
    let (mut dest, mut source) = open_and_suspend(&h);
    // Only the source suspends, from a copying record.
    assert!(SourceMove::suspend(dest.record().clone(), &id(&h, DEST), bound(), h.now()).is_err());
    assert!(ready(dest.commit(h.cp(DEST), P)).is_err());
    assert!(ready(dest.prepare_claim(h.cp(DEST), h.node(DEST).lease)).is_err());
    assert!(ready(dest.clear(h.cp(DEST))).is_err());
    assert!(ready(source.release(h.cp(SOURCE))).is_err());
    ready(source.enter_cutover(h.cp(SOURCE), P, h.now())).unwrap();
    let cutover = h.record().unwrap();
    assert!(SourceMove::suspend(cutover, &id(&h, SOURCE), bound(), h.now()).is_err());
}
