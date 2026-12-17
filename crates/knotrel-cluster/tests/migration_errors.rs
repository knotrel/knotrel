//! The migration coordinator under scripted control-plane answers: errors
//! the in-memory store never returns on its own (`Corrupt`), conflicts at a
//! chosen moment, and another party's transaction interleaved between a
//! read and a write. Each test checks the status the coordinator settles on
//! and that it never reports an outcome the record does not hold.

mod support;

use std::time::Duration;

use knotrel_cluster::{
    ClusterNodeId, Conflict, ControlPlane, ControlPlaneError, CutoverBound, CutoverPosition,
    DestinationMove, DestinationStatus, Epoch, Fault, MigrationObserver, MigrationState, Observed,
    SourceMove, SourceStatus, TakeOver, WriteGate,
};
use support::scripted::Scripted;
use support::{Harness, ready};

const SOURCE: usize = 0;
const DEST: usize = 1;
const OTHER: usize = 2;
const P: CutoverPosition = CutoverPosition(1_000);
const PAST_BOUND: Duration = Duration::from_millis(5_001);

fn id(h: &Harness, index: usize) -> ClusterNodeId {
    h.node(index).id.clone()
}

fn corrupt() -> ControlPlaneError {
    ControlPlaneError::Corrupt {
        key: "/knotrel/migrations/g_moving".to_owned(),
        detail: "scripted".to_owned(),
    }
}

fn mismatch() -> ControlPlaneError {
    ControlPlaneError::Conflict(Conflict::RevisionMismatch { current: None })
}

fn unavailable() -> ControlPlaneError {
    ControlPlaneError::Unavailable("scripted".to_owned())
}

fn unknown() -> ControlPlaneError {
    ControlPlaneError::OutcomeUnknown("scripted".to_owned())
}

fn begin(h: &Harness) -> DestinationMove {
    ready(DestinationMove::begin(
        h.cp(DEST),
        h.graph.clone(),
        id(h, SOURCE),
        id(h, DEST),
    ))
    .unwrap()
}

fn open_and_suspend(h: &Harness) -> (DestinationMove, SourceMove) {
    let dest = begin(h);
    let source = SourceMove::suspend(
        dest.record().clone(),
        &id(h, SOURCE),
        CutoverBound::default(),
        h.now(),
    )
    .unwrap();
    (dest, source)
}

fn into_cutover(h: &Harness) -> (DestinationMove, SourceMove) {
    let (mut dest, mut source) = open_and_suspend(h);
    ready(source.enter_cutover(h.cp(SOURCE), P, h.now())).unwrap();
    assert_eq!(
        ready(dest.observe(h.cp(DEST))).unwrap(),
        DestinationStatus::Cutover { position: P }
    );
    (dest, source)
}

fn committed(h: &Harness) -> (DestinationMove, SourceMove) {
    let (mut dest, mut source) = into_cutover(h);
    assert_eq!(
        ready(dest.commit(h.cp(DEST), P)).unwrap(),
        DestinationStatus::Committed
    );
    assert_eq!(
        ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap(),
        SourceStatus::HandedOver
    );
    (dest, source)
}

/// Commits the graph's current record directly, as the destination would.
fn raw_commit(h: &Harness) -> impl FnOnce() + Send + 'static {
    let cp = h.cp(DEST).clone();
    let graph = h.graph.clone();
    move || {
        let record = ready(cp.migration(graph.clone())).unwrap().unwrap();
        ready(cp.commit_migration(graph, record.revision)).unwrap();
    }
}

/// Aborts the graph's current record directly, and clears it if asked.
fn raw_abort(h: &Harness, clear: bool) -> impl FnOnce() + Send + 'static {
    let cp = h.cp(OTHER).clone();
    let graph = h.graph.clone();
    move || {
        let record = ready(cp.migration(graph.clone())).unwrap().unwrap();
        let aborted = ready(cp.abort_migration(graph.clone(), record.revision)).unwrap();
        if clear {
            ready(cp.clear_migration(graph, aborted.revision)).unwrap();
        }
    }
}

// ----- The bound ---------------------------------------------------------------

#[test]
fn a_control_plane_without_authentication_has_nothing_to_probe() {
    // `Scripted` does not implement `probe_auth`: the trait's default.
    let plane = Scripted::new(knotrel_cluster::MemoryControlPlane::new().connect());
    assert_eq!(
        ready(plane.probe_auth()).unwrap(),
        knotrel_cluster::AuthProbe::NotUsed
    );
}

#[test]
fn the_cutover_bound_accepts_1_to_600000_ms() {
    for millis in [0, CutoverBound::MAX_MS + 1] {
        assert!(matches!(
            CutoverBound::from_millis(millis),
            Err(ControlPlaneError::Invalid(_))
        ));
    }
    for millis in [1, CutoverBound::DEFAULT_MS, CutoverBound::MAX_MS] {
        let bound = CutoverBound::from_millis(millis).unwrap();
        assert_eq!(bound.as_millis(), millis);
        assert_eq!(bound.as_duration(), Duration::from_millis(millis));
    }
    assert_eq!(
        CutoverBound::default().as_millis(),
        CutoverBound::DEFAULT_MS
    );
}

// ----- Ownership lost elsewhere ----------------------------------------------------

#[test]
fn both_parties_are_lost_when_the_source_reclaimed_after_a_cleared_abort() {
    let mut h = Harness::new(3);
    let (mut dest, mut source) = open_and_suspend(&h);
    // A third node aborts and clears; the source restarts and claims again.
    raw_abort(&h, true)();
    h.restart(SOURCE);
    assert_eq!(h.reclaim(SOURCE).unwrap(), Epoch::new(2));

    // The record is gone and the catalog names the source at a newer epoch:
    // neither party's move may continue.
    assert_eq!(
        ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap(),
        SourceStatus::Lost
    );
    assert_eq!(source.gate(h.now()), WriteGate::NotOwner);
    assert_eq!(
        ready(dest.observe(h.cp(DEST))).unwrap(),
        DestinationStatus::Lost
    );
    // Settled moves stay as they are.
    assert_eq!(
        ready(source.reconcile(h.cp(SOURCE), h.now())).unwrap(),
        SourceStatus::Lost
    );
    assert_eq!(
        ready(dest.abort(h.cp(DEST))).unwrap(),
        DestinationStatus::Lost
    );
    assert_eq!(
        ready(dest.observe(h.cp(DEST))).unwrap(),
        DestinationStatus::Lost
    );
}

// ----- Recovery ----------------------------------------------------------------------

#[test]
fn recovery_reads_an_aborted_record_and_ignores_a_missing_one() {
    let h = Harness::new(3);
    let none = ready(SourceMove::recover(
        h.cp(SOURCE),
        h.graph.clone(),
        &id(&h, SOURCE),
        CutoverBound::default(),
        h.now(),
    ))
    .unwrap();
    assert!(none.is_none());

    let mut dest = begin(&h);
    assert_eq!(dest.epoch(), Epoch::new(1));
    ready(dest.abort(h.cp(DEST))).unwrap();

    let source = ready(SourceMove::recover(
        h.cp(SOURCE),
        h.graph.clone(),
        &id(&h, SOURCE),
        CutoverBound::default(),
        h.now(),
    ))
    .unwrap()
    .unwrap();
    assert_eq!(source.status(), SourceStatus::Resumed);
    assert_eq!(source.record().value.state, MigrationState::Aborted);

    let dest = ready(DestinationMove::recover(
        h.cp(DEST),
        h.graph.clone(),
        &id(&h, DEST),
    ))
    .unwrap()
    .unwrap();
    assert_eq!(dest.status(), DestinationStatus::Aborted);
    assert!(dest.token().is_none());
}

// ----- The source --------------------------------------------------------------------

#[test]
fn a_cutover_refused_for_ownership_loses_the_graph() {
    let h = Harness::new(3);
    let (_dest, mut source) = open_and_suspend(&h);
    let cp = h.scripted(SOURCE);
    cp.fail("enter_cutover", corrupt());
    assert!(matches!(
        ready(source.enter_cutover(&cp, P, h.now())),
        Err(ControlPlaneError::Corrupt { .. })
    ));
    assert_eq!(source.status(), SourceStatus::Draining);

    cp.fail(
        "enter_cutover",
        ControlPlaneError::Conflict(Conflict::ClaimNotHeld),
    );
    assert_eq!(
        ready(source.enter_cutover(&cp, P, h.now())).unwrap(),
        SourceStatus::Lost
    );
    // P was never recorded, so the record still cannot commit.
    assert_eq!(h.record().unwrap().value.state, MigrationState::Copying);
}

#[test]
fn the_source_reports_errors_of_its_reads_and_its_abort() {
    let mut h = Harness::new(3);
    let (_dest, mut source) = into_cutover(&h);
    let cp = h.scripted(SOURCE);
    cp.fail("migration", corrupt());
    assert!(ready(source.reconcile(&cp, h.now())).is_err());

    h.advance(PAST_BOUND);
    cp.fail("abort_migration", corrupt());
    assert!(ready(source.reconcile(&cp, h.now())).is_err());
    assert_eq!(source.status(), SourceStatus::Cutover { position: P });

    // An undelivered abort keeps writes suspended.
    cp.fail("abort_migration", unavailable());
    assert_eq!(
        ready(source.reconcile(&cp, h.now())).unwrap(),
        SourceStatus::Uncertain
    );
    assert!(matches!(
        source.gate(h.now()),
        WriteGate::Moving { reads: true, .. }
    ));
}

#[test]
fn the_source_reads_again_when_the_record_changed_under_its_abort() {
    let mut h = Harness::new(3);
    let (_dest, mut source) = into_cutover(&h);
    h.advance(PAST_BOUND);
    let cp = h.scripted(SOURCE);

    // Three changes in a row: the move gives up for now, still suspended.
    for _ in 0..3 {
        cp.fail("abort_migration", mismatch());
    }
    assert_eq!(
        ready(source.reconcile(&cp, h.now())).unwrap(),
        SourceStatus::Cutover { position: P }
    );
    assert_eq!(cp.pending(), 0);

    // One change, then the abort goes through.
    cp.fail("abort_migration", mismatch());
    assert_eq!(
        ready(source.reconcile(&cp, h.now())).unwrap(),
        SourceStatus::Resumed
    );
    assert_eq!(h.record().unwrap().value.state, MigrationState::Aborted);
}

#[test]
fn a_commit_just_before_the_source_aborts_hands_over() {
    let mut h = Harness::new(3);
    let (_dest, mut source) = into_cutover(&h);
    h.advance(PAST_BOUND);
    let cp = h.scripted(SOURCE);
    cp.before("abort_migration", raw_commit(&h));
    assert_eq!(
        ready(source.reconcile(&cp, h.now())).unwrap(),
        SourceStatus::HandedOver
    );
    assert!(matches!(
        h.record().unwrap().value.state,
        MigrationState::Committed { .. }
    ));
}

#[test]
fn a_release_whose_answer_was_lost_is_checked_against_the_claim() {
    let h = Harness::new(3);
    let (_dest, mut source) = committed(&h);
    let cp = h.scripted(SOURCE);

    // Not applied: the claim is still the source's, so the outcome stays
    // unknown.
    cp.fail("release", unknown());
    assert!(matches!(
        ready(source.release(&cp)),
        Err(ControlPlaneError::OutcomeUnknown(_))
    ));
    assert_eq!(source.status(), SourceStatus::HandedOver);

    cp.fail("release", corrupt());
    assert!(ready(source.release(&cp)).is_err());
    assert_eq!(source.status(), SourceStatus::HandedOver);

    assert_eq!(ready(source.release(&cp)).unwrap(), SourceStatus::Released);
    assert!(h.claim().is_none());
}

// ----- The destination -------------------------------------------------------------

#[test]
fn a_lost_begin_is_settled_by_the_token() {
    let h = Harness::new(3);
    let cp = h.scripted(DEST);
    let begin_with = |cp: &Scripted| {
        ready(DestinationMove::begin(
            cp,
            h.graph.clone(),
            id(&h, SOURCE),
            id(&h, DEST),
        ))
    };

    // Not delivered, and no record: begin again.
    cp.fail("begin_migration", unknown());
    assert!(matches!(
        begin_with(&cp),
        Err(ControlPlaneError::OutcomeUnknown(_))
    ));
    // The read that would settle it fails too.
    cp.fail("begin_migration", unknown())
        .fail("migration", unavailable());
    assert!(matches!(
        begin_with(&cp),
        Err(ControlPlaneError::OutcomeUnknown(_))
    ));
    cp.fail("begin_migration", corrupt());
    assert!(matches!(
        begin_with(&cp),
        Err(ControlPlaneError::Corrupt { .. })
    ));

    // An earlier, aborted record is not this move's.
    let mut earlier = begin(&h);
    ready(earlier.abort(h.cp(DEST))).unwrap();
    cp.fail("begin_migration", unknown());
    let Err(ControlPlaneError::OutcomeUnknown(detail)) = begin_with(&cp) else {
        panic!("the earlier record has another token");
    };
    assert!(detail.contains("no migration with this token is open"));
    assert_eq!(cp.pending(), 0);
}

#[test]
fn the_destination_commit_and_abort_report_scripted_answers() {
    let h = Harness::new(3);
    let (mut dest, _source) = into_cutover(&h);
    let cp = h.scripted(DEST);

    // A conflict other than an abort: read the record again.
    cp.fail("commit_migration", mismatch());
    assert_eq!(
        ready(dest.commit(&cp, P)).unwrap(),
        DestinationStatus::Cutover { position: P }
    );
    cp.fail("commit_migration", corrupt());
    assert!(ready(dest.commit(&cp, P)).is_err());

    cp.fail("abort_migration", unavailable());
    assert_eq!(
        ready(dest.abort(&cp)).unwrap(),
        DestinationStatus::Cutover { position: P }
    );
    cp.fail("abort_migration", corrupt());
    assert!(ready(dest.abort(&cp)).is_err());

    // The record changed, and the read that follows fails.
    cp.fail("abort_migration", mismatch())
        .fail("migration", corrupt());
    assert!(ready(dest.abort(&cp)).is_err());
    cp.fail("abort_migration", mismatch())
        .fail("migration", unavailable());
    assert_eq!(
        ready(dest.abort(&cp)).unwrap(),
        DestinationStatus::Uncertain
    );

    // Changed three times: give up for now.
    for _ in 0..3 {
        cp.fail("abort_migration", mismatch());
    }
    assert_eq!(
        ready(dest.abort(&cp)).unwrap(),
        DestinationStatus::Cutover { position: P }
    );

    // Not applied, answer lost: uncertain; then changed once and aborted.
    cp.fail("abort_migration", unknown());
    assert_eq!(
        ready(dest.abort(&cp)).unwrap(),
        DestinationStatus::Uncertain
    );
    cp.fail("abort_migration", mismatch());
    assert_eq!(ready(dest.abort(&cp)).unwrap(), DestinationStatus::Aborted);
    assert_eq!(cp.pending(), 0);
    assert_eq!(h.record().unwrap().value.state, MigrationState::Aborted);
}

#[test]
fn a_claim_settles_scripted_answers_against_the_claim() {
    let h = Harness::new(3);
    let (mut dest, mut source) = committed(&h);
    let cp = h.scripted(DEST);
    let ticket = |dest: &mut DestinationMove| {
        let TakeOver::Ready(ticket) =
            ready(dest.prepare_claim(h.cp(DEST), h.node(DEST).lease)).unwrap()
        else {
            panic!("the source's claim is gone");
        };
        ticket
    };
    ready(source.release(h.cp(SOURCE))).unwrap();

    cp.fail("claim", unavailable());
    assert_eq!(
        {
            let t = ticket(&mut dest);
            ready(dest.claim(&cp, t))
        }
        .unwrap(),
        DestinationStatus::Committed
    );
    // Answer lost but not applied: no claim, still committed.
    cp.fail("claim", unknown());
    assert_eq!(
        {
            let t = ticket(&mut dest);
            ready(dest.claim(&cp, t))
        }
        .unwrap(),
        DestinationStatus::Committed
    );
    cp.fail("claim", corrupt());
    assert!(
        {
            let t = ticket(&mut dest);
            ready(dest.claim(&cp, t))
        }
        .is_err()
    );

    // Applied, answer lost, and the check cannot read: unknown.
    h.cp(DEST).inject(Fault::LostAnswer);
    cp.fail("claim_of", unavailable());
    assert!(matches!(
        {
            let t = ticket_after_lost(&h, &mut dest);
            ready(dest.claim(&cp, t))
        },
        Err(ControlPlaneError::OutcomeUnknown(_))
    ));
    assert_eq!(dest.status(), DestinationStatus::Committed);
    // Preparing again finds the claim already ours.
    assert!(matches!(
        ready(dest.prepare_claim(h.cp(DEST), h.node(DEST).lease)).unwrap(),
        TakeOver::AlreadyOwner { epoch } if epoch == Epoch::new(2)
    ));
    assert_eq!(dest.gate(), WriteGate::Open);
    assert_eq!(cp.pending(), 0);
}

/// A ticket prepared on the inspector-free path before a lost claim (the
/// fault is queued on the destination's link, so prepare on another one).
fn ticket_after_lost(h: &Harness, dest: &mut DestinationMove) -> knotrel_cluster::ClaimTicket {
    let other = h.scripted(OTHER);
    let TakeOver::Ready(ticket) = ready(dest.prepare_claim(&other, h.node(DEST).lease)).unwrap()
    else {
        panic!("the source's claim is gone");
    };
    ticket
}

#[test]
fn a_claim_refused_for_ownership_loses_the_graph() {
    let h = Harness::new(3);
    let (mut dest, mut source) = committed(&h);
    ready(source.release(h.cp(SOURCE))).unwrap();
    let TakeOver::Ready(ticket) =
        ready(dest.prepare_claim(h.cp(DEST), h.node(DEST).lease)).unwrap()
    else {
        panic!("the source's claim is gone");
    };
    let cp = h.scripted(DEST);
    cp.fail(
        "claim",
        ControlPlaneError::Conflict(Conflict::GraphNotFound),
    );
    assert_eq!(
        ready(dest.claim(&cp, ticket)).unwrap(),
        DestinationStatus::Lost
    );
    assert_eq!(dest.gate(), WriteGate::NotOwner);
}

#[test]
fn a_claim_before_the_commit_is_refused() {
    let h = Harness::new(3);
    let (mut dest, mut source) = committed(&h);
    ready(source.release(h.cp(SOURCE))).unwrap();
    let TakeOver::Ready(ticket) =
        ready(dest.prepare_claim(h.cp(DEST), h.node(DEST).lease)).unwrap()
    else {
        panic!("the source's claim is gone");
    };
    // Another move that is only copying cannot use it.
    let h2 = Harness::new(3);
    let mut copying = begin(&h2);
    assert!(matches!(
        ready(copying.claim(h2.cp(DEST), ticket)),
        Err(ControlPlaneError::Invalid(_))
    ));
    assert_eq!(copying.status(), DestinationStatus::Copying);
}

#[test]
fn clearing_leaves_other_records_alone_and_reports_errors() {
    let h = Harness::new(3);
    let mut dest = begin(&h);
    ready(dest.abort(h.cp(DEST))).unwrap();
    let cp = h.scripted(DEST);
    cp.fail("clear_migration", corrupt());
    assert!(ready(dest.clear(&cp)).is_err());
    ready(dest.clear(&cp)).unwrap();
    assert!(h.record().is_none());
    // Already cleared.
    ready(dest.clear(&cp)).unwrap();

    // A newer migration, to another node, is not this move's record.
    let newer = ready(DestinationMove::begin(
        h.cp(OTHER),
        h.graph.clone(),
        id(&h, SOURCE),
        id(&h, OTHER),
    ))
    .unwrap();
    ready(dest.clear(&cp)).unwrap();
    assert_eq!(h.record().unwrap().revision, newer.record().revision);
}

// ----- Any other node ----------------------------------------------------------------

/// An observer on the third node that has seen the cutover past its bound.
fn observer_past_bound(h: &mut Harness) -> MigrationObserver {
    let mut observer = MigrationObserver::new(id(h, OTHER), CutoverBound::default());
    assert!(matches!(
        ready(observer.reconcile(h.cp(OTHER), &h.graph, h.now())).unwrap(),
        Observed::Cutover { .. }
    ));
    h.advance(PAST_BOUND);
    observer
}

#[test]
fn an_observer_reports_what_its_abort_found() {
    let mut h = Harness::new(3);
    let (_dest, _source) = into_cutover(&h);
    let mut observer = observer_past_bound(&mut h);
    let cp = h.scripted(OTHER);
    let graph = h.graph.clone();

    cp.fail("abort_migration", corrupt());
    assert!(ready(observer.reconcile(&cp, &graph, h.now())).is_err());
    cp.fail("abort_migration", unknown());
    assert_eq!(
        ready(observer.reconcile(&cp, &graph, h.now())).unwrap(),
        Observed::Uncertain
    );
    // Changed meanwhile, still in cutover: reconcile again.
    cp.fail("abort_migration", mismatch());
    assert_eq!(
        ready(observer.reconcile(&cp, &graph, h.now())).unwrap(),
        Observed::Uncertain
    );
    // Committed just before the abort.
    cp.before("abort_migration", raw_commit(&h));
    assert!(matches!(
        ready(observer.reconcile(&cp, &graph, h.now())).unwrap(),
        Observed::Committed(_)
    ));
    assert_eq!(cp.pending(), 0);
}

#[test]
fn an_observer_reports_an_abort_or_a_clear_that_came_first() {
    for clear in [false, true] {
        let mut h = Harness::new(3);
        let (_dest, _source) = into_cutover(&h);
        let mut observer = observer_past_bound(&mut h);
        let cp = h.scripted(OTHER);
        // The abort or clear lands between the observer's abort, refused,
        // and its second read.
        cp.before("migration", || {})
            .before("migration", raw_abort(&h, clear))
            .fail("abort_migration", mismatch());
        let observed = ready(observer.reconcile(&cp, &h.graph, h.now())).unwrap();
        if clear {
            assert_eq!(observed, Observed::NoMigration);
        } else {
            assert!(matches!(observed, Observed::Aborted(_)));
            // Seen again, still aborted.
            assert!(matches!(
                ready(observer.reconcile(&cp, &h.graph, h.now())).unwrap(),
                Observed::Aborted(_)
            ));
        }
    }
}

#[test]
fn a_destination_abort_that_finds_the_commit_reports_it() {
    let h = Harness::new(3);
    let (mut dest, _source) = into_cutover(&h);
    // The commit went through on another path (an earlier, lost answer);
    // the abort is refused as stale, and the read finds the commit.
    raw_commit(&h)();
    let cp = h.scripted(DEST);
    cp.fail("abort_migration", mismatch());
    assert_eq!(
        ready(dest.abort(&cp)).unwrap(),
        DestinationStatus::Committed
    );
    assert!(matches!(
        h.record().unwrap().value.state,
        MigrationState::Committed { .. }
    ));
}
