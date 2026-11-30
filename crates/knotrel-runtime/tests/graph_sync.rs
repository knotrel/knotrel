//! Functional tests of the per-graph synchronization state (WP-R PR 3 of
//! #156): session and lease transitions, generations, event commits, the
//! deduplication window, the readiness word, and independence between
//! graphs. Functional checks only; no performance claim.

use std::time::{Duration, Instant};

use knotrel_runtime::{
    AdmissionLimits, CanonicalOp, DedupEntry, DedupLookup, DedupWindow, GenerationExhausted,
    GraphSync, Lane, ReadinessWord, Runtime, RuntimeConfig, SessionError, StateVersion, SyncStatus,
    TenantId,
};

const LEASE: Duration = Duration::from_secs(10);

fn entry(sequence: u64, event_id: &str, op: CanonicalOp, changed: bool) -> DedupEntry {
    DedupEntry {
        delivery_sequence: sequence,
        event_id: event_id.to_owned(),
        source_position: format!("p-{sequence}"),
        canonical_op: op,
        changed,
    }
}

/// A graph with a session `s` at epoch 1 and generation 1, catching up.
fn catching_up(now: Instant) -> GraphSync {
    let mut sync = GraphSync::new(4);
    sync.register_session("s", 1, LEASE, now).unwrap();
    sync.begin_generation("pg".into(), "e1".into(), "p-0".into())
        .unwrap();
    sync
}

#[test]
fn a_new_graph_has_no_generation_session_or_lease() {
    let now = Instant::now();
    let mut sync = GraphSync::new(0);
    assert_eq!(sync.generation(), 0);
    assert!(sync.version().is_zero());
    assert_eq!(sync.status(), SyncStatus::Uninitialized);
    assert_eq!(sync.effective_status(now), SyncStatus::Uninitialized);
    assert_eq!(sync.lease_duration(), GraphSync::DEFAULT_LEASE_DURATION);
    assert_eq!(
        (
            sync.source_id(),
            sync.source_epoch(),
            sync.source_position()
        ),
        (None, None, None)
    );
    assert_eq!(sync.feeder_session_id(), None);
    assert_eq!(sync.lease_deadline(), None);
    assert!(sync.lease_expired(now));
    assert_eq!(
        sync.dedup().capacity(),
        1,
        "a zero capacity is raised to one"
    );
    assert_eq!(
        sync.validate_session("s", 0, now),
        Err(SessionError::SessionRequired)
    );
    assert_eq!(
        sync.heartbeat("s", 0, now),
        Err(SessionError::SessionRequired)
    );
    // An expiry with no lease fences epoch 0 and leaves the status alone.
    assert!(sync.expire_lease_if_due(now));
    assert_eq!(sync.last_expired_epoch(), Some(0));
    assert_eq!(sync.status(), SyncStatus::Uninitialized);
}

#[test]
fn sessions_fence_older_epochs_and_new_epochs_make_ready_stale() {
    let now = Instant::now();
    let mut sync = catching_up(now);
    assert!(sync.mark_synchronized());
    assert_eq!(sync.status(), SyncStatus::Ready);

    // Same session, same epoch: a renewal keeps `Ready`.
    sync.register_session("s", 1, LEASE, now).unwrap();
    assert_eq!(sync.status(), SyncStatus::Ready);
    // Same session, older epoch: fenced.
    assert_eq!(
        sync.register_session("s", 0, LEASE, now),
        Err(SessionError::Fenced)
    );
    // Same session, newer epoch: takes over, `Ready` becomes `Stale`.
    sync.register_session("s", 2, LEASE, now).unwrap();
    assert_eq!((sync.feeder_epoch(), sync.status()), (2, SyncStatus::Stale));

    // Another session needs a strictly newer epoch.
    assert!(sync.mark_synchronized());
    assert_eq!(
        sync.register_session("t", 2, LEASE, now),
        Err(SessionError::Fenced)
    );
    sync.register_session("t", 3, LEASE * 2, now).unwrap();
    assert_eq!(sync.feeder_session_id(), Some("t"));
    assert_eq!(sync.status(), SyncStatus::Stale);
    assert_eq!(sync.lease_duration(), LEASE * 2);
    assert_eq!(sync.lease_deadline(), Some(now + LEASE * 2));

    // The old session is fenced on every path.
    assert_eq!(
        sync.validate_session("s", 2, now),
        Err(SessionError::Fenced)
    );
    assert_eq!(sync.heartbeat("t", 2, now), Err(SessionError::Fenced));
}

#[test]
fn an_expired_lease_makes_the_graph_stale_and_fences_its_epoch() {
    let now = Instant::now();
    let later = now + LEASE + Duration::from_millis(1);
    let mut sync = catching_up(now);
    assert!(sync.mark_synchronized());

    // Reading the effective status changes nothing.
    assert_eq!(sync.effective_status(later), SyncStatus::Stale);
    assert_eq!(sync.status(), SyncStatus::Ready);
    assert!(!sync.expire_lease_if_due(now));

    assert_eq!(
        sync.validate_session("s", 1, later),
        Err(SessionError::LeaseExpired)
    );
    assert_eq!(sync.status(), SyncStatus::Stale);
    assert!(sync.is_fenced_epoch(1));
    assert!(!sync.is_fenced_epoch(2));

    // A heartbeat renews the lease, but the graph stays stale and fenced.
    sync.heartbeat("s", 1, later).unwrap();
    assert_eq!(sync.lease_deadline(), Some(later + LEASE));
    sync.validate_session("s", 1, later).unwrap();
    assert_eq!(sync.status(), SyncStatus::Stale);
    assert!(sync.is_fenced_epoch(1));

    // A barrier under a newer epoch proves synchronization and lifts the fence.
    sync.register_session("s", 2, LEASE, later).unwrap();
    assert!(sync.mark_synchronized());
    assert_eq!(sync.last_expired_epoch(), None);
    assert!(!sync.mark_synchronized(), "already ready");
}

#[test]
fn a_renewal_after_expiry_makes_a_ready_graph_stale() {
    let now = Instant::now();
    let later = now + LEASE + Duration::from_millis(1);
    let mut sync = catching_up(now);
    assert!(sync.mark_synchronized());
    sync.register_session("s", 1, LEASE, later).unwrap();
    assert_eq!(sync.status(), SyncStatus::Stale);
    assert_eq!(sync.last_expired_epoch(), Some(1));
    // An expired lease is recorded even when the registration is fenced.
    let mut sync = catching_up(now);
    assert_eq!(
        sync.register_session("s", 0, LEASE, later),
        Err(SessionError::Fenced)
    );
    assert_eq!(sync.status(), SyncStatus::Stale);
}

#[test]
fn events_commit_in_sequence_and_a_generation_resets_them() {
    let now = Instant::now();
    let mut sync = catching_up(now);
    sync.commit_event(entry(1, "a", CanonicalOp::AddNode { node: 1 }, true));
    sync.commit_event(entry(2, "b", CanonicalOp::Progress, false));
    sync.commit_event(entry(
        3,
        "c",
        CanonicalOp::Link {
            source: 1,
            target: 2,
        },
        false,
    ));
    assert_eq!(sync.applied_delivery_sequence(), 3);
    assert_eq!(sync.source_position(), Some("p-3"));
    assert_eq!(sync.version().to_string(), "1", "only changes advance it");
    sync.increment_version();
    assert_eq!(sync.version().to_string(), "2");
    assert_eq!(sync.dedup().len(), 3);
    assert!(sync.dedup().contains_event_id("b"));

    // A desynchronized graph recovers only through a new generation.
    assert!(sync.desynchronize());
    assert!(!sync.desynchronize());
    assert!(!sync.mark_synchronized(), "a barrier cannot synchronize it");
    assert_eq!(sync.status(), SyncStatus::Desynchronized);
    sync.register_session("s", 2, LEASE, now).unwrap();
    assert_eq!(sync.status(), SyncStatus::Desynchronized);
    let generation = sync
        .begin_generation("pg".into(), "e2".into(), "q-0".into())
        .unwrap();
    assert_eq!(generation, 2);
    assert_eq!(sync.status(), SyncStatus::CatchingUp);
    assert_eq!(sync.applied_delivery_sequence(), 0);
    assert!(sync.version().is_zero());
    assert!(sync.dedup().is_empty());
    assert_eq!(
        (
            sync.source_id(),
            sync.source_epoch(),
            sync.source_position()
        ),
        (Some("pg"), Some("e2"), Some("q-0"))
    );
    // The session survives the import.
    assert_eq!(
        (sync.feeder_session_id(), sync.feeder_epoch()),
        (Some("s"), 2)
    );
}

#[cfg(feature = "test-support")]
#[test]
fn an_exhausted_generation_changes_nothing() {
    let mut sync = GraphSync::new(4);
    sync.fields_mut_for_test().generation = u64::MAX;
    sync.set_status(SyncStatus::Ready);
    assert_eq!(
        sync.begin_generation("pg".into(), "e".into(), "p".into()),
        Err(GenerationExhausted)
    );
    assert_eq!(sync.generation(), u64::MAX);
    assert_eq!(sync.status(), SyncStatus::Ready);
    assert_eq!(sync.source_id(), None);
    assert!(!GenerationExhausted.to_string().is_empty());
}

#[test]
fn the_window_classifies_sequences_and_evicts_the_oldest() {
    let mut window = DedupWindow::new(2);
    assert_eq!(window.check_sequence(0, 0), DedupLookup::Evicted);
    assert_eq!(window.check_sequence(1, 0), DedupLookup::Future);
    window.record(entry(1, "a", CanonicalOp::AddNode { node: 1 }, true));
    window.record(entry(2, "b", CanonicalOp::AddNode { node: 2 }, true));
    assert!(matches!(
        window.check_sequence(1, 2),
        DedupLookup::InWindow(e) if e.event_id == "a"
    ));
    window.record(entry(3, "c", CanonicalOp::AddNode { node: 3 }, true));
    assert_eq!(window.check_sequence(1, 3), DedupLookup::Evicted);
    assert!(
        !window.contains_event_id("a"),
        "evicted identifiers are dropped"
    );
    assert!(window.contains_event_id("c"));
    assert_eq!(window.len(), 2);
    // A sequence inside the range whose slot holds another sequence (after
    // a gap in recording) is not retained.
    let mut sparse = DedupWindow::new(4);
    sparse.record(entry(5, "x", CanonicalOp::Progress, false));
    assert_eq!(sparse.check_sequence(4, 5), DedupLookup::Evicted);
    // A slot reused out of order drops the identifier it overwrites.
    sparse.record(entry(9, "y", CanonicalOp::Progress, false));
    assert!(!sparse.contains_event_id("x"));
    window.reset();
    assert!(window.is_empty());
}

#[test]
fn readiness_words_carry_status_sequence_and_deadline() {
    let origin = Instant::now();
    let mut sync = GraphSync::new(1);
    let first = ReadinessWord::unpack(sync.next_readiness_word(origin));
    assert_eq!(
        first,
        ReadinessWord {
            status: SyncStatus::Uninitialized,
            seq: 1,
            deadline_millis: 0
        }
    );
    sync.register_session("s", 1, LEASE, origin + Duration::from_millis(250))
        .unwrap();
    let second = ReadinessWord::unpack(sync.next_readiness_word(origin));
    assert_eq!(second.seq, 2);
    assert_eq!(second.deadline_millis, 10_250);

    // The fields cover the word without overlap, and unknown codes read as
    // uninitialized.
    let full = ReadinessWord::pack(
        SyncStatus::Desynchronized,
        u16::MAX,
        ReadinessWord::MAX_DEADLINE_MILLIS,
    );
    assert_eq!(
        ReadinessWord::unpack(full),
        ReadinessWord {
            status: SyncStatus::Desynchronized,
            seq: u16::MAX,
            deadline_millis: ReadinessWord::MAX_DEADLINE_MILLIS
        }
    );
    assert_eq!(ReadinessWord::unpack(0xF).status, SyncStatus::Uninitialized);
}

#[test]
fn statuses_have_stable_codes_and_wire_names() {
    let names: Vec<_> = SyncStatus::ALL.iter().map(|s| s.to_string()).collect();
    assert_eq!(
        names,
        [
            "uninitialized",
            "loading",
            "catching_up",
            "ready",
            "stale",
            "desynchronized"
        ]
    );
    for (code, status) in SyncStatus::ALL.into_iter().enumerate() {
        assert_eq!(usize::from(status.code()), code);
        assert_eq!(SyncStatus::from_code(status.code()), Some(status));
    }
    for error in [
        SessionError::SessionRequired,
        SessionError::Fenced,
        SessionError::LeaseExpired,
    ] {
        assert!(!error.to_string().is_empty());
    }
    assert_eq!(StateVersion::default(), StateVersion::zero());
}

#[test]
fn graphs_in_one_runtime_have_independent_sessions_and_cursors() {
    let now = Instant::now();
    let runtime: Runtime<GraphSync> = Runtime::new(RuntimeConfig::default());
    let tenant = TenantId::new("t").unwrap();
    let limits = AdmissionLimits::new(4, 2, 1).unwrap();
    let a = runtime.create(&tenant, limits, GraphSync::new(8)).unwrap();
    let b = runtime.create(&tenant, limits, GraphSync::new(8)).unwrap();

    let block_on = |future| {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(future)
    };
    let job = block_on(a.admit(Lane::FeederControl).unwrap().start());
    job.write(&(), |sync| {
        sync.register_session("feeder", 5, LEASE, now)?;
        sync.begin_generation("pg".into(), "e".into(), "p-0".into())
            .map_err(|_| SessionError::Fenced)?;
        sync.commit_event(entry(1, "same-id", CanonicalOp::AddNode { node: 1 }, true));
        Ok::<_, SessionError>(())
    })
    .unwrap()
    .unwrap();
    drop(job);

    // Graph `b` sees none of `a`'s session, generation or events: the same
    // session at a lower epoch and the same event identifier are fresh.
    let job = block_on(b.admit(Lane::FeederControl).unwrap().start());
    job.write(&(), |sync| {
        assert_eq!(sync.generation(), 0);
        assert!(!sync.dedup().contains_event_id("same-id"));
        sync.register_session("feeder", 1, LEASE, now)
    })
    .unwrap()
    .unwrap();
    assert_eq!(a.read_now(GraphSync::feeder_epoch).unwrap(), 5);
    assert_eq!(b.read_now(GraphSync::feeder_epoch).unwrap(), 1);
    assert_eq!(
        a.read_now(|sync| sync.applied_delivery_sequence()).unwrap(),
        1
    );
}
