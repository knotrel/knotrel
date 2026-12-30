use std::io::ErrorKind;

use super::*;
use crate::crc::crc32c;

fn p(n: u64) -> CommitPosition {
    CommitPosition::new(n)
}

fn record(before: u64, key: Option<&str>) -> LogRecord {
    LogRecord {
        before: p(before),
        after: p(before + 1),
        operations: vec![before as u8; 3],
        idempotency: key.map(|key| IdempotencyStamp {
            key: key.into(),
            request_digest: vec![1, 2, 3],
        }),
        outcomes: vec![9; 2],
        epoch: 0,
    }
}

fn read_all(log: &dyn LogStore, from: u64) -> Result<Vec<LogRecord>, WalError> {
    let mut records = Vec::new();
    log.read_from(p(from), &mut |record| {
        records.push(record);
        Ok(())
    })?;
    Ok(records)
}

#[test]
fn record_validation() {
    assert_eq!(record(0, Some("k")).validate(), Ok(()));
    assert_eq!(record(0, None).outcomes_digest(), crc32c(&[9, 9]));
    let mut bad = record(3, None);
    bad.after = p(3);
    assert!(matches!(bad.validate(), Err(WalError::InvalidRecord(_))));
    let mut bad = record(0, Some(""));
    assert!(bad.validate().is_err());
    bad = record(0, Some(&"k".repeat(MAX_IDEMPOTENCY_KEY_BYTES + 1)));
    assert!(bad.validate().is_err());
    bad = record(0, Some("k"));
    bad.idempotency.as_mut().unwrap().request_digest = vec![0; MAX_REQUEST_DIGEST_BYTES + 1];
    assert!(bad.validate().is_err());
    bad.idempotency.as_mut().unwrap().request_digest = vec![];
    assert!(bad.validate().is_err());
    bad = record(0, None);
    bad.outcomes = vec![0; MAX_OUTCOMES_BYTES + 1];
    assert!(bad.validate().is_err());
}

#[test]
fn retained_floor_needs_two_checkpoints() {
    assert_eq!(retained_floor(&[]), None);
    assert_eq!(retained_floor(&[p(5)]), None);
    assert_eq!(retained_floor(&[p(5), p(9)]), Some(p(5)));
    assert_eq!(retained_floor(&[p(1), p(9), p(5)]), Some(p(5)));
}

#[test]
fn retention_rule() {
    let segment = |base, end, active| SegmentInfo {
        base: p(base),
        end: p(end),
        records: end - base,
        size_bytes: 0,
        active,
    };
    assert!(!segment_deletable(&segment(0, 5, true), Some(p(100)), &[]));
    assert!(segment_deletable(&segment(0, 5, false), Some(p(5)), &[]));
    assert!(!segment_deletable(&segment(0, 5, false), Some(p(4)), &[]));
    // A hold at 4 needs record 5, in the segment.
    assert!(!segment_deletable(
        &segment(0, 5, false),
        Some(p(9)),
        &[p(9), p(4)]
    ));
    assert!(segment_deletable(
        &segment(0, 5, false),
        Some(p(9)),
        &[p(5), p(7)]
    ));
}

#[test]
fn window_keeps_the_last_keys_in_commit_order() {
    let mut window = IdempotencyWindow::with_capacity(3);
    assert!(window.is_empty());
    for n in 0..5 {
        window.observe(&record(n, Some(&format!("k{n}")))).unwrap();
        window.observe(&record(n + 100, None)).unwrap(); // no key, no entry
    }
    assert_eq!(window.len(), 3);
    let keys: Vec<&str> = window.iter().map(|entry| entry.key.as_str()).collect();
    assert_eq!(keys, ["k2", "k3", "k4"]);
    assert_eq!(window.lookup("k1", &[1, 2, 3]), IdempotencyLookup::Absent);
    let entry = window.get("k4").unwrap();
    assert_eq!(
        (entry.position, entry.outcomes.as_slice()),
        (p(5), &[9, 9][..])
    );
    assert!(matches!(
        window.lookup("k4", &[1, 2, 3]),
        IdempotencyLookup::Replay(_)
    ));
    assert!(matches!(
        window.lookup("k4", &[0]),
        IdempotencyLookup::Conflict(_)
    ));
}

#[test]
fn window_refuses_duplicates_and_disorder() {
    let mut window = IdempotencyWindow::default();
    assert_eq!(window, IdempotencyWindow::new());
    assert_eq!(window.capacity(), IDEMPOTENCY_WINDOW_KEYS);
    let mut huge = record(1, Some("big"));
    huge.outcomes = vec![0; MAX_OUTCOMES_BYTES + 1];
    assert!(window.observe(&huge).is_err());
    assert_eq!(IdempotencyWindow::with_capacity(0).capacity(), 1);
    window.observe(&record(5, Some("a"))).unwrap();
    let before = window.clone();
    assert!(window.observe(&record(6, Some("a"))).is_err());
    assert!(window.observe(&record(4, Some("b"))).is_err());
    assert!(window.observe(&record(5, Some("b"))).is_err());
    assert_eq!(window, before);
}

#[test]
fn memory_store_appends_contiguously_and_syncs() {
    let log = MemoryLogStore::new("g", p(10), 2);
    assert_eq!(log.graph_id(), "g");
    assert_eq!(
        (
            log.first_position(),
            log.appended_position(),
            log.durable_position()
        ),
        (p(10), p(10), p(10))
    );
    assert_eq!(
        log.append(&record(11, None)),
        Err(WalError::PositionMismatch {
            expected: p(10),
            found: p(11)
        })
    );
    let mut invalid = record(10, None);
    invalid.after = p(10);
    assert!(matches!(
        log.append(&invalid),
        Err(WalError::InvalidRecord(_))
    ));
    assert!(!log.is_failed(), "a refused record does not fail the store");
    for n in 10..15 {
        log.append(&record(n, None)).unwrap();
    }
    assert_eq!(log.appended_position(), p(15));
    assert_eq!(log.durable_position(), p(10));
    // Unsynced records are not readable.
    assert_eq!(read_all(&log, 10).unwrap(), vec![]);
    assert_eq!(log.sync(), Ok(p(15)));
    let records = read_all(&log, 12).unwrap();
    assert_eq!(
        records,
        (12..15).map(|n| record(n, None)).collect::<Vec<_>>()
    );
    assert!(matches!(
        read_all(&log, 16),
        Err(WalError::PositionUnavailable { .. })
    ));

    let segments = log.segments_from(p(0)).unwrap();
    let bounds: Vec<(u64, u64, bool)> = segments
        .iter()
        .map(|s| (s.base.get(), s.end.get(), s.active))
        .collect();
    assert_eq!(bounds, [(10, 12, false), (12, 14, false), (14, 15, true)]);
    assert!(segments.iter().all(|s| s.size_bytes > 0));
    assert_eq!(log.segments_from(p(12)).unwrap().len(), 2);
    assert_eq!(log.segments_from(p(15)).unwrap().len(), 1, "active segment");
}

#[test]
fn memory_store_visitor_error_stops_reading() {
    let log = MemoryLogStore::new("g", p(0), 4);
    for n in 0..3 {
        log.append(&record(n, None)).unwrap();
    }
    log.sync().unwrap();
    let mut seen = 0;
    let result = log.read_from(p(0), &mut |_| {
        seen += 1;
        Err(WalError::InvalidRecord("stop".into()))
    });
    assert!(result.is_err());
    assert_eq!(seen, 1);
}

#[test]
fn memory_store_fails_after_an_injected_error() {
    let log = MemoryLogStore::new("g", p(0), 4);
    log.append(&record(0, None)).unwrap();
    log.fail_next_append(ErrorKind::StorageFull);
    assert_eq!(
        log.append(&record(1, None)),
        Err(WalError::Io {
            op: IoOp::Write,
            kind: ErrorKind::StorageFull
        })
    );
    assert!(log.is_failed());
    assert_eq!(log.sync(), Err(WalError::Failed));
    assert_eq!(read_all(&log, 0), Err(WalError::Failed));
    assert_eq!(log.place_hold(p(0)), Err(WalError::Failed));
    assert_eq!(log.remove_segments(p(0)), Err(WalError::Failed));
    assert_eq!(log.segments_from(p(0)), Err(WalError::Failed));

    // A restart finds only what was synced, and is usable.
    let restarted = log.crash();
    assert_eq!(restarted.appended_position(), p(0));
    restarted.append(&record(0, None)).unwrap();
    restarted.fail_next_sync(ErrorKind::Other);
    assert!(matches!(
        restarted.sync(),
        Err(WalError::Io { op: IoOp::Sync, .. })
    ));
    assert_eq!(restarted.crash().durable_position(), p(0));
}

#[test]
fn memory_store_retention_respects_floor_and_holds() {
    let log = MemoryLogStore::new("g", p(0), 2);
    for n in 0..7 {
        log.append(&record(n, None)).unwrap();
    }
    log.sync().unwrap();
    // Segments: (0,2] (2,4] (4,6] (6,7] active.
    assert!(matches!(
        log.place_hold(p(8)),
        Err(WalError::PositionUnavailable { .. })
    ));
    let hold = log.place_hold(p(3)).unwrap();
    assert_eq!(log.holds(), vec![p(3)]);
    assert_eq!(log.remove_segments(p(6)), Ok(1), "the hold keeps (2,4]");
    assert_eq!(log.first_position(), p(2));
    assert_eq!(read_all(&log, 3).unwrap().len(), 4);
    assert!(matches!(
        read_all(&log, 1),
        Err(WalError::PositionUnavailable { .. })
    ));
    assert!(matches!(
        log.place_hold(p(1)),
        Err(WalError::PositionUnavailable { .. })
    ));
    // Releasing the hold removes at once what it kept, for the last floor
    // (6): (2,4] and (4,6].
    log.release_hold(hold).unwrap();
    assert_eq!(log.release_hold(hold), Err(WalError::UnknownHold));
    assert_eq!(log.first_position(), p(6));
    assert_eq!(
        log.remove_segments(p(100)),
        Ok(0),
        "never the active segment"
    );
    assert_eq!(log.first_position(), p(6));
    assert_eq!(log.segments_from(p(0)).unwrap().len(), 1);
    // The log stays usable and contiguous.
    log.append(&record(7, None)).unwrap();
    log.sync().unwrap();
    assert_eq!(read_all(&log, 6).unwrap().len(), 2);
}

#[test]
fn every_error_has_a_distinct_message() {
    let errors = [
        WalError::NotFound,
        WalError::Locked,
        WalError::Io {
            op: IoOp::Sync,
            kind: ErrorKind::StorageFull,
        },
        WalError::Failed,
        WalError::Corrupt {
            segment: p(4),
            offset: 99,
            kind: CorruptKind::Checksum,
        },
        WalError::UnsupportedVersion {
            segment: p(4),
            found: 7,
        },
        WalError::GraphMismatch {
            expected: "a".into(),
            found: "b".into(),
        },
        WalError::PositionMismatch {
            expected: p(1),
            found: p(2),
        },
        WalError::PositionUnavailable {
            requested: p(1),
            first: p(2),
            last: p(3),
        },
        WalError::InvalidRecord("why".into()),
        WalError::RecordTooLarge { limit: 1, found: 2 },
        WalError::UnknownHold,
    ];
    let messages: std::collections::BTreeSet<String> =
        errors.iter().map(ToString::to_string).collect();
    assert_eq!(messages.len(), errors.len());
    assert_eq!(
        errors[4].to_string(),
        "corrupt log segment 4 at offset 99: checksum mismatch"
    );
    assert_eq!(p(42).to_string(), "42");
    assert_eq!(HoldId::new(3).get(), 3);
}

#[test]
fn memory_store_release_removes_what_the_hold_alone_kept() {
    let log = MemoryLogStore::new("g", p(0), 2);
    for n in 0..7 {
        log.append(&record(n, None)).unwrap();
    }
    log.sync().unwrap();
    // Segments: (0,2] (2,4] (4,6] (6,7] active. No floor yet: nothing goes.
    let hold = log.place_hold(p(0)).unwrap();
    log.release_hold(hold).unwrap();
    assert_eq!(log.first_position(), p(0));
    let low = log.place_hold(p(1)).unwrap();
    let high = log.place_hold(p(3)).unwrap();
    assert_eq!(log.remove_segments(p(4)), Ok(0));
    log.release_hold(low).unwrap();
    assert_eq!(log.first_position(), p(2), "the higher hold keeps (2,4]");
    log.release_hold(high).unwrap();
    assert_eq!(log.first_position(), p(4), "(4,6] is above the floor");
    assert_eq!(read_all(&log, 4).unwrap().len(), 3);
}

#[test]
fn memory_store_release_on_a_failed_store_removes_nothing() {
    let log = MemoryLogStore::new("g", p(0), 2);
    for n in 0..5 {
        log.append(&record(n, None)).unwrap();
    }
    log.sync().unwrap();
    let hold = log.place_hold(p(0)).unwrap();
    assert_eq!(log.remove_segments(p(4)), Ok(0));
    log.fail_next_sync(std::io::ErrorKind::StorageFull);
    assert!(log.sync().is_err());
    log.release_hold(hold).unwrap();
    assert!(log.holds().is_empty());
    assert_eq!(log.first_position(), p(0));
}

#[test]
fn window_bytes_follow_its_entries_and_the_insert_bound_holds() {
    let mut window = IdempotencyWindow::with_capacity(20);
    assert_eq!(window.allocated_bytes(), 0);
    for n in 1..=100u64 {
        let entry = WindowEntry {
            key: format!("key-{n}"),
            request_digest: vec![0; 32],
            position: CommitPosition::new(n),
            outcomes: vec![1; (n % 7) as usize * 10],
        };
        let before = window.allocated_bytes();
        let bound = window.insert_bound(
            entry.key.len() as u64,
            entry.request_digest.len() as u64,
            entry.outcomes.len() as u64,
        );
        window.insert(entry).unwrap();
        let after = window.allocated_bytes();
        assert!(
            after.saturating_sub(before) <= bound,
            "{n}: {before} -> {after}, bound {bound}"
        );
    }
    let stored: u64 = window
        .iter()
        .map(|entry| {
            2 * entry.key.len() as u64
                + entry.request_digest.len() as u64
                + entry.outcomes.len() as u64
        })
        .sum();
    assert!(window.allocated_bytes() >= stored);
    // Equal entries, equal windows: the byte count is part of the content.
    let mut copy = IdempotencyWindow::with_capacity(20);
    for entry in window.iter() {
        copy.insert(entry.clone()).unwrap();
    }
    assert_eq!(copy, window);
}

#[test]
fn the_memory_log_keeps_epochs_like_a_stored_one() {
    let log = MemoryLogStore::new("g", p(0), 2);
    let epochs = [0, 2, 2, 5, 5];
    let mut expected = EpochHistory::new(p(0), 0);
    for (n, epoch) in (0..).zip(epochs) {
        let tagged = LogRecord {
            epoch,
            ..record(n, None)
        };
        log.append(&tagged).unwrap();
        expected.record(p(n), epoch);
    }
    assert_eq!(log.epochs(), expected);
    assert!(matches!(
        log.append(&record(5, None)),
        Err(WalError::InvalidRecord(_))
    ));
    log.sync().unwrap();
    assert_eq!(log.crash().epochs(), expected);
    assert_eq!(log.remove_segments(p(4)), Ok(2));
    assert_eq!(log.epochs(), EpochHistory::new(p(4), 5));
}
