//! Tests of the local log store: recovery, torn tails, corruption and fault
//! injection at every file-system call.

use std::io::{ErrorKind, Write as _};

use super::*;
use crate::testfs::{FaultFs, Op, TestDir};
use crate::wal::IdempotencyStamp;

fn p(n: u64) -> CommitPosition {
    CommitPosition::new(n)
}

fn record(before: u64) -> LogRecord {
    LogRecord {
        before: p(before),
        after: p(before + 1),
        operations: format!("operations of batch {before}").into_bytes(),
        idempotency: before.is_multiple_of(2).then(|| IdempotencyStamp {
            key: format!("key-{before}"),
            request_digest: vec![before as u8; 32],
        }),
        outcomes: vec![before as u8; 5],
        epoch: 0,
    }
}

/// Small segments, so a few records span several of them.
fn small() -> LocalLogOptions {
    LocalLogOptions {
        segment_bytes: 200,
        ..LocalLogOptions::default()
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

fn segment_files(dir: &Path) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            path.file_name()
                .and_then(|name| name.to_str())
                .is_some_and(|name| parse_segment_name(name).is_some())
        })
        .collect();
    files.sort();
    files
}

/// Writes `count` records from position 0, synced, and returns the log's
/// directory.
fn written(count: u64, options: LocalLogOptions) -> TestDir {
    let dir = TestDir::new();
    let log = LocalLogStore::create(&dir.0, "g", p(0), options).unwrap();
    for n in 0..count {
        log.append(&record(n)).unwrap();
    }
    log.sync().unwrap();
    dir
}

#[test]
fn names_round_trip() {
    assert_eq!(segment_name(p(42)), "segment-00000000000000000042.knrw");
    assert_eq!(
        parse_segment_name(&segment_name(p(u64::MAX))),
        Some(p(u64::MAX))
    );
    assert_eq!(parse_segment_name("segment-42.knrw"), None);
    assert_eq!(
        parse_segment_name("segment-0000000000000000004x.knrw"),
        None
    );
    assert!(is_temp_name(&format!("{}.tmp", segment_name(p(3)))));
    assert!(!is_temp_name(&segment_name(p(3))));
}

#[test]
fn records_survive_reopening_across_segments() {
    let dir = written(12, small());
    let (log, report) = LocalLogStore::open(&dir.0, "g", small()).unwrap();
    assert_eq!(report.records, 12);
    assert_eq!((report.first, report.last), (p(0), p(12)));
    assert_eq!(report.truncated_bytes, 0);
    assert!(report.segments > 2, "{report:?}");
    assert_eq!(
        read_all(&log, 0).unwrap(),
        (0..12).map(record).collect::<Vec<_>>()
    );
    assert_eq!(read_all(&log, 7).unwrap().len(), 5);
    assert_eq!(read_all(&log, 12).unwrap().len(), 0);

    let segments = log.segments_from(p(0)).unwrap();
    assert_eq!(segments.len(), report.segments);
    assert!(segments.windows(2).all(|w| w[0].end == w[1].base));
    assert!(segments.iter().rev().skip(1).all(|s| !s.active));
    assert!(segments.last().unwrap().active);
    for segment in &segments {
        let len = fs::metadata(log.segment_path(segment)).unwrap().len();
        assert_eq!(len, segment.size_bytes);
    }
    // Appending continues where the log ended.
    log.append(&record(12)).unwrap();
    assert_eq!(log.durable_position(), p(12));
    assert_eq!(log.sync().unwrap(), p(13));
    assert_eq!(read_all(&log, 12).unwrap(), vec![record(12)]);
}

#[test]
fn create_and_open_refusals() {
    let dir = written(1, LocalLogOptions::default());
    assert_eq!(
        LocalLogStore::create(&dir.0, "g", p(0), LocalLogOptions::default()).err(),
        Some(WalError::Io {
            op: IoOp::Create,
            kind: ErrorKind::AlreadyExists
        })
    );
    let (log, _) = LocalLogStore::open(&dir.0, "g", LocalLogOptions::default()).unwrap();
    assert_eq!(
        LocalLogStore::open(&dir.0, "g", LocalLogOptions::default()).err(),
        Some(WalError::Locked)
    );
    drop(log);
    assert_eq!(
        LocalLogStore::open(&dir.0, "other", LocalLogOptions::default()).err(),
        Some(WalError::GraphMismatch {
            expected: "other".into(),
            found: "g".into()
        })
    );
    let missing = TestDir::new();
    assert_eq!(
        LocalLogStore::open(&missing.0, "g", LocalLogOptions::default()).err(),
        Some(WalError::NotFound)
    );
    fs::create_dir_all(&missing.0).unwrap();
    assert_eq!(
        LocalLogStore::open(&missing.0, "g", LocalLogOptions::default()).err(),
        Some(WalError::NotFound)
    );
    assert!(matches!(
        LocalLogStore::create(&missing.0, "", p(0), LocalLogOptions::default()),
        Err(WalError::InvalidRecord(_))
    ));
}

#[test]
fn appends_are_checked() {
    let dir = TestDir::new();
    let options = LocalLogOptions {
        max_record_bytes: 100,
        ..LocalLogOptions::default()
    };
    let log = LocalLogStore::create(&dir.0, "g", p(5), options).unwrap();
    assert_eq!(
        log.append(&record(4)),
        Err(WalError::PositionMismatch {
            expected: p(5),
            found: p(4)
        })
    );
    let mut big = record(5);
    big.operations = vec![0; 200];
    assert!(matches!(
        log.append(&big),
        Err(WalError::RecordTooLarge { limit: 100, .. })
    ));
    let mut invalid = record(5);
    invalid.after = p(5);
    assert!(matches!(
        log.append(&invalid),
        Err(WalError::InvalidRecord(_))
    ));
    assert!(!log.is_failed());
    log.append(&record(5)).unwrap();
    // Not synced: not readable, not durable.
    assert_eq!(log.durable_position(), p(5));
    assert_eq!(log.appended_position(), p(6));
    assert!(read_all(&log, 5).unwrap().is_empty());
    log.sync().unwrap();
    assert_eq!(read_all(&log, 5).unwrap(), vec![record(5)]);
    assert!(matches!(
        read_all(&log, 4),
        Err(WalError::PositionUnavailable { .. })
    ));
    // A lowered bound refuses to read the stored record rather than
    // truncating it.
    drop(log);
    let lowered = LocalLogOptions {
        max_record_bytes: 10,
        ..options
    };
    assert!(matches!(
        LocalLogStore::open(&dir.0, "g", lowered),
        Err(WalError::RecordTooLarge { limit: 10, .. })
    ));
    let (_, report) = LocalLogStore::open(&dir.0, "g", options).unwrap();
    assert_eq!(report.records, 1);
}

/// Every cut of the last record, and garbage after the last record, is a
/// torn tail: recovery truncates it, keeps every earlier record, and the log
/// continues from there.
#[test]
fn torn_tails_are_truncated() {
    let dir = written(3, LocalLogOptions::default());
    let file = segment_files(&dir.0).pop().unwrap();
    let full = fs::read(&file).unwrap();
    let frame = encode_record(&record(2)).len();
    let boundary = full.len() - frame;
    for cut in boundary..full.len() {
        fs::write(&file, &full[..cut]).unwrap();
        let (log, report) = LocalLogStore::open(&dir.0, "g", LocalLogOptions::default()).unwrap();
        assert_eq!(report.last, p(2), "cut at {cut}");
        assert_eq!(report.truncated_bytes, (cut - boundary) as u64);
        assert_eq!(fs::metadata(&file).unwrap().len(), boundary as u64);
        log.append(&record(2)).unwrap();
        log.sync().unwrap();
        assert_eq!(read_all(&log, 0).unwrap().len(), 3);
    }
    // Garbage (zeros, or random bytes) after the last record.
    for garbage in [vec![0u8; 40], b"not a frame at all, just noise".to_vec()] {
        let mut bytes = full.clone();
        bytes.extend(&garbage);
        fs::write(&file, &bytes).unwrap();
        let (_, report) = LocalLogStore::open(&dir.0, "g", LocalLogOptions::default()).unwrap();
        assert_eq!(report.last, p(3));
        assert_eq!(report.truncated_bytes, garbage.len() as u64);
    }
    // A damaged last record (checksum) is torn as well.
    let mut bytes = full;
    let last = bytes.len() - 1;
    bytes[last] ^= 0xFF;
    fs::write(&file, &bytes).unwrap();
    let (_, report) = LocalLogStore::open(&dir.0, "g", LocalLogOptions::default()).unwrap();
    assert_eq!(report.last, p(2));
}

/// An invalid record anywhere but the torn tail is corruption, and the log
/// refuses to open.
#[test]
fn corruption_outside_the_tail_is_refused() {
    // A damaged record in the middle of the last segment.
    let dir = written(3, LocalLogOptions::default());
    let file = segment_files(&dir.0).pop().unwrap();
    let mut bytes = fs::read(&file).unwrap();
    let header = encode_header(p(0), "g", None).len();
    bytes[header + 20] ^= 0x01; // inside the first record's body
    fs::write(&file, &bytes).unwrap();
    assert_eq!(
        LocalLogStore::open(&dir.0, "g", LocalLogOptions::default()).err(),
        Some(WalError::Corrupt {
            segment: p(0),
            offset: header as u64,
            kind: CorruptKind::Checksum
        })
    );

    // Any damage in an earlier segment, even a cut at its end.
    let dir = written(12, small());
    let files = segment_files(&dir.0);
    let first = fs::read(&files[0]).unwrap();
    fs::write(&files[0], &first[..first.len() - 3]).unwrap();
    assert!(matches!(
        LocalLogStore::open(&dir.0, "g", small()),
        Err(WalError::Corrupt { segment, kind: CorruptKind::Truncated, .. }) if segment == p(0)
    ));
    fs::write(&files[0], &first).unwrap();

    // A missing segment in the middle is a gap.
    let second = fs::read(&files[1]).unwrap();
    fs::remove_file(&files[1]).unwrap();
    assert!(matches!(
        LocalLogStore::open(&dir.0, "g", small()),
        Err(WalError::Corrupt {
            kind: CorruptKind::PositionGap,
            ..
        })
    ));
    fs::write(&files[1], &second).unwrap();

    // A damaged header, and a file whose name and header disagree.
    let mut damaged = second.clone();
    damaged[14] ^= 1;
    fs::write(&files[1], &damaged).unwrap();
    assert!(matches!(
        LocalLogStore::open(&dir.0, "g", small()),
        Err(WalError::Corrupt {
            kind: CorruptKind::HeaderChecksum,
            offset: 0,
            ..
        })
    ));
    fs::write(&files[1], &second).unwrap();
    fs::copy(&files[1], dir.0.join(segment_name(p(999)))).unwrap();
    assert!(matches!(
        LocalLogStore::open(&dir.0, "g", small()),
        Err(WalError::Corrupt {
            kind: CorruptKind::InvalidValue,
            ..
        })
    ));
    fs::remove_file(dir.0.join(segment_name(p(999)))).unwrap();
    assert_eq!(
        LocalLogStore::open(&dir.0, "g", small()).unwrap().1.records,
        12
    );

    // Corruption after opening is reported by reads.
    let (log, _) = LocalLogStore::open(&dir.0, "g", small()).unwrap();
    let mut bytes = fs::read(&files[0]).unwrap();
    let last = bytes.len() - 2;
    bytes[last] ^= 1;
    fs::write(&files[0], &bytes).unwrap();
    assert!(matches!(read_all(&log, 0), Err(WalError::Corrupt { .. })));
}

/// A read starts near the position asked for: its cost does not grow with what
/// the segment holds before, and it gives the same records from anywhere.
#[test]
fn a_read_does_not_go_through_the_segment_before_its_position() {
    const COUNT: u64 = 300;
    let options = LocalLogOptions::default();
    for epoch in [0, 7] {
        let large = |n: u64| LogRecord {
            operations: vec![n as u8; 1000],
            epoch,
            ..record(n)
        };
        let dir = TestDir::new();
        let log = LocalLogStore::create(&dir.0, "g", p(0), options).unwrap();
        for n in 0..COUNT {
            log.append(&large(n)).unwrap();
        }
        assert_eq!(read_all(&log, 0).unwrap(), [], "nothing is synced yet");
        log.sync().unwrap();
        let expected: Vec<LogRecord> = (0..COUNT).map(large).collect();
        let check = |log: &LocalLogStore| {
            assert_eq!(log.lock_state().last().marks.len(), 5);
            for from in 0..=COUNT {
                assert_eq!(read_all(log, from).unwrap(), expected[from as usize..]);
            }
        };
        check(&log);
        drop(log);
        // The same after the log was opened again.
        let (log, _) = LocalLogStore::open(&dir.0, "g", options).unwrap();
        check(&log);

        // Cut between two marks, and written on.
        log.set_aside_after(p(200)).unwrap().unwrap();
        assert_eq!(read_all(&log, 150).unwrap(), expected[150..200]);
        for n in 200..COUNT {
            log.append(&large(n)).unwrap();
        }
        log.sync().unwrap();
        check(&log);

        // What is before is not read: damage there is not noticed.
        let file = &segment_files(&dir.0)[0];
        let mut bytes = fs::read(file).unwrap();
        bytes[500] ^= 1;
        fs::write(file, &bytes).unwrap();
        assert!(matches!(read_all(&log, 0), Err(WalError::Corrupt { .. })));
        assert_eq!(read_all(&log, 299).unwrap(), expected[299..]);
    }
}

#[test]
fn leftover_temporary_segments_are_removed() {
    let dir = written(1, LocalLogOptions::default());
    let temp = dir.0.join(format!("{}{TEMP_SUFFIX}", segment_name(p(1))));
    fs::File::create(&temp)
        .unwrap()
        .write_all(b"partial")
        .unwrap();
    let (_, report) = LocalLogStore::open(&dir.0, "g", LocalLogOptions::default()).unwrap();
    assert_eq!(report.records, 1);
    assert!(!temp.exists());
}

#[test]
fn holds_and_retention() {
    let dir = written(12, small());
    let (log, _) = LocalLogStore::open(&dir.0, "g", small()).unwrap();
    let segments = log.segments_from(p(0)).unwrap();
    let count = segments.len();
    let second_end = segments[1].end;
    let hold = log.place_hold(segments[0].end).unwrap();
    assert_eq!(
        log.remove_segments(second_end).unwrap(),
        1,
        "the hold keeps the second"
    );
    assert_eq!(log.first_position(), segments[1].base);
    assert!(!log.segment_path(&segments[0]).exists());
    // Releasing the hold removes at once the segment it kept, for the last
    // floor, and nothing above that floor.
    log.release_hold(hold).unwrap();
    assert_eq!(log.release_hold(hold), Err(WalError::UnknownHold));
    assert!(!log.segment_path(&segments[1]).exists());
    assert_eq!(log.first_position(), second_end);
    assert_eq!(
        log.remove_segments(p(100)).unwrap(),
        count - 3,
        "never the active one"
    );
    assert_eq!(log.segments_from(p(0)).unwrap().len(), 1);
    assert!(matches!(
        log.place_hold(p(0)),
        Err(WalError::PositionUnavailable { .. })
    ));
    drop(log);
    let (log, report) = LocalLogStore::open(&dir.0, "g", small()).unwrap();
    assert_eq!(report.segments, 1);
    assert_eq!(report.last, p(12));
    assert_eq!(
        read_all(&log, report.first.get()).unwrap().len() as u64,
        report.records
    );
}

/// An I/O error at any call of an append, a sync or a segment roll fails the
/// store; reopening finds every synced record, and nothing beyond what was
/// appended.
#[test]
fn every_write_fault_fails_the_store_and_keeps_synced_records() {
    for op in [
        Op::Write,
        Op::Sync,
        Op::Create,
        Op::Rename,
        Op::SyncDir,
        Op::Append,
    ] {
        for skip in 0..12 {
            let dir = TestDir::new();
            let faults = FaultFs::default();
            let log =
                LocalLogStore::create_with(&dir.0, "g", p(0), small(), Box::new(faults.clone()))
                    .unwrap();
            faults.arm(op, skip, ErrorKind::StorageFull, false);
            let mut synced = p(0);
            let mut attempted = p(0);
            let mut error = None;
            for n in 0..10 {
                attempted = p(n + 1);
                let result = log.append(&record(n)).and_then(|_| log.sync());
                match result {
                    Ok(position) => synced = position,
                    Err(e) => {
                        error = Some(e);
                        break;
                    }
                }
            }
            let fired = !faults.pending();
            if !fired {
                assert_eq!(error, None);
                continue;
            }
            let Some(WalError::Io { op: failed, kind }) = error else {
                panic!("{op:?}/{skip}: {error:?}");
            };
            assert_eq!(kind, ErrorKind::StorageFull);
            assert_eq!(failed, op.io_op(), "{op:?}/{skip}");
            assert!(log.is_failed());
            assert_eq!(log.sync(), Err(WalError::Failed));
            assert_eq!(log.append(&record(attempted.get())), Err(WalError::Failed));
            assert_eq!(read_all(&log, 0), Err(WalError::Failed));
            drop(log);
            let (log, report) = LocalLogStore::open(&dir.0, "g", small()).unwrap();
            assert!(
                report.last >= synced && report.last <= attempted,
                "{op:?}/{skip}"
            );
            assert_eq!(read_all(&log, 0).unwrap().len() as u64, report.last.get());
        }
    }
}

/// A process death at every mutating file-system call of a workload (create,
/// appends, syncs, segment rolls, segment removal): after a restart the log
/// opens, holds every acknowledged record, and stays contiguous.
#[test]
fn a_crash_at_every_call_keeps_acknowledged_records() {
    for (crash_points, calls) in (0..).enumerate() {
        let dir = TestDir::new();
        let faults = FaultFs::default();
        faults.crash_after(calls);
        let mut acknowledged = None;
        let mut workload = || -> Result<(), WalError> {
            let log =
                LocalLogStore::create_with(&dir.0, "g", p(0), small(), Box::new(faults.clone()))?;
            acknowledged = Some(p(0));
            for n in 0..8 {
                log.append(&record(n))?;
                if n % 3 == 2 {
                    acknowledged = Some(log.sync()?);
                }
            }
            acknowledged = Some(log.sync()?);
            log.remove_segments(p(6))?;
            log.append(&record(8))?;
            acknowledged = Some(log.sync()?);
            Ok(())
        };
        let result = workload();
        if !faults.dead() {
            result.unwrap();
            assert!(crash_points > 20, "{crash_points}");
            return;
        }
        let Some(acknowledged) = acknowledged else {
            // Creation never returned: the graph was never created.
            continue;
        };
        let opened = LocalLogStore::open(&dir.0, "g", small());
        assert!(opened.is_ok(), "crash after {calls} calls: {opened:?}");
        let (log, report) = opened.unwrap();
        assert!(report.last >= acknowledged, "crash after {calls} calls");
        assert!(report.first <= p(6));
        let records = read_all(&log, report.first.get()).unwrap();
        assert_eq!(records.len() as u64, report.last.get() - report.first.get());
        assert!(records.windows(2).all(|w| w[0].after == w[1].before));
    }
}

#[test]
fn open_faults_are_reported() {
    let dir = written(3, LocalLogOptions::default());
    for op in [Op::List, Op::Open, Op::Append, Op::Sync] {
        let faults = FaultFs::default();
        faults.arm(op, 0, ErrorKind::PermissionDenied, false);
        let result = LocalLogStore::open_with(
            &dir.0,
            "g",
            LocalLogOptions::default(),
            Box::new(faults.clone()),
        );
        assert!(
            matches!(
                result,
                Err(WalError::Io {
                    kind: ErrorKind::PermissionDenied,
                    ..
                })
            ),
            "{op:?}: {result:?}"
        );
    }
    // A truncation that fails is reported, and the next open repairs it.
    let file = segment_files(&dir.0).pop().unwrap();
    let mut bytes = fs::read(&file).unwrap();
    bytes.extend([0u8; 9]);
    fs::write(&file, &bytes).unwrap();
    let faults = FaultFs::default();
    faults.arm(Op::Truncate, 0, ErrorKind::Other, false);
    assert!(matches!(
        LocalLogStore::open_with(&dir.0, "g", LocalLogOptions::default(), Box::new(faults)),
        Err(WalError::Io {
            op: IoOp::Truncate,
            ..
        })
    ));
    let (_, report) = LocalLogStore::open_with(
        &dir.0,
        "g",
        LocalLogOptions::default(),
        Box::new(FaultFs::default()),
    )
    .unwrap();
    assert_eq!(report.truncated_bytes, 9);
    assert_eq!(Op::Append.io_op(), IoOp::Open);
}

#[test]
fn removal_faults_leave_a_contiguous_log() {
    for op in [Op::Remove, Op::SyncDir] {
        let dir = written(12, small());
        let faults = FaultFs::default();
        let (log, _) =
            LocalLogStore::open_with(&dir.0, "g", small(), Box::new(faults.clone())).unwrap();
        faults.arm(op, 1, ErrorKind::Other, false);
        assert!(matches!(
            log.remove_segments(p(12)),
            Err(WalError::Io { .. })
        ));
        assert!(!log.is_failed(), "a removal error does not fail the log");
        let first = log.first_position();
        assert_eq!(
            read_all(&log, first.get()).unwrap().len() as u64,
            12 - first.get()
        );
        drop(log);
        let (log, report) = LocalLogStore::open(&dir.0, "g", small()).unwrap();
        assert_eq!(report.last, p(12));
        assert_eq!(
            read_all(&log, report.first.get()).unwrap().len() as u64,
            report.records
        );
    }
}

#[test]
fn accessors_describe_the_store() {
    let dir = written(2, small());
    let (log, _) = LocalLogStore::open(&dir.0, "g", small()).unwrap();
    assert_eq!(log.dir(), dir.0.as_path());
    assert_eq!(log.options(), &small());
    assert_eq!(log.graph_id(), "g");
    assert!(format!("{log:?}").contains("LocalLogStore"));
    assert!(log.holds().is_empty());
    let hold = log.place_hold(p(1)).unwrap();
    assert_eq!(log.holds(), vec![p(1)]);
    log.release_hold(hold).unwrap();
    assert!(log.holds().is_empty());
}

#[test]
fn lock_and_cleanup_errors_are_reported() {
    // A lock file that cannot be opened.
    let dir = TestDir::new();
    fs::create_dir_all(dir.0.join(LOCK_FILE)).unwrap();
    assert!(matches!(
        LocalLogStore::create(&dir.0, "g", p(0), small()),
        Err(WalError::Io { op: IoOp::Lock, .. })
    ));
    assert!(matches!(
        LocalLogStore::open(&dir.0, "g", small()),
        Err(WalError::Io { op: IoOp::Lock, .. })
    ));

    // A leftover temporary segment that cannot be removed, at creation and
    // at opening.
    let dir = TestDir::new();
    fs::create_dir_all(&dir.0).unwrap();
    let temp = dir.0.join(format!("{}{TEMP_SUFFIX}", segment_name(p(0))));
    fs::write(&temp, b"partial").unwrap();
    let faults = FaultFs::default();
    faults.arm(Op::Remove, 0, ErrorKind::PermissionDenied, false);
    assert!(matches!(
        LocalLogStore::create_with(&dir.0, "g", p(0), small(), Box::new(faults)),
        Err(WalError::Io {
            op: IoOp::Remove,
            ..
        })
    ));
    let dir = written(1, small());
    let temp = dir.0.join(format!("{}{TEMP_SUFFIX}", segment_name(p(1))));
    fs::write(&temp, b"partial").unwrap();
    let faults = FaultFs::default();
    faults.arm(Op::Remove, 0, ErrorKind::PermissionDenied, false);
    assert!(matches!(
        LocalLogStore::open_with(&dir.0, "g", small(), Box::new(faults)),
        Err(WalError::Io {
            op: IoOp::Remove,
            ..
        })
    ));
}

#[test]
fn a_gap_inside_a_segment_is_corrupt() {
    let dir = TestDir::new();
    fs::create_dir_all(&dir.0).unwrap();
    let mut bytes = encode_header(p(0), "g", None);
    bytes.extend(encode_record(&record(0)));
    let second = bytes.len() as u64;
    bytes.extend(encode_record(&record(5)));
    fs::write(dir.0.join(segment_name(p(0))), &bytes).unwrap();
    assert_eq!(
        LocalLogStore::open(&dir.0, "g", small()).err(),
        Some(WalError::Corrupt {
            segment: p(0),
            offset: second,
            kind: CorruptKind::PositionGap
        })
    );
}

/// A read fault anywhere while opening, including the look-ahead past a
/// damaged frame, is reported as an I/O error, never as a torn tail.
#[test]
fn read_faults_are_reported() {
    let dir = written(3, LocalLogOptions::default());
    let file = segment_files(&dir.0).pop().unwrap();
    let mut bytes = fs::read(&file).unwrap();
    let header = encode_header(p(0), "g", None).len();
    bytes[header + 20] ^= 0x01;
    fs::write(&file, &bytes).unwrap();
    let mut skip = 0;
    loop {
        let faults = FaultFs::default();
        faults.arm(Op::Read, skip, ErrorKind::PermissionDenied, false);
        let result = LocalLogStore::open_with(
            &dir.0,
            "g",
            LocalLogOptions::default(),
            Box::new(faults.clone()),
        );
        if faults.pending() {
            assert!(
                matches!(result, Err(WalError::Corrupt { .. })),
                "{result:?}"
            );
            break;
        }
        assert!(
            matches!(
                result,
                Err(WalError::Io {
                    op: IoOp::Read,
                    kind: ErrorKind::PermissionDenied
                })
            ),
            "read {skip}: {result:?}"
        );
        skip += 1;
    }

    // Reads after opening report open and read errors.
    let dir = written(3, small());
    let faults = FaultFs::default();
    let (log, _) =
        LocalLogStore::open_with(&dir.0, "g", small(), Box::new(faults.clone())).unwrap();
    for op in [Op::Open, Op::Read] {
        faults.arm(op, 0, ErrorKind::PermissionDenied, false);
        assert_eq!(
            read_all(&log, 0).err(),
            Some(WalError::Io {
                op: op.io_op(),
                kind: ErrorKind::PermissionDenied
            })
        );
    }
    assert_eq!(read_all(&log, 0).unwrap().len(), 3);
}

#[test]
fn releasing_a_hold_removes_only_what_it_alone_kept() {
    let dir = written(12, small());
    let (log, _) = LocalLogStore::open(&dir.0, "g", small()).unwrap();
    let segments = log.segments_from(p(0)).unwrap();
    assert!(segments.len() >= 4, "{segments:?}");
    // Before any floor is known, a release removes nothing.
    let hold = log.place_hold(p(0)).unwrap();
    log.release_hold(hold).unwrap();
    assert_eq!(log.first_position(), p(0));

    // Two holds: releasing the lower one leaves what the higher one keeps.
    let low = log.place_hold(p(0)).unwrap();
    let high = log.place_hold(segments[1].end).unwrap();
    assert_eq!(
        log.remove_segments(p(12)).unwrap(),
        0,
        "both holds keep all"
    );
    log.release_hold(low).unwrap();
    assert_eq!(log.first_position(), segments[1].end);
    assert!(!log.segment_path(&segments[1]).exists());
    assert!(log.segment_path(&segments[2]).exists());
    let kept = read_all(&log, segments[1].end.get()).unwrap();
    assert_eq!(kept.last().unwrap().after, p(12));

    // Moving a hold forward (place the new one, release the old one), as a
    // streaming transfer does, removes what is behind the new position.
    let moved = log.place_hold(segments[2].end).unwrap();
    log.release_hold(high).unwrap();
    assert_eq!(log.first_position(), segments[2].end);
    log.release_hold(moved).unwrap();
    assert_eq!(
        log.segments_from(p(0)).unwrap().len(),
        1,
        "never the active one"
    );

    // Recovery reads what is left.
    drop(log);
    let (log, report) = LocalLogStore::open(&dir.0, "g", small()).unwrap();
    assert_eq!(report.last, p(12));
    assert_eq!(report.segments, 1);
    assert_eq!(log.durable_position(), p(12));
}

#[test]
fn a_failed_removal_on_release_keeps_the_segments_and_is_retried() {
    let dir = written(12, small());
    let faults = FaultFs::default();
    let (log, _) =
        LocalLogStore::open_with(&dir.0, "g", small(), Box::new(faults.clone())).unwrap();
    let first_end = log.segments_from(p(0)).unwrap()[0].end;
    let hold = log.place_hold(p(0)).unwrap();
    assert_eq!(log.remove_segments(first_end).unwrap(), 0);
    faults.arm(Op::Remove, 0, ErrorKind::PermissionDenied, false);
    log.release_hold(hold).unwrap();
    assert!(log.holds().is_empty(), "the hold is released all the same");
    assert_eq!(log.first_position(), p(0));
    assert_eq!(log.remove_segments(first_end).unwrap(), 1);
    assert_eq!(log.first_position(), first_end);
}

#[test]
fn releasing_a_hold_on_a_failed_store_removes_nothing() {
    let dir = written(12, small());
    let faults = FaultFs::default();
    let (log, _) =
        LocalLogStore::open_with(&dir.0, "g", small(), Box::new(faults.clone())).unwrap();
    let first_end = log.segments_from(p(0)).unwrap()[0].end;
    let hold = log.place_hold(p(0)).unwrap();
    assert_eq!(log.remove_segments(first_end).unwrap(), 0);
    faults.arm(Op::Sync, 0, ErrorKind::StorageFull, false);
    // The append may sync a new segment's header itself.
    let failed = log.append(&record(12)).and_then(|_| log.sync());
    assert!(failed.is_err());
    assert_eq!(log.sync(), Err(WalError::Failed));
    log.release_hold(hold).unwrap();
    assert!(log.holds().is_empty(), "the hold is released all the same");
    drop(log);
    let files = segment_files(&dir.0);
    let (reopened, _) = LocalLogStore::open(&dir.0, "g", small()).unwrap();
    assert_eq!(reopened.first_position(), p(0), "no segment was removed");
    assert_eq!(segment_files(&dir.0), files);
}

/// Every file of `dir` with its bytes.
fn contents(dir: &Path) -> Vec<(PathBuf, Vec<u8>)> {
    let mut files: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .map(|path| (path.clone(), fs::read(path).unwrap()))
        .collect();
    files.sort();
    files
}

/// [`verify_log`] reports what an open would, and changes no file.
#[test]
fn verifying_a_log_finds_what_an_open_finds_and_changes_nothing() {
    let dir = written(12, small());
    let last = segment_files(&dir.0).pop().unwrap();
    // A torn tail: the last record cut short.
    let whole = fs::read(&last).unwrap();
    fs::write(&last, &whole[..whole.len() - 3]).unwrap();
    let before = contents(&dir.0);
    let verified = verify_log(&dir.0, "g", &small()).unwrap();
    assert_eq!(contents(&dir.0), before);
    assert_eq!((verified.first, verified.last), (p(0), p(11)));
    assert!(verified.truncated_bytes > 0);
    assert!(matches!(
        verify_log(&dir.0, "other", &small()),
        Err(WalError::GraphMismatch { .. })
    ));
    let (log, opened) = LocalLogStore::open(&dir.0, "g", small()).unwrap();
    assert_eq!(verified, opened);
    drop(log);
    // Damage outside the tail is refused, as by an open.
    let first = segment_files(&dir.0).remove(0);
    let mut damaged = fs::read(&first).unwrap();
    let middle = damaged.len() / 2;
    damaged[middle] ^= 1;
    fs::write(&first, damaged).unwrap();
    assert_eq!(
        verify_log(&dir.0, "g", &small()).err(),
        LocalLogStore::open(&dir.0, "g", small()).err()
    );
    assert!(verify_log(&dir.0, "g", &small()).is_err());
    assert_eq!(
        verify_log(dir.0.join("missing"), "g", &small()),
        Err(WalError::NotFound)
    );
}
