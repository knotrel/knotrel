//! Tests of logs whose records carry epochs, and of setting aside the end of
//! a replica's log.

use std::io::ErrorKind;

use super::*;
use crate::testfs::{FaultFs, Op, TestDir};
use crate::wal::{IdempotencyStamp, segment::EPOCH_SEGMENT_FORMAT_VERSION};

fn p(n: u64) -> CommitPosition {
    CommitPosition::new(n)
}

fn record(before: u64, epoch: u64) -> LogRecord {
    LogRecord {
        before: p(before),
        after: p(before + 1),
        operations: format!("operations of batch {before}").into_bytes(),
        idempotency: before.is_multiple_of(2).then(|| IdempotencyStamp {
            key: format!("key-{before}"),
            request_digest: vec![before as u8; 32],
        }),
        outcomes: vec![before as u8; 5],
        epoch,
    }
}

fn records(first: u64, epochs: &[u64]) -> Vec<LogRecord> {
    (first..).zip(epochs).map(|(n, &e)| record(n, e)).collect()
}

/// Two or three records per segment.
fn small() -> LocalLogOptions {
    LocalLogOptions {
        segment_bytes: 200,
        ..LocalLogOptions::default()
    }
}

fn read_all(log: &dyn LogStore, from: u64) -> Vec<LogRecord> {
    let mut records = Vec::new();
    log.read_from(p(from), &mut |record| {
        records.push(record);
        Ok(())
    })
    .unwrap();
    records
}

/// A synced log from position 0 with a record of each of `epochs`.
fn written(epochs: &[u64]) -> (TestDir, LocalLogStore) {
    let dir = TestDir::new();
    let log = LocalLogStore::create(&dir.0, "g", p(0), small()).unwrap();
    for record in records(0, epochs) {
        log.append(&record).unwrap();
    }
    log.sync().unwrap();
    (dir, log)
}

/// A copy of the log's files, cheaper than writing the log again.
fn copy_of(dir: &TestDir) -> TestDir {
    let copy = TestDir::new();
    fs::create_dir_all(&copy.0).unwrap();
    for entry in fs::read_dir(&dir.0).unwrap() {
        let path = entry.unwrap().path();
        fs::copy(&path, copy.0.join(path.file_name().unwrap())).unwrap();
    }
    copy
}

fn reopen(dir: &TestDir) -> Result<(LocalLogStore, RecoveryReport), WalError> {
    LocalLogStore::open(&dir.0, "g", small())
}

/// The format version of each segment file, in order.
fn versions(dir: &TestDir) -> Vec<u16> {
    let mut names: Vec<String> = fs::read_dir(&dir.0)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| parse_segment_name(name).is_some())
        .collect();
    names.sort();
    names
        .iter()
        .map(|name| {
            let bytes = fs::read(dir.0.join(name)).unwrap();
            u16::from_le_bytes([bytes[8], bytes[9]])
        })
        .collect()
}

/// The records kept in a file of [`LocalLogStore::set_aside_after`].
fn kept(file: &Path) -> (Option<u64>, Vec<LogRecord>) {
    let bytes = fs::read(file).unwrap();
    let mut reader = SegmentReader::new(&bytes[..], bytes.len() as u64, p(0));
    reader.header("g").unwrap();
    let mut records = Vec::new();
    while let Next::Record { record, .. } = reader.next(u64::MAX).unwrap() {
        records.push(record);
    }
    (reader.base_epoch(), records)
}

fn diverged_files(dir: &TestDir) -> Vec<PathBuf> {
    fs::read_dir(&dir.0)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| {
            let name = path.file_name().unwrap().to_str().unwrap();
            name.starts_with("diverged-") && name.ends_with(SEGMENT_SUFFIX)
        })
        .collect()
}

#[test]
fn epochs_survive_reopening_and_start_a_new_segment_version() {
    let epochs = [0, 0, 0, 3, 3, 3, 3, 7, 9, 9];
    let (dir, log) = written(&epochs);
    let expected = log.epochs();
    assert_eq!(
        expected.runs(),
        [(0, 0), (3, 3), (7, 7), (9, 8)].map(|(epoch, from)| crate::wal::EpochRun {
            epoch,
            from: p(from)
        })
    );
    assert_eq!(read_all(&log, 0), records(0, &epochs));
    drop(log);
    // The older format up to the first epoch, the newer one from there on.
    let versions = versions(&dir);
    let first = versions.iter().position(|&v| v == 2).unwrap();
    assert!(first > 0 && versions[first..].iter().all(|&v| v == 2));
    assert!(versions[..first].iter().all(|&v| v == 1));

    let (log, report) = reopen(&dir).unwrap();
    assert_eq!(report.last, p(10));
    assert_eq!(log.epochs(), expected);
    assert_eq!(read_all(&log, 0), records(0, &epochs));
    // Neither an older epoch nor none may follow, and the log stays usable.
    for epoch in [0, 8] {
        assert!(matches!(
            log.append(&record(10, epoch)),
            Err(WalError::InvalidRecord(_))
        ));
    }
    log.append(&record(10, 9)).unwrap();

    // Retention forgets the epochs of the records it removes, and a restart
    // finds the same.
    log.sync().unwrap();
    log.remove_segments(p(8)).unwrap();
    let first = log.first_position();
    assert!(first > p(3));
    let kept = log.epochs();
    assert_eq!(kept.runs()[0].from, first);
    assert_eq!(kept.epoch_at(first), expected.epoch_at(first));
    drop(log);
    assert_eq!(reopen(&dir).unwrap().0.epochs(), kept);
}

#[test]
fn an_empty_log_takes_an_epoch_in_place() {
    // From its first record: the empty segment is replaced, not followed.
    let (dir, log) = written(&[4]);
    assert_eq!(versions(&dir), [2]);
    assert_eq!(log.epochs().epoch_at(p(0)), 0);
    assert_eq!(log.epochs().epoch_at(p(1)), 4);
    assert!(matches!(
        log.set_base_epoch(4),
        Err(WalError::InvalidRecord(_))
    ));
    drop(log);

    // At its base, as after copying a checkpoint.
    let dir = TestDir::new();
    let log = LocalLogStore::create(&dir.0, "g", p(5), small()).unwrap();
    log.set_base_epoch(0).unwrap();
    assert_eq!(versions(&dir), [1]);
    log.set_base_epoch(6).unwrap();
    drop(log);
    let (log, report) = reopen(&dir).unwrap();
    assert_eq!((report.first, report.records), (p(5), 0));
    assert_eq!(log.epochs(), EpochHistory::new(p(5), 6));
    assert!(log.append(&record(5, 5)).is_err());
    log.append(&record(5, 6)).unwrap();
    log.sync().unwrap();
    drop(log);
    let (log, _) = reopen(&dir).unwrap();
    assert_eq!(read_all(&log, 5), records(5, &[6]));

    // A failure to replace the segment fails the store.
    let dir = TestDir::new();
    let faults = FaultFs::default();
    let log =
        LocalLogStore::create_with(&dir.0, "g", p(5), small(), Box::new(faults.clone())).unwrap();
    faults.arm(Op::Rename, 0, ErrorKind::Other, false);
    assert!(matches!(log.set_base_epoch(6), Err(WalError::Io { .. })));
    assert_eq!(log.set_base_epoch(6), Err(WalError::Failed));
    drop(log);
    assert_eq!(reopen(&dir).unwrap().0.epochs().last_epoch(), 0);
}

/// A crash at every call while a log takes its first epoch leaves a log that
/// opens and holds every synced record.
#[test]
fn a_crash_while_the_first_epoch_is_written_loses_nothing() {
    for untagged in [0, 2] {
        for calls in 0.. {
            let dir = TestDir::new();
            let faults = FaultFs::default();
            let log =
                LocalLogStore::create_with(&dir.0, "g", p(0), small(), Box::new(faults.clone()))
                    .unwrap();
            for record in records(0, &vec![0; untagged]) {
                log.append(&record).unwrap();
            }
            log.sync().unwrap();
            faults.crash_after(calls);
            let done = log
                .append(&record(untagged as u64, 5))
                .and_then(|_| log.sync());
            let finished = !faults.dead();
            drop(log);
            let (log, _) = reopen(&dir).unwrap();
            let found = read_all(&log, 0);
            let mut all = records(0, &vec![0; untagged]);
            all.push(record(untagged as u64, 5));
            assert!(all.starts_with(&found) && found.len() >= untagged);
            if finished {
                assert_eq!(done, Ok(p(untagged as u64 + 1)));
                assert_eq!(found, all);
                break;
            }
        }
    }
}

#[test]
fn headers_and_records_that_disagree_on_epochs_are_corrupt() {
    let header = |base, epoch| encode_header(p(base), "g", epoch);
    let frame = |before, epoch| encode_record(&record(before, epoch));
    let corrupt = |files: &[(u64, Vec<u8>)]| {
        let dir = TestDir::new();
        fs::create_dir_all(&dir.0).unwrap();
        for (base, bytes) in files {
            fs::write(dir.0.join(segment_name(p(*base))), bytes).unwrap();
        }
        match reopen(&dir) {
            Err(WalError::Corrupt { kind, .. }) => Some(kind),
            Ok(_) => None,
            Err(other) => panic!("{other}"),
        }
    };
    let first = [header(0, Some(0)), frame(0, 3)].concat();
    assert_eq!(corrupt(&[(0, first.clone())]), None);
    assert_eq!(
        corrupt(&[(0, first.clone()), (1, header(1, Some(3)))]),
        None
    );
    let invalid = Some(CorruptKind::InvalidValue);
    // The next segment starts at another epoch, or at none.
    for epoch in [None, Some(0), Some(2), Some(4)] {
        assert_eq!(
            corrupt(&[(0, first.clone()), (1, header(1, epoch))]),
            invalid
        );
    }
    // Epochs decrease inside a segment.
    let decreasing = [first.clone(), frame(1, 2)].concat();
    assert_eq!(corrupt(&[(0, decreasing)]), invalid);
    // An epoch in a segment of version 1.
    let old = [header(0, None), frame(0, 3)].concat();
    assert_eq!(corrupt(&[(0, old)]), Some(CorruptKind::UnknownFlags));
    // Every damaged or missing byte of the header's epoch part.
    let whole = header(0, Some(9));
    for at in header(0, None).len()..whole.len() {
        let mut damaged = whole.clone();
        damaged[at] ^= 1;
        assert_eq!(corrupt(&[(0, damaged)]), Some(CorruptKind::HeaderChecksum));
        assert_eq!(
            corrupt(&[(0, whole[..at].to_vec())]),
            Some(CorruptKind::Truncated)
        );
    }
    // Apart from the version and its checksum, version 2 starts like
    // version 1, so an older release names the version it cannot read.
    let shared = header(0, None).len();
    let crc = crate::crc::crc32c(&whole[..shared - 4]);
    assert_eq!(whole[shared - 4..shared], crc.to_le_bytes());
    assert_eq!(whole[8..10], EPOCH_SEGMENT_FORMAT_VERSION.to_le_bytes());
}

/// At every position of a log over several segments, with and without
/// epochs: the log keeps the records before it, the file has the others, and
/// a new leader's records follow.
#[test]
fn setting_aside_splits_the_log_at_any_position() {
    for epochs in [[0; 9], [0, 0, 1, 1, 1, 4, 4, 4, 4], [2; 9]] {
        let all = records(0, &epochs);
        for at in 0..=9_usize {
            let (dir, log) = written(&epochs);
            let epoch_there = log.epochs().epoch_at(p(at as u64));
            let taken = log.set_aside_after(p(at as u64)).unwrap();
            if at == 9 {
                assert_eq!(taken, None);
                assert!(diverged_files(&dir).is_empty());
                continue;
            }
            let taken = taken.unwrap();
            assert_eq!((taken.from, taken.to), (p(at as u64), p(9)));
            assert_eq!(taken.records, 9 - at as u64);
            let (base, others) = kept(&taken.file);
            assert_eq!(others, all[at..]);
            assert_eq!(base, (epochs[8] > 0).then_some(epoch_there));
            assert_eq!(diverged_files(&dir), [taken.file]);

            assert_eq!(log.durable_position(), p(at as u64));
            assert_eq!(read_all(&log, 0), all[..at]);
            assert_eq!(log.epochs().last_epoch(), epoch_there);
            log.append(&record(at as u64, 8)).unwrap();
            log.sync().unwrap();
            let history = log.epochs();
            drop(log);
            let (log, _) = reopen(&dir).unwrap();
            let mut expected = all[..at].to_vec();
            expected.push(record(at as u64, 8));
            assert_eq!(read_all(&log, 0), expected, "{epochs:?} at {at}");
            assert_eq!(log.epochs(), history);
        }
    }
}

#[test]
fn setting_aside_refuses_what_it_cannot_split() {
    let (dir, log) = written(&[1; 6]);
    let mut wide = record(6, 1);
    wide.after = p(9);
    log.append(&wide).unwrap();
    let hold = log.place_hold(p(4)).unwrap();
    assert!(matches!(
        log.set_aside_after(p(3)),
        Err(WalError::InvalidRecord(_))
    ));
    log.release_hold(hold).unwrap();
    // Inside a record.
    assert_eq!(
        log.set_aside_after(p(7)),
        Err(WalError::InvalidRecord(RECORD_AT.into()))
    );
    assert_eq!(
        log.set_aside_after(p(10)),
        Err(WalError::PositionUnavailable {
            requested: p(10),
            first: p(0),
            last: p(9)
        })
    );
    // Nothing changed.
    assert!(!log.is_failed());
    assert_eq!(read_all(&log, 0).len(), 7);
    assert_eq!(
        fs::read_dir(&dir.0).unwrap().count(),
        versions(&dir).len() + 1
    );
    // Records that were not synced yet are kept too.
    log.append(&record(9, 2)).unwrap();
    let taken = log.set_aside_after(p(6)).unwrap().unwrap();
    assert_eq!(kept(&taken.file).1, [wide, record(9, 2)]);
}

/// A crash at every call: the log opens, still holds everything up to the
/// position, and no record is missing from the log and the files together.
/// Calling again finishes the work.
#[test]
fn a_crash_while_setting_aside_loses_no_record() {
    let epochs = [1, 1, 1, 1, 2, 2, 2, 2, 2, 2];
    let all = records(0, &epochs);
    let at = 3;
    let mut second_files = 0;
    let (template, log) = written(&epochs);
    drop(log);
    for calls in 0.. {
        let dir = copy_of(&template);
        let faults = FaultFs::default();
        let (log, _) =
            LocalLogStore::open_with(&dir.0, "g", small(), Box::new(faults.clone())).unwrap();
        faults.crash_after(calls);
        let result = log.set_aside_after(p(at));
        let finished = !faults.dead();
        drop(log);
        assert_eq!(result.is_ok(), finished);

        let (log, report) = reopen(&dir).unwrap();
        let found = read_all(&log, 0);
        assert!(all.starts_with(&found), "crash after {calls} calls");
        assert!(report.last >= p(at));
        let saved: Vec<LogRecord> = diverged_files(&dir)
            .iter()
            .flat_map(|file| kept(file).1)
            .collect();
        let missing = all
            .iter()
            .filter(|record| !found.contains(record) && !saved.contains(record));
        assert_eq!(missing.count(), 0, "crash after {calls} calls");

        log.set_aside_after(p(at)).unwrap();
        assert_eq!(read_all(&log, 0), all[..at as usize]);
        assert!(
            diverged_files(&dir)
                .iter()
                .any(|f| kept(f).1 == all[at as usize..])
        );
        second_files += usize::from(diverged_files(&dir).len() > 1);
        if finished {
            break;
        }
    }
    assert!(second_files > 0, "a crash between two segments was covered");
}

/// A fault that does not kill the process: before the file is durable the
/// log stays as it was and usable; later the store is failed.
#[test]
fn faults_while_setting_aside_are_reported() {
    let (template, log) = written(&[1; 8]);
    drop(log);
    for op in [
        Op::Open,
        Op::Read,
        Op::Create,
        Op::Write,
        Op::Rename,
        Op::SyncDir,
        Op::Remove,
        Op::Append,
        Op::Truncate,
    ] {
        for skip in 0.. {
            let dir = copy_of(&template);
            let faults = FaultFs::default();
            let (log, _) =
                LocalLogStore::open_with(&dir.0, "g", small(), Box::new(faults.clone())).unwrap();
            faults.arm(op, skip, ErrorKind::Other, false);
            let result = log.set_aside_after(p(2));
            if faults.pending() {
                assert!(skip > 0 && result.is_ok(), "{op:?} was never called");
                break;
            }
            assert!(matches!(result, Err(WalError::Io { .. })), "{op:?} {skip}");
            if log.is_failed() {
                assert_eq!(log.set_aside_after(p(2)), Err(WalError::Failed));
            } else {
                assert_eq!(read_all(&log, 0).len(), 8);
            }
            drop(log);
            let (log, _) = reopen(&dir).unwrap();
            log.set_aside_after(p(2)).unwrap();
            assert_eq!(read_all(&log, 0), records(0, &[1; 2]));
        }
    }
}
