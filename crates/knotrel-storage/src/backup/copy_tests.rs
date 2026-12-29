//! Tests of copying a graph's files into those of a new graph.

use std::collections::BTreeMap;
use std::path::PathBuf;

use super::*;
use crate::EdgeRecord;
use crate::image::{GraphConfig, GraphIdentity, LogicalImage, NodeRecord, SourceProgress};
use crate::local::{LocalStore, LocalStoreOptions};
use crate::testfs::TestDir;
use crate::wal::{IdempotencyWindow, LogRecord, WindowEntry};

const FROM: &str = "g_from";
const TO: &str = "g_to";

fn p(position: u64) -> CommitPosition {
    CommitPosition::new(position)
}

fn record(after: u64) -> LogRecord {
    LogRecord {
        before: p(after - 1),
        after: p(after),
        operations: format!("ops {after}").into_bytes(),
        idempotency: None,
        outcomes: format!("ok {after}").into_bytes(),
        epoch: 0,
    }
}

fn image(position: u64) -> LogicalImage {
    let identity = GraphIdentity {
        store_key: FROM.into(),
        graph_id: FROM.into(),
        ..GraphIdentity::default()
    };
    let config = GraphConfig {
        engine: "compact-bfs".into(),
        authority: "knotrel".into(),
        persistence: "wal".into(),
        ..GraphConfig::default()
    };
    let progress = SourceProgress {
        revision: position.to_string(),
        generation: 3,
        ..SourceProgress::default()
    };
    let nodes = (1..=4).map(|id| NodeRecord { id, active: true });
    LogicalImage::new(
        identity,
        config,
        progress,
        nodes,
        EdgeRecord::new(1, 2, true),
    )
    .unwrap()
}

/// Several records per segment, so logs have more than one.
fn small() -> LocalLogOptions {
    LocalLogOptions {
        segment_bytes: 256,
        ..LocalLogOptions::default()
    }
}

/// The source graph's directories: a log from `base` to `end`, and a
/// checkpoint at each of `checkpoints`.
fn source(base: u64, end: u64, checkpoints: &[u64]) -> TestDir {
    let dir = TestDir::new();
    let log = LocalLogStore::create(dir.0.join("wal"), FROM, p(base), small()).unwrap();
    for after in base + 1..=end {
        log.append(&record(after)).unwrap();
    }
    log.sync().unwrap();
    let store = LocalStore::open(dir.0.join("snapshots"), LocalStoreOptions::default()).unwrap();
    for &position in checkpoints {
        let mut window = IdempotencyWindow::new();
        let entry = WindowEntry {
            key: format!("k{position}"),
            request_digest: vec![7; 32],
            position: p(position),
            outcomes: b"ok".to_vec(),
        };
        window.insert(entry).unwrap();
        let state = CheckpointState {
            position: p(position),
            window,
        };
        store
            .publish_checkpoint(&state, &mut image(position).source())
            .unwrap();
    }
    dir
}

fn contents(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            found.extend(contents(&path));
        } else {
            found.insert(path.clone(), std::fs::read(&path).unwrap());
        }
    }
    found
}

/// Copies `source` into `to`, checking that the source does not change.
fn copy(source: &TestDir, to: &TestDir, shift: u64) -> Result<CopyReport, BackupError> {
    let before = contents(&source.0);
    let target = RestoreTarget {
        graph_id: TO,
        tenant_id: Some("acme"),
        position_shift: shift,
        generation: None,
    };
    let read = LocalStore::read_only(source.0.join("snapshots"), LocalStoreOptions::default());
    let new = LocalStore::open(to.0.join("snapshots"), LocalStoreOptions::default()).unwrap();
    let copied = copy_durable_graph(
        FROM,
        &source.0.join("wal"),
        &read,
        &target,
        &to.0.join("wal"),
        small(),
        &new,
    );
    assert_eq!(contents(&source.0), before);
    copied
}

/// The records of the copy in `to`, and its checkpoints' positions.
fn copied(to: &TestDir) -> (Vec<LogRecord>, Vec<u64>) {
    let (log, _) = LocalLogStore::open(to.0.join("wal"), TO, small()).unwrap();
    let mut records = Vec::new();
    log.read_from(log.first_position(), &mut |record| {
        records.push(record);
        Ok(())
    })
    .unwrap();
    let store = LocalStore::read_only(to.0.join("snapshots"), LocalStoreOptions::default());
    let infos = store.checkpoints().unwrap();
    for info in &infos {
        let mut collector = ImageCollector::new();
        let window = store.restore_checkpoint(info, TO, &mut collector).unwrap();
        assert_eq!(window.iter().next().unwrap().position, info.position);
        let header = collector.into_image().unwrap().header().clone();
        assert_eq!(header.identity.tenant_id.as_deref(), Some("acme"));
        assert_eq!(header.progress.revision, info.position.to_string());
    }
    (
        records,
        infos.iter().map(|info| info.position.get()).collect(),
    )
}

#[test]
fn a_copy_holds_the_newest_checkpoint_and_the_records_after_it() {
    // Without a checkpoint, from position zero; with two; at the log's end.
    for (base, checkpoints, from) in [
        (0, &[][..], 0),
        (0, &[4, 9][..], 9),
        (5, &[5, 9][..], 9),
        (0, &[20][..], 20),
    ] {
        let (source, to) = (source(base, 20, checkpoints), TestDir::new());
        let report = copy(&source, &to, 0).unwrap();
        assert_eq!((report.position, report.records), (20, 20 - from));
        assert_eq!(report.truncated_bytes, 0);
        let (records, positions) = copied(&to);
        assert_eq!(records, (from + 1..=20).map(record).collect::<Vec<_>>());
        let expected: Vec<u64> = checkpoints.last().copied().into_iter().collect();
        assert_eq!(positions, expected);
    }
}

#[test]
fn positions_are_shifted_and_an_overflow_writes_nothing() {
    let (source, to) = (source(0, 6, &[4]), TestDir::new());
    assert!(matches!(
        copy(&source, &to, u64::MAX),
        Err(BackupError::InvalidManifest(_))
    ));
    assert!(!to.0.join("wal").exists());
    assert_eq!(copy(&source, &to, 100).unwrap().position, 6);
    let (records, positions) = copied(&to);
    assert_eq!(positions, [104]);
    assert_eq!((records[0].before, records[1].after), (p(104), p(106)));
}

#[test]
fn an_unusable_newest_checkpoint_falls_back_to_the_one_before() {
    let (source, to) = (source(0, 12, &[4, 9]), TestDir::new());
    let newest = contents(&source.0.join("snapshots"))
        .into_keys()
        .rfind(|path| path.extension().is_some_and(|end| end == "knrs"))
        .unwrap();
    let mut bytes = std::fs::read(&newest).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xff;
    std::fs::write(&newest, bytes).unwrap();
    assert_eq!(copy(&source, &to, 0).unwrap().records, 8);
    assert_eq!(copied(&to).1, [4]);
}

#[test]
fn a_source_that_lost_records_is_refused_before_anything_is_written() {
    // The log ends before the newest checkpoint; it starts after zero and
    // no checkpoint covers its start.
    for (base, end, checkpoints) in [(0, 5, &[9][..]), (5, 9, &[][..]), (5, 9, &[3][..])] {
        let (source, to) = (source(base, end, checkpoints), TestDir::new());
        assert!(
            matches!(
                copy(&source, &to, 0),
                Err(BackupError::Log(WalError::PositionUnavailable { .. }))
            ),
            "{base} {end} {checkpoints:?}"
        );
        assert!(!to.0.join("wal").exists());
    }
}

#[test]
fn a_torn_tail_is_left_out_and_damage_before_it_refused() {
    let (source, to) = (source(0, 20, &[]), TestDir::new());
    let segments: Vec<PathBuf> = contents(&source.0.join("wal"))
        .into_keys()
        .filter(|path| path.extension().is_none_or(|end| end != "lock"))
        .collect();
    let last = segments.last().unwrap();
    let mut bytes = std::fs::read(last).unwrap();
    bytes.pop();
    std::fs::write(last, bytes).unwrap();
    let report = copy(&source, &to, 0).unwrap();
    assert_eq!((report.position, report.records), (19, 19));
    assert!(report.truncated_bytes > 0);

    assert!(segments.len() > 1);
    let mut bytes = std::fs::read(&segments[0]).unwrap();
    bytes.pop();
    std::fs::write(&segments[0], bytes).unwrap();
    let to = TestDir::new();
    assert!(matches!(
        copy(&source, &to, 0),
        Err(BackupError::Log(WalError::Corrupt { .. }))
    ));
    assert!(!to.0.join("wal").exists());
}

#[test]
fn a_snapshot_is_copied_under_the_new_identity() {
    let (from, to) = (TestDir::new(), TestDir::new());
    let source = LocalStore::open(&from.0, LocalStoreOptions::default()).unwrap();
    let new = LocalStore::open(&to.0, LocalStoreOptions::default()).unwrap();
    let target = RestoreTarget {
        graph_id: TO,
        tenant_id: None,
        position_shift: 0,
        generation: None,
    };
    assert_eq!(
        copy_snapshot_graph(FROM, &source, &target, &new),
        Err(BackupError::NothingToBackUp)
    );
    source.publish(&mut image(8).source()).unwrap();
    assert!(matches!(
        copy_snapshot_graph("g_other", &source, &target, &new),
        Err(BackupError::Store(StoreError::GraphMismatch { .. }))
    ));
    assert!(new.latest().unwrap().is_none());
    let report = copy_snapshot_graph(FROM, &source, &target, &new).unwrap();
    assert_eq!((report.generation, report.position), (3, 8));
    let header = new.latest().unwrap().unwrap().header;
    assert_eq!(header.identity.graph_id, TO);
    assert_eq!(header.progress.generation, 3);
}

/// The new graph starts a history of its own.
#[test]
fn a_copy_of_a_log_with_epochs_has_none() {
    let (source, to) = (source(0, 3, &[]), TestDir::new());
    let (log, _) = LocalLogStore::open(source.0.join("wal"), FROM, small()).unwrap();
    let tagged = LogRecord {
        epoch: 5,
        ..record(4)
    };
    log.append(&tagged).unwrap();
    log.sync().unwrap();
    drop(log);
    copy(&source, &to, 0).unwrap();
    assert_eq!(copied(&to).0, (1..=4).map(record).collect::<Vec<_>>());
}
