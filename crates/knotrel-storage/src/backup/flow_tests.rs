//! Tests of taking and reading backups against the log and checkpoint
//! stores.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Barrier};

use super::read::read_backup_with;
use super::take::{take_durable_backup_with, take_snapshot_backup_with};
use super::*;
use crate::checkpoint::{CheckpointInfo, CheckpointState, CheckpointStore};
use crate::error::{IoOp, StoreError};
use crate::fsio::RealFs;
use crate::image::{
    GraphConfig, GraphIdentity, ImageCollector, ImageSink, ImageSource, LogicalImage, NodeRecord,
    SourceProgress,
};
use crate::local::{LocalStore, LocalStoreOptions};
use crate::store::{PublishReport, SnapshotId, SnapshotInfo, SnapshotStore};
use crate::testfs::{FaultFs, Op, TestDir};
use crate::wal::{
    CommitPosition, HoldId, IdempotencyStamp, IdempotencyWindow, LogRecord, LogStore,
    MemoryLogStore, SegmentInfo, WalError, WindowEntry,
};
use crate::{EdgeRecord, ImageLimits};

pub(super) const GRAPH: &str = "g_backup";

pub(super) fn p(position: u64) -> CommitPosition {
    CommitPosition::new(position)
}

/// A new, existing temporary directory.
pub(super) fn temp() -> TestDir {
    let dir = TestDir::new();
    fs::create_dir_all(&dir.0).unwrap();
    dir
}

/// The record that moves the log from `before` to `after`.
fn record(before: u64, after: u64) -> LogRecord {
    LogRecord {
        before: p(before),
        after: p(after),
        operations: format!("ops {before}->{after}").into_bytes(),
        idempotency: after.is_multiple_of(2).then(|| IdempotencyStamp {
            key: format!("k{after}"),
            request_digest: vec![after as u8; 32],
        }),
        outcomes: format!("ok {after}").into_bytes(),
        epoch: 0,
    }
}

/// Appends and syncs records one position apart up to `to`.
pub(super) fn grow(log: &dyn LogStore, to: u64) -> Vec<LogRecord> {
    let mut appended = Vec::new();
    while log.appended_position().get() < to {
        let before = log.appended_position().get();
        let record = record(before, before + 1);
        log.append(&record).unwrap();
        appended.push(record);
    }
    log.sync().unwrap();
    appended
}

pub(super) fn durable_record() -> BackupGraphRecord {
    BackupGraphRecord {
        graph_id: GRAPH.into(),
        tenant_id: Some("acme".into()),
        created_at_ms: 1,
        revision: 1,
        engine: "compact-bfs".into(),
        authority: "knotrel".into(),
        persistence: "wal".into(),
        residency: "resident".into(),
        ..BackupGraphRecord::default()
    }
}

pub(super) fn request(id: &str, record: BackupGraphRecord) -> BackupRequest {
    BackupRequest {
        backup_id: id.into(),
        writer_version: env!("CARGO_PKG_VERSION").into(),
        record,
    }
}

/// The graph image at a position, with the given authority and persistence.
fn image(
    marker: u64,
    authority: &str,
    persistence: &str,
    progress: SourceProgress,
) -> LogicalImage {
    let identity = GraphIdentity {
        graph_id: GRAPH.into(),
        tenant_id: Some("acme".into()),
        ..GraphIdentity::default()
    };
    let config = GraphConfig {
        engine: "compact-bfs".into(),
        authority: authority.into(),
        persistence: persistence.into(),
        ..GraphConfig::default()
    };
    let nodes = (1..=marker).map(|id| NodeRecord { id, active: true });
    let edges = EdgeRecord::new(1, 2, true);
    LogicalImage::new(identity, config, progress, nodes, edges).unwrap()
}

fn window_at(position: u64) -> IdempotencyWindow {
    let mut window = IdempotencyWindow::new();
    window
        .insert(WindowEntry {
            key: format!("k{position}"),
            request_digest: vec![7; 32],
            position: p(position),
            outcomes: b"ok".to_vec(),
        })
        .unwrap();
    window
}

/// A durable graph: a checkpoint store with a checkpoint at `checkpoint`,
/// and a log grown to `end`, three records per segment.
pub(super) struct Durable {
    _dir: TestDir,
    pub(super) checkpoints: LocalStore,
    pub(super) log: MemoryLogStore,
    image: LogicalImage,
    records: Vec<LogRecord>,
}

pub(super) fn durable_graph(checkpoint: u64, end: u64) -> Durable {
    let dir = temp();
    let checkpoints =
        LocalStore::open(dir.0.join("snapshots"), LocalStoreOptions::default()).unwrap();
    let log = MemoryLogStore::new(GRAPH, p(0), 3);
    let mut records = grow(&log, checkpoint);
    let image = image(
        checkpoint.max(2),
        "knotrel",
        "wal",
        SourceProgress::default(),
    );
    let state = CheckpointState {
        position: p(checkpoint),
        window: window_at(checkpoint),
    };
    checkpoints
        .publish_checkpoint(&state, &mut image.source())
        .unwrap();
    records.extend(grow(&log, end));
    Durable {
        _dir: dir,
        checkpoints,
        log,
        image,
        records,
    }
}

/// Reads a backup set fully into memory.
fn restore(dir: &Path) -> (RestoredBackup, LogicalImage, Vec<LogRecord>) {
    let mut collector = ImageCollector::new();
    let mut records = Vec::new();
    let restored = read_backup(
        dir,
        &ImageLimits::default(),
        &mut collector,
        &mut |record| {
            records.push(record);
            Ok(())
        },
    )
    .unwrap();
    (restored, collector.into_image().unwrap(), records)
}

#[test]
fn a_durable_backup_restores_exactly_its_end_position() {
    let graph = durable_graph(5, 12);
    let root = temp();
    let report = take_durable_backup(
        &root.0,
        &request("b-1", durable_record()),
        &graph.checkpoints,
        &graph.log,
    )
    .unwrap();
    let manifest = &report.manifest;
    assert_eq!(
        (manifest.checkpoint_position, manifest.end_position),
        (5, 12)
    );
    assert_eq!(report.records, 7);
    assert_eq!(report.dir, root.0.join("b-1"));
    // Copies end where the log's segments end (every 3 records), and at E.
    let bounds: Vec<_> = manifest.files[1..]
        .iter()
        .map(|f| f.role.segment().unwrap())
        .collect();
    assert_eq!(manifest.files[0].role.segment(), None);
    assert_eq!(bounds, [(5, 6), (6, 9), (9, 12)]);
    assert_eq!(
        report.bytes_written,
        manifest.files.iter().map(|f| f.length).sum::<u64>()
    );
    assert!(graph.log.holds().is_empty(), "the hold is released");

    assert!(verify_backup_set(&report.dir).is_ok());
    let (restored, image, records) = restore(&report.dir);
    assert_eq!(image, graph.image);
    assert_eq!(records, graph.records[5..12]);
    assert_eq!(restored.records, 7);
    assert_eq!(restored.window, Some(window_at(5)));
    assert_eq!(restored.bytes_read, report.bytes_written);
    assert_eq!(
        verify_backup(&report.dir, &ImageLimits::default()).unwrap(),
        restored
    );
}

/// The epochs of a replicated graph's log stay out of its backups, which keep
/// the format every release in the window reads.
#[test]
fn a_backup_of_a_log_with_epochs_has_none() {
    let graph = durable_graph(5, 8);
    let tagged = LogRecord {
        epoch: 3,
        ..record(8, 9)
    };
    graph.log.append(&tagged).unwrap();
    graph.log.sync().unwrap();
    let root = temp();
    let report = take_durable_backup(
        &root.0,
        &request("b-1", durable_record()),
        &graph.checkpoints,
        &graph.log,
    )
    .unwrap();
    let segments = &report.manifest.files[1..];
    assert!(segments.iter().all(|file| file.format_version == 1));
    let (_, _, records) = restore(&report.dir);
    assert_eq!(records[..3], graph.records[5..8]);
    assert_eq!(records[3..], [record(8, 9)]);
}

#[test]
fn a_backup_at_the_checkpoint_has_no_segment() {
    let graph = durable_graph(4, 4);
    let root = temp();
    let report = take_durable_backup(
        &root.0,
        &request("b-1", durable_record()),
        &graph.checkpoints,
        &graph.log,
    )
    .unwrap();
    assert_eq!(report.manifest.files.len(), 1);
    assert_eq!(report.records, 0);
    let (restored, image, records) = restore(&report.dir);
    assert_eq!(image, graph.image);
    assert!(records.is_empty());
    assert_eq!(restored.header.identity.graph_id, GRAPH);
}

/// A log that commits more records the first time it is read, as a writer
/// would while a backup copies.
#[derive(Debug)]
struct RacingLog {
    inner: MemoryLogStore,
    extra: u64,
    raced: AtomicBool,
}

impl LogStore for RacingLog {
    fn graph_id(&self) -> &str {
        self.inner.graph_id()
    }
    fn first_position(&self) -> CommitPosition {
        self.inner.first_position()
    }
    fn appended_position(&self) -> CommitPosition {
        self.inner.appended_position()
    }

    fn epochs(&self) -> crate::wal::EpochHistory {
        self.inner.epochs()
    }
    fn durable_position(&self) -> CommitPosition {
        self.inner.durable_position()
    }
    fn append(&self, record: &LogRecord) -> Result<CommitPosition, WalError> {
        self.inner.append(record)
    }
    fn sync(&self) -> Result<CommitPosition, WalError> {
        self.inner.sync()
    }
    fn segments_from(&self, position: CommitPosition) -> Result<Vec<SegmentInfo>, WalError> {
        self.inner.segments_from(position)
    }
    fn read_from(
        &self,
        position: CommitPosition,
        visit: &mut dyn FnMut(LogRecord) -> Result<(), WalError>,
    ) -> Result<CommitPosition, WalError> {
        if !self.raced.swap(true, Ordering::SeqCst) {
            let to = self.inner.appended_position().get() + self.extra;
            grow(&self.inner, to);
        }
        self.inner.read_from(position, visit)
    }
    fn place_hold(&self, position: CommitPosition) -> Result<HoldId, WalError> {
        self.inner.place_hold(position)
    }
    fn release_hold(&self, hold: HoldId) -> Result<(), WalError> {
        self.inner.release_hold(hold)
    }
    fn holds(&self) -> Vec<CommitPosition> {
        self.inner.holds()
    }
    fn remove_segments(&self, floor: CommitPosition) -> Result<usize, WalError> {
        self.inner.remove_segments(floor)
    }
}

/// Maintainer test of 2026-12-02: writes committed while the backup copies
/// are not in it, and the backup restores exactly E.
#[test]
fn writes_during_the_copy_are_not_in_the_backup() {
    let graph = durable_graph(5, 12);
    let log = RacingLog {
        inner: graph.log,
        extra: 4,
        raced: AtomicBool::new(false),
    };
    let root = temp();
    let report = take_durable_backup(
        &root.0,
        &request("b-1", durable_record()),
        &graph.checkpoints,
        &log,
    )
    .unwrap();
    assert_eq!(log.durable_position(), p(16), "the writer went on");
    assert_eq!(report.manifest.end_position, 12);
    let (_, image, records) = restore(&report.dir);
    assert_eq!(image, graph.image);
    assert_eq!(records, graph.records[5..12]);
    assert!(log.holds().is_empty());
}

/// The same with a real writer thread committing during the backup: the
/// backup restores a contiguous prefix of the log ending exactly at E.
#[test]
fn a_backup_with_a_concurrent_writer_restores_exactly_e() {
    let graph = durable_graph(5, 12);
    let log = Arc::new(graph.log);
    let start = Arc::new(Barrier::new(2));
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (log, start, stop) = (Arc::clone(&log), Arc::clone(&start), Arc::clone(&stop));
        std::thread::spawn(move || {
            start.wait();
            let mut written = 0;
            while !stop.load(Ordering::SeqCst) && written < 2_000 {
                let to = log.appended_position().get() + 1;
                grow(log.as_ref(), to);
                written += 1;
            }
        })
    };
    let root = temp();
    start.wait();
    let report = take_durable_backup(
        &root.0,
        &request("b-1", durable_record()),
        &graph.checkpoints,
        log.as_ref(),
    )
    .unwrap();
    stop.store(true, Ordering::SeqCst);
    writer.join().unwrap();

    let end = report.manifest.end_position;
    assert!(end >= 12 && end <= log.durable_position().get());
    let (_, image, records) = restore(&report.dir);
    assert_eq!(image, graph.image);
    let mut expected = Vec::new();
    log.read_from(p(5), &mut |record| {
        if record.after.get() <= end {
            expected.push(record);
        }
        Ok(())
    })
    .unwrap();
    assert_eq!(records, expected);
    assert_eq!(records.last().map(|r| r.after.get()), Some(end));
}

/// A checkpoint store whose restore answers `NotFound` a number of times,
/// as if retention removed the checkpoint after a newer publication.
struct VanishingCheckpoints<'a> {
    inner: &'a LocalStore,
    misses: AtomicUsize,
    /// Answers `Locked` instead.
    locked: AtomicBool,
}

impl CheckpointStore for VanishingCheckpoints<'_> {
    fn publish_checkpoint(
        &self,
        state: &CheckpointState,
        source: &mut dyn ImageSource,
    ) -> Result<PublishReport, StoreError> {
        self.inner.publish_checkpoint(state, source)
    }
    fn checkpoints(&self) -> Result<Vec<CheckpointInfo>, StoreError> {
        self.inner.checkpoints()
    }
    fn restore_checkpoint(
        &self,
        info: &CheckpointInfo,
        expected_graph_id: &str,
        sink: &mut dyn ImageSink,
    ) -> Result<IdempotencyWindow, StoreError> {
        if self.locked.load(Ordering::SeqCst) {
            return Err(StoreError::Locked);
        }
        if self.misses.load(Ordering::SeqCst) > 0 {
            self.misses.fetch_sub(1, Ordering::SeqCst);
            return Err(StoreError::NotFound);
        }
        self.inner.restore_checkpoint(info, expected_graph_id, sink)
    }
}

#[test]
fn a_checkpoint_removed_by_retention_is_looked_up_again() {
    let graph = durable_graph(5, 8);
    let root = temp();
    let store = VanishingCheckpoints {
        inner: &graph.checkpoints,
        misses: AtomicUsize::new(2),
        locked: AtomicBool::new(false),
    };
    let report = take_durable_backup(
        &root.0,
        &request("b-1", durable_record()),
        &store,
        &graph.log,
    )
    .unwrap();
    assert_eq!(report.manifest.checkpoint_position, 5);
    assert!(graph.log.holds().is_empty());

    store.misses.store(usize::MAX / 2, Ordering::SeqCst);
    assert_eq!(
        take_durable_backup(
            &root.0,
            &request("b-2", durable_record()),
            &store,
            &graph.log
        ),
        Err(BackupError::Store(StoreError::NotFound))
    );
    store.locked.store(true, Ordering::SeqCst);
    assert_eq!(
        take_durable_backup(
            &root.0,
            &request("b-3", durable_record()),
            &store,
            &graph.log
        ),
        Err(BackupError::Store(StoreError::Locked))
    );
    assert!(graph.log.holds().is_empty());
    assert!(!root.0.join("b-2").exists(), "a failed set is removed");
}

#[test]
fn durable_backups_refuse_bad_requests_before_writing() {
    let graph = durable_graph(3, 5);
    let root = temp();
    let take = |id: &str, record| {
        take_durable_backup(
            &root.0,
            &request(id, record),
            &graph.checkpoints,
            &graph.log,
        )
    };

    let mut other = durable_record();
    other.graph_id = "g_other".into();
    assert!(matches!(
        take("b-1", other),
        Err(BackupError::InvalidManifest(_))
    ));
    let mut external = durable_record();
    external.authority = "external".into();
    external.persistence = "snapshot".into();
    assert!(matches!(
        take("b-1", external),
        Err(BackupError::InvalidManifest(_))
    ));
    assert_eq!(
        take("../b", durable_record()),
        Err(BackupError::InvalidBackupId)
    );
    assert!(!root.0.join("b-1").exists());

    take("b-1", durable_record()).unwrap();
    assert_eq!(
        take("b-1", durable_record()),
        Err(BackupError::AlreadyExists)
    );
    assert!(
        verify_backup_set(&root.0.join("b-1")).is_ok(),
        "never overwritten"
    );
}

#[test]
fn a_graph_without_a_checkpoint_has_nothing_to_back_up() {
    let dir = temp();
    let checkpoints =
        LocalStore::open(dir.0.join("snapshots"), LocalStoreOptions::default()).unwrap();
    let log = MemoryLogStore::new(GRAPH, p(0), 3);
    grow(&log, 4);
    let root = temp();
    assert_eq!(
        take_durable_backup(
            &root.0,
            &request("b-1", durable_record()),
            &checkpoints,
            &log
        ),
        Err(BackupError::NothingToBackUp)
    );
    assert!(!root.0.join("b-1").exists());
}

/// A log that misbehaves on demand around a [`MemoryLogStore`].
#[derive(Debug)]
struct OddLog {
    inner: MemoryLogStore,
    /// Reported instead of the real durable position.
    durable: Option<u64>,
    /// Records after this position are not delivered by `read_from`.
    deliver_up_to: Option<u64>,
}

impl LogStore for OddLog {
    fn graph_id(&self) -> &str {
        self.inner.graph_id()
    }
    fn first_position(&self) -> CommitPosition {
        self.inner.first_position()
    }
    fn appended_position(&self) -> CommitPosition {
        self.inner.appended_position()
    }

    fn epochs(&self) -> crate::wal::EpochHistory {
        self.inner.epochs()
    }
    fn durable_position(&self) -> CommitPosition {
        self.durable
            .map_or_else(|| self.inner.durable_position(), p)
    }
    fn append(&self, record: &LogRecord) -> Result<CommitPosition, WalError> {
        self.inner.append(record)
    }
    fn sync(&self) -> Result<CommitPosition, WalError> {
        self.inner.sync()
    }
    fn segments_from(&self, position: CommitPosition) -> Result<Vec<SegmentInfo>, WalError> {
        self.inner.segments_from(position)
    }
    fn read_from(
        &self,
        position: CommitPosition,
        visit: &mut dyn FnMut(LogRecord) -> Result<(), WalError>,
    ) -> Result<CommitPosition, WalError> {
        let limit = self.deliver_up_to;
        self.inner.read_from(position, &mut |record| {
            if limit.is_some_and(|limit| record.after.get() > limit) {
                Ok(())
            } else {
                visit(record)
            }
        })
    }
    fn place_hold(&self, position: CommitPosition) -> Result<HoldId, WalError> {
        self.inner.place_hold(position)
    }
    fn release_hold(&self, hold: HoldId) -> Result<(), WalError> {
        self.inner.release_hold(hold)
    }
    fn holds(&self) -> Vec<CommitPosition> {
        self.inner.holds()
    }
    fn remove_segments(&self, floor: CommitPosition) -> Result<usize, WalError> {
        self.inner.remove_segments(floor)
    }
}

#[test]
fn a_log_that_cannot_give_every_record_up_to_e_fails_the_backup() {
    let graph = durable_graph(5, 9);
    let root = temp();
    let take = |id: &str, log: &dyn LogStore| {
        take_durable_backup(
            &root.0,
            &request(id, durable_record()),
            &graph.checkpoints,
            log,
        )
    };

    let behind = OddLog {
        inner: MemoryLogStore::new(GRAPH, p(0), 3),
        durable: Some(4),
        deliver_up_to: None,
    };
    grow(&behind.inner, 9);
    assert!(matches!(
        take("b-1", &behind),
        Err(BackupError::Log(WalError::PositionUnavailable { .. }))
    ));

    let short = OddLog {
        inner: MemoryLogStore::new(GRAPH, p(0), 3),
        durable: None,
        deliver_up_to: Some(7),
    };
    grow(&short.inner, 9);
    assert!(matches!(
        take("b-2", &short),
        Err(BackupError::Log(WalError::PositionUnavailable { .. }))
    ));
    assert!(short.holds().is_empty());

    // A failed log: every call after the failure returns `Failed`.
    graph.log.fail_next_append(io::ErrorKind::Other);
    assert!(graph.log.append(&record(9, 10)).is_err());
    assert_eq!(
        take("b-3", &graph.log),
        Err(BackupError::Log(WalError::Failed))
    );
    for id in ["b-1", "b-2", "b-3"] {
        assert!(!root.0.join(id).exists(), "{id} removed");
    }
}

/// Every write step of a backup can fail: the error is reported with its
/// operation, the hold is released and the incomplete set removed.
#[test]
fn every_write_fault_fails_the_backup_cleanly() {
    let graph = durable_graph(5, 12);
    let mut fired = 0;
    for op in [Op::Create, Op::Write, Op::Sync, Op::SyncDir, Op::Rename] {
        for skip in 0.. {
            let root = temp();
            let faults = FaultFs::default();
            faults.arm(op, skip, io::ErrorKind::StorageFull, false);
            let result = take_durable_backup_with(
                &faults,
                &root.0,
                &request("b-1", durable_record()),
                &graph.checkpoints,
                &graph.log,
            );
            if faults.pending() {
                result.unwrap();
                break;
            }
            fired += 1;
            match result {
                Err(BackupError::Io {
                    op: found, kind, ..
                }) => {
                    assert_eq!(found, op.io_op(), "{op:?} {skip}");
                    assert_eq!(kind, io::ErrorKind::StorageFull, "{op:?} {skip}");
                }
                other => panic!("{op:?} {skip}: {other:?}"),
            }
            assert!(graph.log.holds().is_empty());
            assert!(!root.0.join("b-1").exists(), "{op:?} {skip}");
        }
    }
    assert!(fired > 20, "only {fired} faults");
}

fn snapshot_record() -> BackupGraphRecord {
    BackupGraphRecord {
        authority: "external".into(),
        persistence: "snapshot".into(),
        ..durable_record()
    }
}

fn progress(revision: &str) -> SourceProgress {
    SourceProgress {
        generation: 2,
        revision: revision.into(),
        source_id: Some("orders-db".into()),
        source_epoch: Some("e1".into()),
        source_position: Some("0/16B3740".into()),
        delivery_sequence: 42,
    }
}

fn snapshot_store(revision: &str) -> (TestDir, LocalStore, LogicalImage) {
    let dir = temp();
    let store = LocalStore::open(&dir.0, LocalStoreOptions::default()).unwrap();
    let image = image(3, "external", "snapshot", progress(revision));
    store.publish(&mut image.source()).unwrap();
    (dir, store, image)
}

#[test]
fn a_snapshot_backup_records_its_source_position() {
    let (_dir, store, image) = snapshot_store("42");
    let root = temp();
    let report = take_snapshot_backup(&root.0, &request("s-1", snapshot_record()), &store).unwrap();
    let manifest = &report.manifest;
    assert_eq!(manifest.kind, BackupKind::ExternalSnapshot);
    assert_eq!(
        (manifest.checkpoint_position, manifest.end_position),
        (42, 42)
    );
    let source = manifest.source.as_ref().unwrap();
    assert_eq!(source.source_position.as_deref(), Some("0/16B3740"));
    assert_eq!(
        source.snapshot_sequence,
        store.latest().unwrap().unwrap().id.get()
    );
    assert_eq!(report.records, 0);

    let (restored, restored_image, records) = restore(&report.dir);
    assert_eq!(restored_image, image);
    assert!(records.is_empty());
    assert_eq!(restored.window, None);
    assert_eq!(restored.header.progress, progress("42"));
}

/// A snapshot store whose restore answers `NotFound` a number of times.
struct VanishingSnapshots<'a> {
    inner: &'a LocalStore,
    misses: AtomicUsize,
    /// Answers `Locked` instead.
    locked: AtomicBool,
}

impl SnapshotStore for VanishingSnapshots<'_> {
    fn publish(&self, source: &mut dyn ImageSource) -> Result<PublishReport, StoreError> {
        self.inner.publish(source)
    }
    fn latest(&self) -> Result<Option<SnapshotInfo>, StoreError> {
        self.inner.latest()
    }
    fn restore(
        &self,
        id: SnapshotId,
        sink: &mut dyn ImageSink,
    ) -> Result<SnapshotInfo, StoreError> {
        if self.locked.load(Ordering::SeqCst) {
            return Err(StoreError::Locked);
        }
        if self.misses.load(Ordering::SeqCst) > 0 {
            self.misses.fetch_sub(1, Ordering::SeqCst);
            return Err(StoreError::NotFound);
        }
        self.inner.restore(id, sink)
    }
    fn prune(&self, keep: std::num::NonZeroUsize) -> Result<usize, StoreError> {
        self.inner.prune(keep)
    }
    fn delete_all(&self) -> Result<(), StoreError> {
        self.inner.delete_all()
    }
}

#[test]
fn snapshot_backups_refuse_what_they_cannot_record() {
    let root = temp();
    let (_dir, store, _) = snapshot_store("42");

    assert!(matches!(
        take_snapshot_backup(&root.0, &request("s-1", durable_record()), &store),
        Err(BackupError::InvalidManifest(_))
    ));
    let mut other = snapshot_record();
    other.graph_id = "g_other".into();
    assert!(matches!(
        take_snapshot_backup(&root.0, &request("s-1", other), &store),
        Err(BackupError::InvalidManifest(_))
    ));

    let (_huge_dir, huge, _) = snapshot_store(&"9".repeat(30));
    assert!(matches!(
        take_snapshot_backup(&root.0, &request("s-1", snapshot_record()), &huge),
        Err(BackupError::InvalidManifest(_))
    ));

    let empty_dir = temp();
    let empty = LocalStore::open(&empty_dir.0, LocalStoreOptions::default()).unwrap();
    assert_eq!(
        take_snapshot_backup(&root.0, &request("s-1", snapshot_record()), &empty),
        Err(BackupError::NothingToBackUp)
    );

    let vanishing = VanishingSnapshots {
        inner: &store,
        misses: AtomicUsize::new(1),
        locked: AtomicBool::new(false),
    };
    take_snapshot_backup(&root.0, &request("s-1", snapshot_record()), &vanishing).unwrap();
    vanishing.misses.store(usize::MAX / 2, Ordering::SeqCst);
    assert_eq!(
        take_snapshot_backup(&root.0, &request("s-2", snapshot_record()), &vanishing),
        Err(BackupError::Store(StoreError::NotFound))
    );
    vanishing.locked.store(true, Ordering::SeqCst);
    assert_eq!(
        take_snapshot_backup(&root.0, &request("s-2", snapshot_record()), &vanishing),
        Err(BackupError::Store(StoreError::Locked))
    );
    assert!(!root.0.join("s-2").exists());

    // A write fault while encoding the snapshot.
    let faults = FaultFs::default();
    faults.arm(Op::Write, 0, io::ErrorKind::StorageFull, false);
    assert!(matches!(
        take_snapshot_backup_with(&faults, &root.0, &request("s-3", snapshot_record()), &store),
        Err(BackupError::Io {
            op: IoOp::Write,
            ..
        })
    ));
    assert!(!root.0.join("s-3").exists());
}

/// Rewrites a backup set's manifest after its files were changed: lengths
/// and digests recomputed from disk, then `edit` applied. This forges a set
/// whose files all match their manifest, to reach the content checks.
fn reseal(dir: &Path, edit: impl FnOnce(&mut BackupManifest)) {
    let mut manifest = read_manifest(dir).unwrap();
    for file in &mut manifest.files {
        let bytes = fs::read(dir.join(&file.path)).unwrap();
        file.length = bytes.len() as u64;
        file.sha256 = Sha256Digest::of(&bytes);
    }
    edit(&mut manifest);
    fs::remove_file(dir.join(MANIFEST_FILE)).unwrap();
    fs::remove_file(dir.join(SHA256SUMS_FILE)).unwrap();
    publish_manifest(dir, &manifest).unwrap();
}

/// A fresh durable backup of positions 5 to 12 for a corruption test.
fn fresh_backup(root: &TestDir, id: &str) -> PathBuf {
    let graph = durable_graph(5, 12);
    take_durable_backup(
        &root.0,
        &request(id, durable_record()),
        &graph.checkpoints,
        &graph.log,
    )
    .unwrap()
    .dir
}

fn content_error(dir: &Path) -> String {
    match verify_backup(dir, &ImageLimits::default()) {
        Err(BackupError::CorruptContent { path, reason }) => format!("{path}: {reason}"),
        other => panic!("expected corrupt content, got {other:?}"),
    }
}

/// Maintainer test of 2026-12-02: a truncated segment is refused before any
/// replace could start, even when the manifest was rewritten to match it, so
/// the file-level checks pass: in a backup set a torn record is corruption.
#[test]
fn a_truncated_segment_is_refused_at_record_level() {
    let root = temp();
    let dir = fresh_backup(&root, "b-1");
    let last = dir.join(BackupManifest::segment_path(9));
    let bytes = fs::read(&last).unwrap();
    fs::write(&last, &bytes[..bytes.len() - 3]).unwrap();
    // File level first: length mismatch.
    assert!(matches!(
        verify_backup(&dir, &ImageLimits::default()),
        Err(BackupError::LengthMismatch { .. })
    ));
    reseal(&dir, |_| {});
    let error = content_error(&dir);
    assert!(error.contains("invalid record"), "{error}");
}

#[test]
fn segment_contents_must_match_the_manifest() {
    let root = temp();

    // A segment that stops at a record boundary before its recorded end.
    let dir = fresh_backup(&root, "b-1");
    let last = dir.join(BackupManifest::segment_path(9));
    let one = crate::wal::segment::encode_record(&record(9, 10));
    let header = crate::wal::segment::encode_header(p(9), GRAPH, None);
    let mut short = header.clone();
    short.extend_from_slice(&one);
    fs::write(&last, &short).unwrap();
    reseal(&dir, |_| {});
    assert!(content_error(&dir).contains("ends before its recorded end"));

    // A record that does not continue the log.
    let mut gap = header.clone();
    gap.extend_from_slice(&crate::wal::segment::encode_record(&record(10, 11)));
    fs::write(&last, &gap).unwrap();
    reseal(&dir, |_| {});
    assert!(content_error(&dir).contains("does not continue the log"));

    // A record after the end position (manifest says the copy ends at 12).
    let mut past = header.clone();
    for (before, after) in [(9, 10), (10, 11), (11, 13)] {
        past.extend_from_slice(&crate::wal::segment::encode_record(&record(before, after)));
    }
    fs::write(&last, &past).unwrap();
    reseal(&dir, |_| {});
    assert!(content_error(&dir).contains("after the end position"));

    // A segment header of another graph, and one with another base.
    let mut foreign = crate::wal::segment::encode_header(p(9), "g_other", None);
    foreign.extend_from_slice(&one);
    fs::write(&last, &foreign).unwrap();
    reseal(&dir, |_| {});
    assert!(content_error(&dir).contains("g_other"));
    let mut moved = crate::wal::segment::encode_header(p(8), GRAPH, None);
    moved.extend_from_slice(&one);
    fs::write(&last, &moved).unwrap();
    reseal(&dir, |_| {});
    assert!(content_error(&dir).contains("base"));
}

#[test]
fn checkpoint_contents_must_match_the_manifest() {
    let root = temp();
    let checkpoint_of = |state: Option<CheckpointState>, image: &LogicalImage| {
        let mut bytes = Vec::new();
        match state {
            Some(state) => {
                crate::checkpoint::encode_checkpoint(&state, &mut image.source(), &mut bytes)
                    .unwrap();
            }
            None => {
                crate::format::encode(&mut image.source(), &mut bytes).unwrap();
            }
        }
        bytes
    };
    let durable_image = image(5, "knotrel", "wal", SourceProgress::default());
    let at = |position| {
        Some(CheckpointState {
            position: p(position),
            window: IdempotencyWindow::new(),
        })
    };

    let dir = fresh_backup(&root, "b-1");
    let checkpoint = dir.join(CHECKPOINT_FILE);
    let original = fs::read(&checkpoint).unwrap();
    let mut damaged = original.clone();
    let middle = damaged.len() / 2;
    damaged[middle] ^= 0x40;
    fs::write(&checkpoint, &damaged).unwrap();
    reseal(&dir, |_| {});
    assert!(content_error(&dir).starts_with("checkpoint: "));

    for (state, image, needle) in [
        (at(4), durable_image.clone(), "recorded position"),
        (None, durable_image.clone(), "plain snapshot"),
        (
            at(5),
            image(5, "external", "snapshot", SourceProgress::default()),
            "authority or persistence",
        ),
    ] {
        fs::write(&checkpoint, checkpoint_of(state, &image)).unwrap();
        reseal(&dir, |_| {});
        let error = content_error(&dir);
        assert!(error.contains(needle), "{error}");
    }
    let mut foreign = durable_image.clone();
    let mut identity = foreign.header().identity.clone();
    identity.graph_id = "g_other".into();
    foreign = LogicalImage::new(
        identity,
        foreign.header().config.clone(),
        SourceProgress::default(),
        foreign.nodes().to_vec(),
        foreign.edges().to_vec(),
    )
    .unwrap();
    fs::write(&checkpoint, checkpoint_of(at(5), &foreign)).unwrap();
    reseal(&dir, |_| {});
    assert!(content_error(&dir).contains("another graph"));

    // Snapshot backups: a checkpoint instead of a snapshot, and a snapshot
    // whose source position differs from the manifest.
    let (_store_dir, store, image_42) = snapshot_store("42");
    let dir = take_snapshot_backup(&root.0, &request("s-1", snapshot_record()), &store)
        .unwrap()
        .dir;
    let checkpoint = dir.join(CHECKPOINT_FILE);
    fs::write(&checkpoint, checkpoint_of(at(42), &image_42)).unwrap();
    reseal(&dir, |_| {});
    assert!(content_error(&dir).contains("not a plain snapshot"));
    let moved = image(3, "external", "snapshot", progress("43"));
    fs::write(&checkpoint, checkpoint_of(None, &moved)).unwrap();
    reseal(&dir, |_| {});
    assert!(content_error(&dir).contains("source position"));
}

#[test]
fn reading_reports_file_level_failures_and_stops_on_visit_errors() {
    let root = temp();
    let dir = fresh_backup(&root, "b-1");
    let limits = ImageLimits::default();

    // A visit error stops the reading and is returned as is.
    let mut seen = 0;
    let result = read_backup(&dir, &limits, &mut ImageCollector::new(), &mut |_| {
        seen += 1;
        Err(BackupError::InvalidBackupId)
    });
    assert_eq!(result, Err(BackupError::InvalidBackupId));
    assert_eq!(seen, 1);

    // A limit of the sink is the caller's policy, not corruption.
    let tight = ImageLimits {
        max_nodes: Some(1),
        max_edges: None,
    };
    assert!(matches!(
        verify_backup(&dir, &tight),
        Err(BackupError::Store(StoreError::LimitExceeded { .. }))
    ));

    // Open and read failures, on the checkpoint and on a segment.
    for (op, skip, expected) in [
        (Op::Open, 1, IoOp::Open),
        (Op::Read, 1, IoOp::Read),
        (Op::Open, 2, IoOp::Open),
        (Op::Read, 40, IoOp::Read),
    ] {
        let faults = FaultFs::default();
        faults.arm(op, skip, io::ErrorKind::PermissionDenied, false);
        let result = read_backup_with(
            &faults,
            &dir,
            &limits,
            &mut ImageCollector::new(),
            &mut |_| Ok(()),
        );
        assert!(
            matches!(result, Err(BackupError::Io { op: found, .. }) if found == expected),
            "{op:?} {skip}: {result:?}"
        );
    }

    // A digest that does not match, on the checkpoint and on a segment.
    for path in [CHECKPOINT_FILE.to_owned(), BackupManifest::segment_path(6)] {
        let dir = fresh_backup(&root, &format!("d-{}", path.len()));
        let mut bytes = fs::read(dir.join(&path)).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        fs::write(dir.join(&path), &bytes).unwrap();
        assert_eq!(
            verify_backup(&dir, &limits),
            Err(BackupError::DigestMismatch { path: path.clone() })
        );
    }

    // A missing segment.
    fs::remove_file(dir.join(BackupManifest::segment_path(6))).unwrap();
    assert_eq!(
        verify_backup(&dir, &limits),
        Err(BackupError::MissingFile {
            path: BackupManifest::segment_path(6)
        })
    );
    let _ = RealFs;
}

#[test]
fn catalog_records_convert_to_backup_records() {
    let graph = crate::catalog::CatalogGraph {
        graph_id: GRAPH.into(),
        tenant_id: Some("acme".into()),
        created_at_ms: 9,
        revision: 4,
        engine: "compact-bfs".into(),
        authority: "knotrel".into(),
        persistence: "wal".into(),
        residency: "resident".into(),
        name: Some("orders".into()),
        description: Some("d".into()),
        environment: Some("prod".into()),
        metadata: [("team".to_owned(), "graph".to_owned())].into(),
        lifecycle: crate::catalog::GraphLifecycle::Active,
        ownership: None,
    };
    let record = BackupGraphRecord::from(&graph);
    assert_eq!(record.graph_id, GRAPH);
    assert_eq!(record.revision, 4);
    assert_eq!(record.environment.as_deref(), Some("prod"));
    assert_eq!(record.metadata, graph.metadata);
}

#[test]
fn new_errors_name_what_failed() {
    let cases = [
        (
            BackupError::CorruptContent {
                path: "checkpoint".into(),
                reason: "bad".into(),
            },
            "checkpoint is corrupt: bad",
        ),
        (BackupError::NothingToBackUp, "no published checkpoint"),
        (BackupError::Log(WalError::Failed), "could not read the log"),
        (BackupError::Store(StoreError::NotFound), "checkpoint store"),
    ];
    for (error, needle) in cases {
        assert!(error.to_string().contains(needle), "{error}");
    }
    use std::error::Error;
    assert!(BackupError::Log(WalError::Failed).source().is_some());
    assert!(BackupError::Store(StoreError::NotFound).source().is_some());
    assert!(BackupError::NothingToBackUp.source().is_none());
}

/// Records larger than the write buffer reach the file while they are
/// copied, not only when it is flushed: a fault there fails the backup too.
#[test]
fn a_write_fault_while_copying_large_records_fails_the_backup() {
    let graph = durable_graph(2, 2);
    for position in 2..4 {
        let mut big = record(position, position + 1);
        big.operations = vec![position as u8; 100 * 1024];
        graph.log.append(&big).unwrap();
    }
    graph.log.sync().unwrap();
    let take = |fs: &FaultFs, root: &TestDir| {
        take_durable_backup_with(
            fs,
            &root.0,
            &request("b-1", durable_record()),
            &graph.checkpoints,
            &graph.log,
        )
    };
    let probe = temp();
    let checkpoint_len = take(&FaultFs::default(), &probe).unwrap().manifest.files[0].length;
    // The fault file system writes at most 7 bytes a call: skip the
    // checkpoint's writes and some of the first record's.
    let skip = usize::try_from(checkpoint_len.div_ceil(7)).unwrap() + 100;
    let root = temp();
    let faults = FaultFs::default();
    faults.arm(Op::Write, skip, io::ErrorKind::StorageFull, false);
    let result = take(&faults, &root);
    assert!(
        matches!(
            result,
            Err(BackupError::Io {
                op: IoOp::Write,
                kind: io::ErrorKind::StorageFull,
                ..
            })
        ),
        "{result:?}"
    );
    assert!(!root.0.join("b-1").exists());
    assert!(graph.log.holds().is_empty());
}

/// A read failure anywhere in the checkpoint or a segment is reported as an
/// I/O error with its operation, never as corruption.
#[test]
fn every_read_fault_is_an_io_error() {
    let root = temp();
    let dir = fresh_backup(&root, "b-1");
    let mut fired = 0;
    for skip in 0.. {
        let faults = FaultFs::default();
        faults.arm(Op::Read, skip, io::ErrorKind::PermissionDenied, false);
        let result = read_backup_with(
            &faults,
            &dir,
            &ImageLimits::default(),
            &mut ImageCollector::new(),
            &mut |_| Ok(()),
        );
        if faults.pending() {
            result.unwrap();
            break;
        }
        fired += 1;
        assert!(
            matches!(
                result,
                Err(BackupError::Io {
                    op: IoOp::Read,
                    kind: io::ErrorKind::PermissionDenied,
                    ..
                })
            ),
            "{skip}: {result:?}"
        );
    }
    assert!(fired > 4, "only {fired} faults");
}

/// Reads a durable graph's files back: the newest checkpoint (with the
/// graph ID it must carry) and every record of the log after it.
fn read_graph(
    checkpoints: &LocalStore,
    log: &dyn LogStore,
    graph_id: &str,
) -> (
    CheckpointInfo,
    LogicalImage,
    IdempotencyWindow,
    Vec<LogRecord>,
) {
    let info = checkpoints.checkpoints().unwrap().remove(0);
    let mut collector = ImageCollector::new();
    let window = checkpoints
        .restore_checkpoint(&info, graph_id, &mut collector)
        .unwrap();
    let mut records = Vec::new();
    log.read_from(info.position, &mut |record| {
        records.push(record);
        Ok(())
    })
    .unwrap();
    (info, collector.into_image().unwrap(), window, records)
}

fn target(graph_id: &str, shift: u64) -> RestoreTarget<'_> {
    RestoreTarget {
        graph_id,
        tenant_id: Some("acme"),
        position_shift: shift,
        generation: None,
    }
}

#[test]
fn a_durable_backup_materializes_under_a_new_identity() {
    let graph = durable_graph(5, 12);
    let root = temp();
    let report = take_durable_backup(
        &root.0,
        &request("b-1", durable_record()),
        &graph.checkpoints,
        &graph.log,
    )
    .unwrap();
    let out = temp();
    let checkpoints =
        LocalStore::open(out.0.join("snapshots"), LocalStoreOptions::default()).unwrap();
    let log = MemoryLogStore::new("g_new", checkpoint_base(&report.manifest, 0).unwrap(), 3);
    let restored = materialize_durable_backup(
        &report.dir,
        &ImageLimits::default(),
        &target("g_new", 0),
        &checkpoints,
        &log,
    )
    .unwrap();
    assert_eq!(
        (restored.checkpoint_position, restored.end_position),
        (5, 12)
    );
    assert_eq!(restored.records, 7);
    assert_eq!(restored.bytes_read, 2 * report.bytes_written);
    assert_eq!(log.durable_position(), p(12));

    let (info, image, window, records) = read_graph(&checkpoints, &log, "g_new");
    assert_eq!(info.position, p(5));
    assert_eq!(image.nodes(), graph.image.nodes());
    assert_eq!(image.edges(), graph.image.edges());
    assert_eq!(image.header().identity.graph_id, "g_new");
    assert_eq!(image.header().identity.store_key, b"g_new");
    assert_eq!(image.header().progress.revision, "5");
    assert_eq!(window, window_at(5));
    assert_eq!(records, graph.records[5..12]);
    // The old identity is refused by the new checkpoint.
    let mut sink = ImageCollector::new();
    assert!(matches!(
        checkpoints.restore_checkpoint(&info, GRAPH, &mut sink),
        Err(StoreError::GraphMismatch { .. })
    ));
}

#[test]
fn a_shifted_materialization_moves_every_position_and_nothing_else() {
    let graph = durable_graph(5, 12);
    let root = temp();
    let report = take_durable_backup(
        &root.0,
        &request("b-1", durable_record()),
        &graph.checkpoints,
        &graph.log,
    )
    .unwrap();
    let out = temp();
    let checkpoints = LocalStore::open(&out.0, LocalStoreOptions::default()).unwrap();
    // A replace of a graph at position 40: every position after 40.
    let shift = 40 + 1 - 5;
    let log = MemoryLogStore::new(GRAPH, checkpoint_base(&report.manifest, shift).unwrap(), 3);
    let restored = materialize_durable_backup(
        &report.dir,
        &ImageLimits::default(),
        &target(GRAPH, shift),
        &checkpoints,
        &log,
    )
    .unwrap();
    assert_eq!(
        (restored.checkpoint_position, restored.end_position),
        (41, 48)
    );
    let (info, image, window, records) = read_graph(&checkpoints, &log, GRAPH);
    assert_eq!(info.position, p(41));
    assert_eq!(image.header().progress.revision, "41");
    assert_eq!(
        window.iter().map(|e| e.position).collect::<Vec<_>>(),
        [p(41)]
    );
    let expected: Vec<LogRecord> = graph.records[5..12]
        .iter()
        .map(|r| LogRecord {
            before: p(r.before.get() + shift),
            after: p(r.after.get() + shift),
            ..r.clone()
        })
        .collect();
    assert_eq!(records, expected);
}

#[test]
fn materialization_refuses_before_writing_anything() {
    let graph = durable_graph(5, 12);
    let root = temp();
    let report = take_durable_backup(
        &root.0,
        &request("b-1", durable_record()),
        &graph.checkpoints,
        &graph.log,
    )
    .unwrap();
    let out = temp();
    let checkpoints = LocalStore::open(&out.0, LocalStoreOptions::default()).unwrap();
    let limits = ImageLimits::default();

    // A log that does not start at the checkpoint, and an overflowing shift.
    let wrong = MemoryLogStore::new("g_new", p(0), 3);
    assert!(matches!(
        materialize_durable_backup(
            &report.dir,
            &limits,
            &target("g_new", 0),
            &checkpoints,
            &wrong
        ),
        Err(BackupError::InvalidManifest(_))
    ));
    assert!(matches!(
        materialize_durable_backup(
            &report.dir,
            &limits,
            &target("g_new", u64::MAX),
            &checkpoints,
            &wrong
        ),
        Err(BackupError::InvalidManifest(_))
    ));

    // A truncated segment: refused by verification, before any write.
    let segment = report.dir.join(&report.manifest.files[2].path);
    let bytes = fs::read(&segment).unwrap();
    fs::write(&segment, &bytes[..bytes.len() - 3]).unwrap();
    let log = MemoryLogStore::new("g_new", p(5), 3);
    assert!(matches!(
        materialize_durable_backup(
            &report.dir,
            &limits,
            &target("g_new", 0),
            &checkpoints,
            &log
        ),
        Err(BackupError::LengthMismatch { .. })
    ));
    assert_eq!(log.appended_position(), p(5));
    assert!(checkpoints.checkpoints().unwrap().is_empty());

    // The wrong kind of backup.
    let (_dir, store, _) = snapshot_store("42");
    let snap = take_snapshot_backup(&root.0, &request("s-1", snapshot_record()), &store).unwrap();
    assert!(matches!(
        materialize_durable_backup(&snap.dir, &limits, &target("g_new", 0), &checkpoints, &log),
        Err(BackupError::InvalidManifest(_))
    ));
    fs::write(&segment, &bytes).unwrap();
    let snapshots = LocalStore::open(out.0.join("s"), LocalStoreOptions::default()).unwrap();
    assert!(matches!(
        materialize_snapshot_backup(&report.dir, &limits, &target("g_new", 0), &snapshots),
        Err(BackupError::InvalidManifest(_))
    ));
    assert!(snapshots.latest().unwrap().is_none());
}

#[test]
fn a_snapshot_backup_materializes_with_its_source_position() {
    let (_dir, store, image) = snapshot_store("42");
    let root = temp();
    let report = take_snapshot_backup(&root.0, &request("s-1", snapshot_record()), &store).unwrap();
    let out = temp();
    let snapshots = LocalStore::open(&out.0, LocalStoreOptions::default()).unwrap();
    let mut with_generation = target("g_new", 0);
    with_generation.generation = Some(9);
    let restored = materialize_snapshot_backup(
        &report.dir,
        &ImageLimits::default(),
        &with_generation,
        &snapshots,
    )
    .unwrap();
    assert_eq!((restored.end_position, restored.records), (42, 0));
    let latest = snapshots.latest().unwrap().unwrap();
    let mut collector = ImageCollector::new();
    snapshots.restore(latest.id, &mut collector).unwrap();
    let restored_image = collector.into_image().unwrap();
    assert_eq!(restored_image.nodes(), image.nodes());
    assert_eq!(restored_image.header().identity.graph_id, "g_new");
    assert_eq!(
        restored_image.header().progress,
        SourceProgress {
            generation: 9,
            ..progress("42")
        }
    );
}

/// Rewrites `dir`'s manifest after `change`, keeping it well formed.
fn rewrite_manifest(dir: &Path, change: impl FnOnce(&mut BackupManifest)) {
    let mut manifest = crate::backup::read_manifest(dir).unwrap();
    change(&mut manifest);
    fs::write(dir.join(MANIFEST_FILE), manifest.encode().unwrap()).unwrap();
}

#[test]
fn backups_of_newer_writers_or_formats_are_refused_before_any_file_is_read() {
    let graph = durable_graph(5, 12);
    let root = temp();
    let report = take_durable_backup(
        &root.0,
        &request("b-1", durable_record()),
        &graph.checkpoints,
        &graph.log,
    )
    .unwrap();
    let limits = ImageLimits::default();
    rewrite_manifest(&report.dir, |manifest| {
        manifest.writer_version = "99.0.0".into();
    });
    let newer = verify_backup(&report.dir, &limits).unwrap_err();
    assert_eq!(
        newer,
        BackupError::NewerWriter {
            writer: "99.0.0".into()
        }
    );
    assert!(newer.to_string().contains("Knotrel 99.0.0"), "{newer}");
    let this = env!("CARGO_PKG_VERSION");
    for (index, format_version, readable) in [(0, 3, "version 2"), (1, 3, "versions 1 and 2")] {
        rewrite_manifest(&report.dir, |manifest| {
            manifest.writer_version = this.into();
            manifest.files[index].format_version = format_version;
        });
        let refused = verify_backup(&report.dir, &limits).unwrap_err();
        let path = crate::backup::read_manifest(&report.dir).unwrap().files[index]
            .path
            .clone();
        assert_eq!(
            refused,
            BackupError::UnsupportedFileVersion {
                path: path.clone(),
                found: format_version,
                readable: readable.into(),
            }
        );
        assert!(refused.to_string().contains(&path), "{refused}");
        rewrite_manifest(&report.dir, |manifest| {
            manifest.files[index].format_version = if index == 0 { 2 } else { 1 };
        });
    }
    assert!(verify_backup(&report.dir, &limits).is_ok());

    // The checkpoint file of a snapshot backup is a plain snapshot.
    let (_dir, store, _) = snapshot_store("42");
    let snap = take_snapshot_backup(&root.0, &request("s-1", snapshot_record()), &store).unwrap();
    rewrite_manifest(&snap.dir, |manifest| manifest.files[0].format_version = 2);
    assert!(matches!(
        verify_backup(&snap.dir, &limits),
        Err(BackupError::UnsupportedFileVersion { found: 2, .. })
    ));
}
