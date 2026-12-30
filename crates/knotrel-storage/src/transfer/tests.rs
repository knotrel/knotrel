//! Tests of the transfer: round trip, holds, gaps, corruption and crashes.

use std::collections::BTreeSet;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::mark::{CopyMark, MARK_TEMP_FILE};
use super::*;
use crate::checkpoint::{CheckpointState, CheckpointStore};
use crate::error::{CorruptKind, IoOp, StoreError};
use crate::fsio::Fs;
use crate::image::{
    GraphConfig, GraphIdentity, ImageCollector, LogicalImage, NodeRecord, SourceProgress,
};
use crate::local::{LocalStore, LocalStoreOptions};
use crate::store::SnapshotStore;
use crate::testfs::{FaultFs, Op, TestDir};
use crate::wal::{
    CommitPosition, IdempotencyStamp, IdempotencyWindow, LocalLogOptions, LocalLogStore, LogRecord,
    LogStore, WalError,
};

mod replica;

const GRAPH: &str = "g_transfer";

fn p(position: u64) -> CommitPosition {
    CommitPosition::new(position)
}

/// One record per segment, so holds and removals are visible.
fn small_segments() -> LocalLogOptions {
    LocalLogOptions {
        segment_bytes: 1,
        ..LocalLogOptions::default()
    }
}

fn image(graph_id: &str, nodes: u64) -> LogicalImage {
    let identity = GraphIdentity {
        graph_id: graph_id.into(),
        ..GraphIdentity::default()
    };
    let config = GraphConfig {
        engine: "compact-bfs".into(),
        authority: "knotrel".into(),
        persistence: "wal".into(),
        ..GraphConfig::default()
    };
    let nodes = (1..=nodes).map(|id| NodeRecord { id, active: true });
    LogicalImage::new(identity, config, SourceProgress::default(), nodes, None).unwrap()
}

/// The record from `n` to `n + 1`; every third one carries a key.
fn record(n: u64) -> LogRecord {
    LogRecord {
        before: p(n),
        after: p(n + 1),
        operations: format!("ops-{n}").into_bytes(),
        idempotency: n.is_multiple_of(3).then(|| IdempotencyStamp {
            key: format!("key-{n}"),
            request_digest: vec![n as u8 + 1; 32],
        }),
        outcomes: format!("out-{n}").into_bytes(),
        epoch: 0,
    }
}

/// A durable source graph in a local directory.
struct Source {
    _dir: TestDir,
    log: Arc<LocalLogStore>,
    checkpoints: Arc<LocalStore>,
    /// The window at the log's durable position.
    window: IdempotencyWindow,
}

impl Source {
    fn new() -> Self {
        let dir = TestDir::new();
        let log = LocalLogStore::create(dir.0.join("wal"), GRAPH, p(0), small_segments()).unwrap();
        let checkpoints = LocalStore::open(
            dir.0.join("snapshots"),
            LocalStoreOptions {
                keep: std::num::NonZeroUsize::new(2).unwrap(),
                ..LocalStoreOptions::default()
            },
        )
        .unwrap();
        Self {
            _dir: dir,
            log: Arc::new(log),
            checkpoints: Arc::new(checkpoints),
            window: IdempotencyWindow::new(),
        }
    }

    /// Appends and syncs records up to `to`.
    fn commit_to(&mut self, to: u64) {
        for n in self.log.appended_position().get()..to {
            let record = record(n);
            self.log.append(&record).unwrap();
            self.window.observe(&record).unwrap();
        }
        self.log.sync().unwrap();
    }

    /// Publishes a checkpoint at the durable position.
    fn checkpoint(&self) -> CommitPosition {
        let position = self.log.durable_position();
        let state = CheckpointState {
            position,
            window: self.window.clone(),
        };
        self.checkpoints
            .publish_checkpoint(&state, &mut image(GRAPH, position.get()).source())
            .unwrap();
        position
    }

    fn open(&self) -> Result<TransferSource, TransferError> {
        TransferSource::open(GRAPH, self.checkpoints.clone(), self.log.clone())
    }

    /// The durable records after `after`.
    fn records_after(&self, after: u64) -> Vec<LogRecord> {
        let mut records = Vec::new();
        self.log
            .read_from(p(after), &mut |record| {
                records.push(record);
                Ok(())
            })
            .unwrap();
        records
    }
}

fn copy_options() -> CopyOptions {
    CopyOptions {
        log: small_segments(),
        ..CopyOptions::default()
    }
}

fn checkpoint_bytes(source: &mut TransferSource) -> Vec<u8> {
    let mut bytes = Vec::new();
    let written = source.write_checkpoint(&mut bytes).unwrap();
    assert_eq!(written, bytes.len() as u64);
    bytes
}

fn chunk_bytes(
    source: &TransferSource,
    after: CommitPosition,
    up_to: Option<CommitPosition>,
    max_bytes: u64,
) -> (RecordChunk, Vec<u8>) {
    let mut bytes = Vec::new();
    let chunk = source
        .write_records(after, up_to, max_bytes, &mut bytes)
        .unwrap();
    assert_eq!(chunk.bytes, bytes.len() as u64);
    (chunk, bytes)
}

fn receive(copy: &mut MigrationCopy, bytes: &[u8]) -> Result<RecordChunk, TransferError> {
    copy.receive_records(bytes, bytes.len() as u64)
}

/// Streams in small chunks until the copy reaches the source's durable
/// position.
fn stream_all(source: &TransferSource, copy: &mut MigrationCopy) {
    loop {
        let after = copy.received_position().unwrap();
        let (chunk, bytes) = chunk_bytes(source, after, None, 1);
        assert!(chunk.records <= 1, "{chunk:?}");
        let received = receive(copy, &bytes).unwrap();
        assert_eq!(received, chunk);
        if chunk.records == 0 {
            assert_eq!(after, source.durable_position());
            return;
        }
    }
}

/// A new copy that received the source's checkpoint.
fn started_copy(root: &Path, source: &mut TransferSource) -> MigrationCopy {
    let mut copy = MigrationCopy::create(root, GRAPH, "move-1", copy_options()).unwrap();
    let bytes = checkpoint_bytes(source);
    let position = copy
        .receive_checkpoint(&bytes[..], bytes.len() as u64)
        .unwrap();
    assert_eq!(position, source.checkpoint().position);
    copy
}

fn copy_dir(dir: &TestDir) -> PathBuf {
    dir.0.join("copies").join("g_transfer-move-1")
}

#[test]
fn a_durable_graph_round_trips_with_its_window() {
    let mut src = Source::new();
    src.commit_to(4);
    let c = src.checkpoint();
    src.commit_to(9);
    let mut source = src.open().unwrap();
    assert_eq!(source.graph_id(), GRAPH);
    assert_eq!(source.checkpoint().position, c);
    assert_eq!(source.held_from(), c);

    let dir = TestDir::new();
    let root = copy_dir(&dir);
    let mut copy = started_copy(&root, &mut source);
    assert_eq!(copy.checkpoint_position(), Some(c));
    assert_eq!(copy.dir(), root.as_path());
    // Writers keep committing while the copy streams.
    stream_all(&source, &mut copy);
    src.commit_to(12);
    stream_all(&source, &mut copy);
    let report = copy.publish(p(12)).unwrap();
    assert_eq!(
        report,
        CopyReport {
            graph_id: GRAPH.into(),
            checkpoint_position: c,
            final_position: p(12),
            records: 8,
            window_keys: 2,
        }
    );
    assert_eq!(
        copy.mark().state,
        CopyState::Published {
            checkpoint: c,
            final_position: p(12)
        }
    );
    assert!(format!("{copy:?}").contains("MigrationCopy"));
    drop(copy);

    // The copy holds the same checkpoint, window and records as the source.
    assert_eq!(
        verify_migration_copy(&root, GRAPH, copy_options()),
        Ok(report.clone())
    );
    {
        let checkpoints =
            LocalStore::open(root.join(SNAPSHOTS_DIR), LocalStoreOptions::default()).unwrap();
        let info = checkpoints.checkpoints().unwrap().remove(0);
        let mut collector = ImageCollector::new();
        let window = checkpoints
            .restore_checkpoint(&info, GRAPH, &mut collector)
            .unwrap();
        assert_eq!(collector.into_image().unwrap(), image(GRAPH, 4));
        let mut expected = IdempotencyWindow::new();
        for n in 0..4 {
            expected.observe(&record(n)).unwrap();
        }
        assert_eq!(window, expected);
        let (log, _) = LocalLogStore::open(root.join(WAL_DIR), GRAPH, small_segments()).unwrap();
        let mut copied = Vec::new();
        log.read_from(c, &mut |record| {
            copied.push(record);
            Ok(())
        })
        .unwrap();
        assert_eq!(copied, src.records_after(4));
    }

    // Claiming removes the mark: the directory is now an ordinary graph.
    assert_eq!(
        claim_migration_copy(&root, GRAPH, copy_options()),
        Ok(report)
    );
    assert_eq!(read_copy_mark(&root), Ok(None));
    assert_eq!(
        claim_migration_copy(&root, GRAPH, copy_options()),
        Err(TransferError::NotAMigrationCopy)
    );
    assert_eq!(
        delete_migration_copy(&root),
        Err(TransferError::NotAMigrationCopy)
    );
    assert!(root.join(WAL_DIR).is_dir());
}

#[test]
fn the_checkpoint_bytes_are_deterministic_and_can_be_sent_again() {
    let mut src = Source::new();
    src.commit_to(3);
    src.checkpoint();
    let mut source = src.open().unwrap();
    let first = checkpoint_bytes(&mut source);
    let again = checkpoint_bytes(&mut source);
    assert_eq!(first, again);
    assert!(format!("{source:?}").contains("TransferSource"));
}

#[test]
fn chunks_stop_at_up_to_and_at_max_bytes() {
    let mut src = Source::new();
    src.checkpoint();
    src.commit_to(6);
    let source = src.open().unwrap();
    let (chunk, _) = chunk_bytes(&source, p(0), Some(p(4)), u64::MAX);
    assert_eq!((chunk.from, chunk.to, chunk.records), (p(0), p(4), 4));
    let (chunk, _) = chunk_bytes(&source, p(2), None, u64::MAX);
    assert_eq!((chunk.from, chunk.to, chunk.records), (p(2), p(6), 4));
    // At least one record per chunk, whatever the byte budget.
    let (chunk, _) = chunk_bytes(&source, p(1), None, 0);
    assert_eq!((chunk.to, chunk.records), (p(2), 1));
    let (chunk, _) = chunk_bytes(&source, p(6), None, u64::MAX);
    assert_eq!((chunk.to, chunk.records), (p(6), 0));
    assert_eq!(
        source.write_records(p(3), Some(p(2)), u64::MAX, Vec::new()),
        Err(TransferError::InvalidState(
            "the chunk would end before it starts"
        ))
    );
    assert!(matches!(
        source.write_records(p(7), None, u64::MAX, Vec::new()),
        Err(TransferError::Log(WalError::PositionUnavailable { .. }))
    ));
}

/// A writer that fails after `left` bytes.
struct FailingWriter {
    left: usize,
}

impl io::Write for FailingWriter {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.len() > self.left {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        self.left -= buf.len();
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[test]
fn a_failing_writer_is_reported() {
    let mut src = Source::new();
    src.checkpoint();
    src.commit_to(3);
    let source = src.open().unwrap();
    let broken = TransferError::Io {
        op: IoOp::Write,
        kind: io::ErrorKind::BrokenPipe,
    };
    assert_eq!(
        source.write_records(p(0), None, u64::MAX, FailingWriter { left: 0 }),
        Err(broken.clone())
    );
    assert_eq!(
        source.write_records(p(0), None, u64::MAX, FailingWriter { left: 60 }),
        Err(broken)
    );
}

#[test]
fn the_hold_keeps_streamed_segments_until_it_moves_or_ends() {
    let mut src = Source::new();
    src.commit_to(2);
    let c = src.checkpoint();
    src.commit_to(6);
    let mut source = src.open().unwrap();
    assert_eq!(src.log.holds(), vec![c]);
    // Two newer checkpoints move the retention floor past C: the hold still
    // keeps every segment after C.
    src.commit_to(8);
    src.checkpoint();
    src.commit_to(10);
    let newest = src.checkpoint();
    src.log.remove_segments(newest).unwrap();
    assert_eq!(src.log.first_position(), c);
    let (chunk, _) = chunk_bytes(&source, c, None, u64::MAX);
    assert_eq!(chunk.to, p(10));

    // The destination stored records up to 7: the hold moves there.
    assert_eq!(
        source.advance_hold(p(1)),
        Err(TransferError::InvalidState("a hold only moves forward"))
    );
    source.advance_hold(p(7)).unwrap();
    assert_eq!(source.held_from(), p(7));
    assert_eq!(src.log.holds(), vec![p(7)]);
    // Moving the hold removes at once the segments behind it, for the floor
    // of the last removal; no checkpoint is needed.
    assert_eq!(src.log.first_position(), p(7));
    assert_eq!(src.log.remove_segments(newest), Ok(0));
    assert!(matches!(
        source.advance_hold(p(99)),
        Err(TransferError::Log(WalError::PositionUnavailable { .. }))
    ));
    assert_eq!(src.log.holds(), vec![p(7)]);

    // Dropping the source releases the hold and removes what it kept, up to
    // the floor and never the active segment (9,10].
    drop(source);
    assert!(src.log.holds().is_empty());
    assert_eq!(src.log.first_position(), p(9));
    // The newest checkpoint and the records after it still recover.
    let reopened = src.open().unwrap();
    assert_eq!(reopened.held_from(), newest);
}

#[test]
fn the_source_needs_a_checkpoint_of_its_graph() {
    let src = Source::new();
    assert_eq!(src.open().err(), Some(TransferError::NoCheckpoint));
    assert_eq!(
        TransferSource::open("other", src.checkpoints.clone(), src.log.clone()).err(),
        Some(TransferError::GraphMismatch {
            expected: "other".into(),
            found: GRAPH.into(),
        })
    );
    // A checkpoint of another graph in the store is refused when restored.
    let state = CheckpointState::default();
    src.checkpoints
        .publish_checkpoint(&state, &mut image("intruder", 1).source())
        .unwrap();
    assert!(matches!(
        src.open().err(),
        Some(TransferError::Store(StoreError::GraphMismatch { .. }))
    ));
}

#[test]
fn a_checkpoint_past_the_durable_position_is_refused() {
    let src = Source::new();
    let state = CheckpointState {
        position: p(5),
        window: IdempotencyWindow::new(),
    };
    src.checkpoints
        .publish_checkpoint(&state, &mut image(GRAPH, 1).source())
        .unwrap();
    assert!(matches!(
        src.open().err(),
        Some(TransferError::Log(WalError::PositionUnavailable { .. }))
    ));
    assert!(src.log.holds().is_empty());
}

#[test]
fn a_gap_after_a_source_restart_is_detected_and_a_new_copy_succeeds() {
    let mut src = Source::new();
    src.commit_to(2);
    src.checkpoint();
    src.commit_to(4);
    let mut source = src.open().unwrap();
    let dir = TestDir::new();
    let root = copy_dir(&dir);
    let mut copy = started_copy(&root, &mut source);
    let (_, bytes) = chunk_bytes(&source, p(2), Some(p(3)), u64::MAX);
    receive(&mut copy, &bytes).unwrap();
    assert_eq!(copy.received_position(), Some(p(3)));

    // The source restarts: its hold is gone, newer checkpoints are taken and
    // retention removes the segments the copy still needs.
    drop(source);
    src.commit_to(6);
    src.checkpoint();
    src.commit_to(8);
    let newest = src.checkpoint();
    src.log.remove_segments(newest).unwrap();
    let mut restarted = src.open().unwrap();
    assert_eq!(restarted.held_from(), newest);
    let mut sink = Vec::new();
    assert_eq!(
        restarted.write_records(p(3), None, u64::MAX, &mut sink),
        Err(TransferError::Gap {
            requested: p(3),
            available: newest,
        })
    );
    // A chunk from the new checkpoint does not continue the old copy.
    let (_, bytes) = chunk_bytes(&restarted, newest, None, u64::MAX);
    assert_eq!(
        receive(&mut copy, &bytes),
        Err(TransferError::Gap {
            requested: p(3),
            available: newest,
        })
    );
    assert_eq!(copy.received_position(), Some(p(3)));

    // The destination deletes its copy and copies again.
    copy.delete().unwrap();
    assert!(!root.exists());
    let mut copy = started_copy(&root, &mut restarted);
    stream_all(&restarted, &mut copy);
    let report = copy.publish(p(8)).unwrap();
    assert_eq!((report.checkpoint_position, report.records), (newest, 0));
}

#[test]
fn an_overlapping_chunk_appends_nothing() {
    let mut src = Source::new();
    src.checkpoint();
    src.commit_to(4);
    let mut source = src.open().unwrap();
    let dir = TestDir::new();
    let mut copy = started_copy(&copy_dir(&dir), &mut source);
    let (_, first) = chunk_bytes(&source, p(0), Some(p(3)), u64::MAX);
    receive(&mut copy, &first).unwrap();
    assert_eq!(
        receive(&mut copy, &first),
        Err(TransferError::Overlap {
            expected: p(3),
            found: p(0),
        })
    );
    stream_all(&source, &mut copy);
    assert_eq!(copy.publish(p(4)).unwrap().records, 4);
}

#[test]
fn corrupt_or_truncated_chunks_are_refused_and_streaming_resumes() {
    let mut src = Source::new();
    src.checkpoint();
    src.commit_to(4);
    let mut source = src.open().unwrap();
    let dir = TestDir::new();
    let mut copy = started_copy(&copy_dir(&dir), &mut source);
    let (chunk, bytes) = chunk_bytes(&source, p(0), None, u64::MAX);
    assert_eq!(chunk.records, 4);

    // A damaged header.
    let mut damaged = bytes.clone();
    damaged[12] ^= 1;
    assert!(matches!(
        receive(&mut copy, &damaged),
        Err(TransferError::Log(WalError::Corrupt {
            kind: CorruptKind::HeaderChecksum,
            ..
        }))
    ));
    // A damaged byte in the last record: the three records before it verify
    // and stay appended.
    let mut damaged = bytes.clone();
    let last = damaged.len() - 2;
    damaged[last] ^= 0x40;
    assert!(matches!(
        receive(&mut copy, &damaged),
        Err(TransferError::Log(WalError::Corrupt {
            kind: CorruptKind::Checksum,
            ..
        }))
    ));
    assert_eq!(copy.received_position(), Some(p(3)));
    // A chunk cut short in transit.
    let (_, rest) = chunk_bytes(&source, p(3), None, u64::MAX);
    assert!(matches!(
        receive(&mut copy, &rest[..rest.len() - 1]),
        Err(TransferError::Log(WalError::Corrupt {
            kind: CorruptKind::Truncated,
            ..
        }))
    ));
    // A reader shorter than the length it announced.
    assert!(matches!(
        copy.receive_records(&rest[..rest.len() - 3], rest.len() as u64),
        Err(TransferError::Log(WalError::Corrupt {
            kind: CorruptKind::Truncated,
            ..
        }))
    ));
    assert_eq!(copy.received_position(), Some(p(3)));
    // Nothing published yet; the intact chunk completes the copy.
    receive(&mut copy, &rest).unwrap();
    assert_eq!(copy.publish(p(4)).unwrap().records, 4);
}

#[test]
fn a_chunk_whose_records_do_not_continue_is_corrupt() {
    let mut src = Source::new();
    src.checkpoint();
    src.commit_to(4);
    let mut source = src.open().unwrap();
    let dir = TestDir::new();
    let mut copy = started_copy(&copy_dir(&dir), &mut source);
    // Header of a chunk after 0, then the frames of a chunk after 1.
    let (_, from_zero) = chunk_bytes(&source, p(0), Some(p(0)), u64::MAX);
    let (_, from_one) = chunk_bytes(&source, p(1), None, u64::MAX);
    let header = from_zero.len();
    let mut spliced = from_zero.clone();
    spliced.extend_from_slice(&from_one[header..]);
    assert!(matches!(
        receive(&mut copy, &spliced),
        Err(TransferError::Log(WalError::Corrupt {
            kind: CorruptKind::PositionGap,
            ..
        }))
    ));
    assert_eq!(copy.received_position(), Some(p(0)));
}

#[test]
fn a_record_over_the_copy_bound_is_refused() {
    let mut src = Source::new();
    src.checkpoint();
    src.commit_to(1);
    let mut source = src.open().unwrap();
    let dir = TestDir::new();
    let root = copy_dir(&dir);
    let options = CopyOptions {
        log: LocalLogOptions {
            max_record_bytes: 8,
            ..small_segments()
        },
        ..CopyOptions::default()
    };
    let mut copy = MigrationCopy::create(&root, GRAPH, "move-1", options).unwrap();
    let bytes = checkpoint_bytes(&mut source);
    copy.receive_checkpoint(&bytes[..], bytes.len() as u64)
        .unwrap();
    let (_, chunk) = chunk_bytes(&source, p(0), None, u64::MAX);
    assert!(matches!(
        receive(&mut copy, &chunk),
        Err(TransferError::Log(WalError::RecordTooLarge { .. }))
    ));
}

#[test]
fn invalid_checkpoints_are_refused_before_anything_is_published() {
    let src = Source::new();
    src.checkpoint();
    let mut source = src.open().unwrap();
    let bytes = checkpoint_bytes(&mut source);
    let dir = TestDir::new();
    let root = copy_dir(&dir);
    let mut copy = MigrationCopy::create(&root, GRAPH, "move-1", copy_options()).unwrap();

    let mut damaged = bytes.clone();
    let middle = damaged.len() / 2;
    damaged[middle] ^= 0xff;
    assert!(matches!(
        copy.receive_checkpoint(&damaged[..], damaged.len() as u64),
        Err(TransferError::Store(StoreError::Corrupt(_)))
    ));
    assert!(matches!(
        copy.receive_checkpoint(&bytes[..bytes.len() - 1], bytes.len() as u64 - 1),
        Err(TransferError::Store(StoreError::Corrupt(_)))
    ));
    // A plain snapshot is not a checkpoint.
    let mut plain = Vec::new();
    crate::encode(&mut image(GRAPH, 1).source(), &mut plain).unwrap();
    assert_eq!(
        copy.receive_checkpoint(&plain[..], plain.len() as u64),
        Err(TransferError::Store(StoreError::NotACheckpoint))
    );
    // A checkpoint of another graph.
    let mut other = Vec::new();
    crate::checkpoint::encode_checkpoint(
        &CheckpointState::default(),
        &mut image("other", 1).source(),
        &mut other,
    )
    .unwrap();
    assert_eq!(
        copy.receive_checkpoint(&other[..], other.len() as u64),
        Err(TransferError::GraphMismatch {
            expected: GRAPH.into(),
            found: "other".into(),
        })
    );
    assert_eq!(copy.checkpoint_position(), None);
    assert!(!root.join(WAL_DIR).exists());
    // The intact one is accepted.
    copy.receive_checkpoint(&bytes[..], bytes.len() as u64)
        .unwrap();
}

#[test]
fn a_chunk_of_another_graph_is_refused() {
    let src = Source::new();
    src.checkpoint();
    let mut source = src.open().unwrap();
    let dir = TestDir::new();
    let mut copy = started_copy(&copy_dir(&dir), &mut source);
    let other = crate::wal::segment::encode_header(p(0), "other", None);
    assert_eq!(
        receive(&mut copy, &other),
        Err(TransferError::GraphMismatch {
            expected: GRAPH.into(),
            found: "other".into(),
        })
    );
}

#[test]
fn steps_out_of_order_are_refused() {
    let mut src = Source::new();
    src.checkpoint();
    src.commit_to(2);
    let mut source = src.open().unwrap();
    let dir = TestDir::new();
    let root = copy_dir(&dir);
    let mut copy = MigrationCopy::create(&root, GRAPH, "move-1", copy_options()).unwrap();
    assert_eq!(copy.received_position(), None);
    let (_, chunk) = chunk_bytes(&source, p(0), None, u64::MAX);
    assert_eq!(
        receive(&mut copy, &chunk),
        Err(TransferError::InvalidState(
            "records cannot be received before the checkpoint"
        ))
    );
    assert_eq!(
        copy.publish(p(0)),
        Err(TransferError::InvalidState(
            "the copy cannot be published before the checkpoint"
        ))
    );
    let bytes = checkpoint_bytes(&mut source);
    copy.receive_checkpoint(&bytes[..], bytes.len() as u64)
        .unwrap();
    assert_eq!(
        copy.receive_checkpoint(&bytes[..], bytes.len() as u64),
        Err(TransferError::InvalidState(
            "the checkpoint was already received"
        ))
    );
    // P is not reached yet: nothing is published, and receiving continues.
    assert_eq!(
        copy.publish(p(2)),
        Err(TransferError::FinalPosition {
            expected: p(2),
            reached: p(0),
        })
    );
    assert_eq!(
        read_copy_mark(&root).unwrap().unwrap().state,
        CopyState::Receiving
    );
    receive(&mut copy, &chunk).unwrap();
    assert_eq!(
        copy.publish(p(1)),
        Err(TransferError::FinalPosition {
            expected: p(1),
            reached: p(2),
        })
    );
    copy.publish(p(2)).unwrap();
    assert_eq!(
        copy.publish(p(2)),
        Err(TransferError::InvalidState("the copy is already published"))
    );
    assert_eq!(
        receive(&mut copy, &chunk),
        Err(TransferError::InvalidState("the copy is already published"))
    );
}

#[test]
fn copies_are_created_only_in_new_directories_with_valid_ids() {
    let dir = TestDir::new();
    let root = copy_dir(&dir);
    for (graph, migration) in [("", "m"), (GRAPH, ""), (GRAPH, &*"m".repeat(257))] {
        assert_eq!(
            MigrationCopy::create(&root, graph, migration, CopyOptions::default()).err(),
            Some(TransferError::InvalidId)
        );
    }
    assert!(!root.exists());
    let copy = MigrationCopy::create(&root, GRAPH, "move-1", CopyOptions::default()).unwrap();
    drop(copy);
    assert_eq!(
        MigrationCopy::create(&root, GRAPH, "move-2", CopyOptions::default()).err(),
        Some(TransferError::AlreadyExists)
    );
    assert_eq!(
        read_copy_mark(&root).unwrap().unwrap().migration_id,
        "move-1"
    );
}

/// A copy whose stores all use one fault plan.
fn faulty_copy(root: &Path, fault: &FaultFs) -> Result<MigrationCopy, TransferError> {
    let fault = fault.clone();
    MigrationCopy::create_with(
        root,
        GRAPH,
        "move-1",
        copy_options(),
        Arc::new(move || Box::new(fault.clone()) as Box<dyn Fs>),
    )
}

#[test]
fn a_crash_before_the_mark_leaves_nothing_to_adopt() {
    let dir = TestDir::new();
    let root = copy_dir(&dir);
    let fault = FaultFs::default();
    fault.arm(Op::Rename, 0, io::ErrorKind::Other, false);
    assert_eq!(
        faulty_copy(&root, &fault).err(),
        Some(TransferError::Io {
            op: IoOp::Rename,
            kind: io::ErrorKind::Other,
        })
    );
    // The failed creation removed its directory.
    assert!(!root.exists());

    // A process death right after the temporary mark was written leaves only
    // that file: not a graph, not a copy, and deletable.
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join(MARK_TEMP_FILE), b"partial").unwrap();
    assert_eq!(read_copy_mark(&root), Ok(None));
    assert_eq!(delete_migration_copy(&root), Ok(true));
    assert!(!root.exists());
}

#[test]
fn a_crash_before_the_publication_leaves_a_receiving_copy_that_is_deleted() {
    let mut src = Source::new();
    src.commit_to(1);
    src.checkpoint();
    src.commit_to(5);
    let mut source = src.open().unwrap();
    let dir = TestDir::new();
    let root = copy_dir(&dir);

    // The process dies at the mark's rename during the publication.
    let fault = FaultFs::default();
    let mut copy = faulty_copy(&root, &fault).unwrap();
    let bytes = checkpoint_bytes(&mut source);
    copy.receive_checkpoint(&bytes[..], bytes.len() as u64)
        .unwrap();
    stream_all(&source, &mut copy);
    fault.arm(Op::Rename, 0, io::ErrorKind::Other, true);
    assert_eq!(
        copy.publish(p(5)),
        Err(TransferError::Io {
            op: IoOp::Rename,
            kind: io::ErrorKind::Other,
        })
    );
    assert!(fault.dead());
    assert_eq!(copy.mark().state, CopyState::Receiving);
    drop(copy);

    let mark = read_copy_mark(&root).unwrap().unwrap();
    assert_eq!(mark.state, CopyState::Receiving);
    assert_eq!(
        verify_migration_copy(&root, GRAPH, copy_options()),
        Err(TransferError::InvalidState("the copy is not published"))
    );
    assert_eq!(
        claim_migration_copy(&root, GRAPH, copy_options()),
        Err(TransferError::InvalidState("the copy is not published"))
    );
    assert_eq!(delete_migration_copy(&root), Ok(true));
    assert!(!root.exists());
    assert_eq!(delete_migration_copy(&root), Ok(false));
}

#[test]
fn a_crash_during_the_records_leaves_a_receiving_copy() {
    let mut src = Source::new();
    src.checkpoint();
    src.commit_to(5);
    let mut source = src.open().unwrap();
    let dir = TestDir::new();
    let root = copy_dir(&dir);
    let fault = FaultFs::default();
    let mut copy = faulty_copy(&root, &fault).unwrap();
    let bytes = checkpoint_bytes(&mut source);
    copy.receive_checkpoint(&bytes[..], bytes.len() as u64)
        .unwrap();
    fault.crash_after(3);
    let (_, chunk) = chunk_bytes(&source, p(0), None, u64::MAX);
    assert!(receive(&mut copy, &chunk).is_err());
    assert!(fault.dead());
    drop(copy);
    assert_eq!(
        read_copy_mark(&root).unwrap().unwrap().state,
        CopyState::Receiving
    );
    assert_eq!(delete_migration_copy(&root), Ok(true));
}

#[test]
fn a_crash_after_the_publication_keeps_every_record_up_to_p() {
    let mut src = Source::new();
    src.commit_to(2);
    let c = src.checkpoint();
    src.commit_to(7);
    let mut source = src.open().unwrap();
    let dir = TestDir::new();
    let root = copy_dir(&dir);
    let mut copy = started_copy(&root, &mut source);
    stream_all(&source, &mut copy);
    let report = copy.publish(p(7)).unwrap();
    // The process dies right after the publication.
    drop(copy);
    drop(source);

    let mark = read_copy_mark(&root).unwrap().unwrap();
    assert_eq!(
        mark,
        CopyMark {
            graph_id: GRAPH.into(),
            migration_id: "move-1".into(),
            state: CopyState::Published {
                checkpoint: c,
                final_position: p(7),
            },
        }
    );
    let (log, recovery) = LocalLogStore::open(root.join(WAL_DIR), GRAPH, small_segments()).unwrap();
    assert_eq!(
        (recovery.first, recovery.last, recovery.truncated_bytes),
        (c, p(7), 0)
    );
    drop(log);
    assert_eq!(
        verify_migration_copy(&root, GRAPH, copy_options()),
        Ok(report.clone())
    );
    assert!(matches!(
        verify_migration_copy(&root, "other", copy_options()),
        Err(TransferError::GraphMismatch { .. })
    ));

    // After an abort the published copy is deleted too.
    let aborted = dir.0.join("aborted");
    std::fs::create_dir_all(&aborted).unwrap();
    let kept = aborted.join("copy");
    std::fs::rename(&root, &kept).unwrap();
    assert_eq!(delete_migration_copy(&kept), Ok(true));
    assert!(!kept.exists());
}

#[test]
fn a_published_copy_missing_records_fails_verification() {
    let mut src = Source::new();
    src.checkpoint();
    src.commit_to(3);
    let mut source = src.open().unwrap();
    let dir = TestDir::new();
    let root = copy_dir(&dir);
    let mut copy = started_copy(&root, &mut source);
    stream_all(&source, &mut copy);
    copy.publish(p(3)).unwrap();
    drop(copy);
    // The last segment is lost on disk.
    let wal = root.join(WAL_DIR);
    let mut segments: Vec<String> = std::fs::read_dir(&wal)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.ends_with(".knrw"))
        .collect();
    segments.sort();
    std::fs::remove_file(wal.join(segments.last().unwrap())).unwrap();
    assert!(matches!(
        verify_migration_copy(&root, GRAPH, copy_options()),
        Err(TransferError::FinalPosition { .. })
    ));
    assert!(matches!(
        claim_migration_copy(&root, GRAPH, copy_options()),
        Err(TransferError::FinalPosition { .. })
    ));
    assert!(read_copy_mark(&root).unwrap().is_some());
}

#[test]
fn a_failed_claim_keeps_the_mark() {
    let src = Source::new();
    src.checkpoint();
    let mut source = src.open().unwrap();
    let dir = TestDir::new();
    let root = copy_dir(&dir);
    let mut copy = started_copy(&root, &mut source);
    copy.publish(p(0)).unwrap();
    drop(copy);
    let fault = FaultFs::default();
    fault.arm(Op::Remove, 0, io::ErrorKind::PermissionDenied, false);
    assert_eq!(
        copy::claim_with(&fault, &root, GRAPH, copy_options()),
        Err(TransferError::Io {
            op: IoOp::Remove,
            kind: io::ErrorKind::PermissionDenied,
        })
    );
    assert!(read_copy_mark(&root).unwrap().is_some());
    fault.arm(Op::SyncDir, 0, io::ErrorKind::Other, false);
    assert_eq!(
        copy::claim_with(&fault, &root, GRAPH, copy_options()),
        Err(TransferError::Io {
            op: IoOp::SyncDir,
            kind: io::ErrorKind::Other,
        })
    );
    assert_eq!(
        claim_migration_copy(&root, "other", copy_options()),
        Err(TransferError::NotAMigrationCopy)
    );
}

#[test]
fn marks_round_trip_and_damage_is_detected() {
    let published = CopyMark {
        graph_id: GRAPH.into(),
        migration_id: "move-9".into(),
        state: CopyState::Published {
            checkpoint: p(3),
            final_position: p(11),
        },
    };
    let bytes = published.encode();
    assert_eq!(CopyMark::decode(&bytes), Ok(published.clone()));
    let receiving = CopyMark {
        state: CopyState::Receiving,
        ..published.clone()
    };
    assert_eq!(CopyMark::decode(&receiving.encode()), Ok(receiving));
    let image = CopyMark {
        state: CopyState::Image { position: 42 },
        ..published.clone()
    };
    assert_eq!(CopyMark::decode(&image.encode()), Ok(image));

    let corrupt = |kind| Err(TransferError::CorruptMark(kind));
    assert_eq!(
        CopyMark::decode(&bytes[..10]),
        corrupt(CorruptKind::Truncated)
    );
    let mut damaged = bytes.clone();
    damaged[0] = b'X';
    assert_eq!(CopyMark::decode(&damaged), corrupt(CorruptKind::BadMagic));
    let mut damaged = bytes.clone();
    damaged[30] ^= 1;
    assert_eq!(CopyMark::decode(&damaged), corrupt(CorruptKind::Checksum));

    /// Changes byte `at` and fixes the checksum.
    fn patched(bytes: &[u8], at: usize, value: u8) -> Vec<u8> {
        let mut out = bytes[..bytes.len() - 4].to_vec();
        out[at] = value;
        let crc = crate::crc::crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }
    assert_eq!(
        CopyMark::decode(&patched(&bytes, 8, 2)),
        Err(TransferError::UnsupportedMarkVersion { found: 2 })
    );
    assert_eq!(
        CopyMark::decode(&patched(&bytes, 10, 1)),
        corrupt(CorruptKind::UnknownFlags)
    );
    assert_eq!(
        CopyMark::decode(&patched(&bytes, 12, 7)),
        corrupt(CorruptKind::InvalidValue)
    );
    // Receiving with positions set, an image with a checkpoint, and
    // published with C after P.
    assert_eq!(
        CopyMark::decode(&patched(&bytes, 12, 1)),
        corrupt(CorruptKind::InvalidValue)
    );
    assert_eq!(
        CopyMark::decode(&patched(&bytes, 12, 3)),
        corrupt(CorruptKind::InvalidValue)
    );
    assert_eq!(
        CopyMark::decode(&patched(&bytes, 13, 200)),
        corrupt(CorruptKind::InvalidValue)
    );
    // The graph ID's length runs past the end, or leaves bytes behind.
    assert_eq!(
        CopyMark::decode(&patched(&bytes, 29, 200)),
        corrupt(CorruptKind::LengthMismatch)
    );
    assert_eq!(
        CopyMark::decode(&patched(&bytes, 29, 1)),
        corrupt(CorruptKind::LengthMismatch)
    );
    // Invalid UTF-8 in the graph ID.
    assert_eq!(
        CopyMark::decode(&patched(&bytes, 31, 0xff)),
        corrupt(CorruptKind::InvalidText)
    );
    // A NUL byte in the graph ID.
    assert_eq!(
        CopyMark::decode(&patched(&bytes, 31, 0)),
        corrupt(CorruptKind::FieldTooLong)
    );
}

#[test]
fn damaged_or_oversized_marks_still_mark_a_copy() {
    let dir = TestDir::new();
    let root = copy_dir(&dir);
    drop(MigrationCopy::create(&root, GRAPH, "move-1", CopyOptions::default()).unwrap());
    let mark = root.join(MIGRATION_MARK_FILE);
    let mut bytes = std::fs::read(&mark).unwrap();
    bytes[20] ^= 1;
    std::fs::write(&mark, &bytes).unwrap();
    assert_eq!(
        read_copy_mark(&root),
        Err(TransferError::CorruptMark(CorruptKind::Checksum))
    );
    assert_eq!(delete_migration_copy(&root), Ok(true));

    drop(MigrationCopy::create(&root, GRAPH, "move-1", CopyOptions::default()).unwrap());
    std::fs::write(root.join(MIGRATION_MARK_FILE), vec![0u8; 4096]).unwrap();
    assert_eq!(
        read_copy_mark(&root),
        Err(TransferError::CorruptMark(CorruptKind::FieldTooLong))
    );
    assert_eq!(delete_migration_copy(&root), Ok(true));
}

#[test]
fn an_unmarked_directory_is_never_deleted() {
    let dir = TestDir::new();
    let graph = dir.0.join("graph");
    std::fs::create_dir_all(graph.join(WAL_DIR)).unwrap();
    assert_eq!(
        delete_migration_copy(&graph),
        Err(TransferError::NotAMigrationCopy)
    );
    assert!(graph.join(WAL_DIR).is_dir());
    // A file in place of a directory cannot be listed.
    let file = dir.0.join("file");
    std::fs::write(&file, b"x").unwrap();
    assert!(matches!(
        delete_migration_copy(&file),
        Err(TransferError::Io { op: IoOp::List, .. })
    ));
}

#[test]
fn every_error_has_a_distinct_message() {
    let errors = [
        TransferError::Gap {
            requested: p(1),
            available: p(2),
        },
        TransferError::Overlap {
            expected: p(2),
            found: p(1),
        },
        TransferError::NoCheckpoint,
        TransferError::GraphMismatch {
            expected: "a".into(),
            found: "b".into(),
        },
        TransferError::FinalPosition {
            expected: p(2),
            reached: p(1),
        },
        TransferError::InvalidState("why"),
        TransferError::NotAMigrationCopy,
        TransferError::AlreadyExists,
        TransferError::InvalidId,
        TransferError::CorruptMark(CorruptKind::Checksum),
        TransferError::UnsupportedMarkVersion { found: 9 },
        TransferError::Io {
            op: IoOp::Write,
            kind: io::ErrorKind::StorageFull,
        },
        TransferError::from(StoreError::NotFound),
        TransferError::from(WalError::NotFound),
    ];
    let messages: Vec<String> = errors.iter().map(ToString::to_string).collect();
    let distinct: BTreeSet<&String> = messages.iter().collect();
    assert_eq!(distinct.len(), messages.len(), "{messages:?}");
    assert!(messages[10].contains("reads version 1"), "{}", messages[10]);
    use std::error::Error;
    assert!(errors[12].source().is_some());
    assert!(errors[13].source().is_some());
    assert!(errors[0].source().is_none());
}

/// A checkpoint store whose checkpoints always vanish before they are read,
/// as if retention kept removing them.
struct Vanishing(Arc<LocalStore>);

impl CheckpointStore for Vanishing {
    fn publish_checkpoint(
        &self,
        state: &CheckpointState,
        source: &mut dyn crate::image::ImageSource,
    ) -> Result<crate::store::PublishReport, StoreError> {
        self.0.publish_checkpoint(state, source)
    }

    fn checkpoints(&self) -> Result<Vec<crate::checkpoint::CheckpointInfo>, StoreError> {
        self.0.checkpoints()
    }

    fn restore_checkpoint(
        &self,
        _info: &crate::checkpoint::CheckpointInfo,
        _expected_graph_id: &str,
        _sink: &mut dyn crate::image::ImageSink,
    ) -> Result<IdempotencyWindow, StoreError> {
        Err(StoreError::NotFound)
    }
}

#[test]
fn a_checkpoint_that_keeps_vanishing_is_reported_and_holds_nothing() {
    let src = Source::new();
    src.checkpoint();
    let vanishing = Arc::new(Vanishing(src.checkpoints.clone()));
    assert_eq!(
        TransferSource::open(GRAPH, vanishing, src.log.clone()).err(),
        Some(TransferError::Store(StoreError::NotFound))
    );
    assert!(src.log.holds().is_empty());
}

/// A writer whose flush fails.
struct FailingFlush;

impl io::Write for FailingFlush {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Err(io::ErrorKind::BrokenPipe.into())
    }
}

#[test]
fn a_failing_flush_is_reported() {
    let src = Source::new();
    src.checkpoint();
    let source = src.open().unwrap();
    assert_eq!(
        source.write_records(p(0), None, u64::MAX, FailingFlush),
        Err(TransferError::Io {
            op: IoOp::Write,
            kind: io::ErrorKind::BrokenPipe,
        })
    );
}

#[test]
fn marks_with_missing_or_extra_fields_are_corrupt() {
    let mark = CopyMark {
        graph_id: GRAPH.into(),
        migration_id: "m".into(),
        state: CopyState::Receiving,
    };
    let bytes = mark.encode();
    /// Replaces the body before the checksum and fixes the checksum.
    fn with_body(body: &[u8]) -> Vec<u8> {
        let mut out = body.to_vec();
        let crc = crate::crc::crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }
    let body = &bytes[..bytes.len() - 4];
    // Cut right after the graph ID: the migration ID's length is missing.
    let without_migration = &body[..29 + 2 + GRAPH.len()];
    assert_eq!(
        CopyMark::decode(&with_body(without_migration)),
        Err(TransferError::CorruptMark(CorruptKind::LengthMismatch))
    );
    let mut extra = body.to_vec();
    extra.push(0);
    assert_eq!(
        CopyMark::decode(&with_body(&extra)),
        Err(TransferError::CorruptMark(CorruptKind::LengthMismatch))
    );
}

#[test]
fn marks_that_cannot_be_read_are_io_errors() {
    let dir = TestDir::new();
    let root = copy_dir(&dir);
    drop(MigrationCopy::create(&root, GRAPH, "move-1", CopyOptions::default()).unwrap());
    let fault = FaultFs::default();
    fault.arm(Op::Open, 0, io::ErrorKind::PermissionDenied, false);
    assert_eq!(
        super::mark::read_mark_with(&fault, &root),
        Err(TransferError::Io {
            op: IoOp::Open,
            kind: io::ErrorKind::PermissionDenied,
        })
    );
    fault.arm(Op::Read, 0, io::ErrorKind::Other, false);
    assert!(matches!(
        super::mark::read_mark_with(&fault, &root),
        Err(TransferError::Io { op: IoOp::Read, .. })
    ));
    // A mark that cannot be read: the copy is not deleted.
    fault.arm(Op::Open, 0, io::ErrorKind::PermissionDenied, false);
    assert_eq!(
        copy::delete_with(&fault, &root),
        Err(TransferError::Io {
            op: IoOp::Open,
            kind: io::ErrorKind::PermissionDenied,
        })
    );
    assert!(root.join(SNAPSHOTS_DIR).is_dir());
    assert!(root.join(MIGRATION_MARK_FILE).is_file());
}

#[test]
fn a_copy_under_a_file_cannot_be_created() {
    let dir = TestDir::new();
    std::fs::create_dir_all(&dir.0).unwrap();
    let file = dir.0.join("file");
    std::fs::write(&file, b"x").unwrap();
    // The error kind differs between platforms; nothing is created either way.
    let created = MigrationCopy::create(
        file.join("sub").join("copy"),
        GRAPH,
        "m",
        CopyOptions::default(),
    );
    assert!(created.is_err(), "{created:?}");
    assert_eq!(std::fs::read(&file).unwrap(), b"x");
}

/// The bytes of `image`, as a source sends them.
fn image_bytes(image: &LogicalImage) -> Vec<u8> {
    let mut bytes = Vec::new();
    crate::encode(&mut image.source(), &mut bytes).unwrap();
    bytes
}

#[test]
fn a_graph_without_a_log_moves_as_one_image() {
    let dir = TestDir::new();
    let root = copy_dir(&dir);
    let mut copy = MigrationCopy::create(&root, GRAPH, "move-1", copy_options()).unwrap();
    // Nothing to publish yet.
    assert!(matches!(
        copy.publish_image(7),
        Err(TransferError::InvalidState(_))
    ));
    // A damaged image or another graph's is refused, and nothing is kept.
    let bytes = image_bytes(&image(GRAPH, 3));
    let mut damaged = bytes.clone();
    *damaged.last_mut().unwrap() ^= 1;
    let len = damaged.len() as u64;
    assert!(matches!(
        copy.receive_image(damaged.as_slice(), len),
        Err(TransferError::Store(_))
    ));
    let other = image_bytes(&image("g_other", 3));
    assert!(matches!(
        copy.receive_image(other.as_slice(), other.len() as u64),
        Err(TransferError::GraphMismatch { .. })
    ));
    copy.receive_image(bytes.as_slice(), bytes.len() as u64)
        .unwrap();
    // One graph per copy.
    assert!(matches!(
        copy.receive_image(bytes.as_slice(), bytes.len() as u64),
        Err(TransferError::InvalidState(_))
    ));
    assert!(matches!(
        copy.receive_checkpoint(bytes.as_slice(), bytes.len() as u64),
        Err(TransferError::InvalidState(_))
    ));
    copy.publish_image(7).unwrap();
    assert!(matches!(
        copy.publish_image(7),
        Err(TransferError::InvalidState(_))
    ));
    drop(copy);
    let mark = read_copy_mark(&root).unwrap().unwrap();
    assert_eq!(mark.state, CopyState::Image { position: 7 });
    // The image is in the checkpoint store; a log copy's checks refuse it.
    let store = LocalStore::open(root.join(SNAPSHOTS_DIR), LocalStoreOptions::default()).unwrap();
    let mut collector = ImageCollector::new();
    let latest = store.latest().unwrap().unwrap();
    store.restore(latest.id, &mut collector).unwrap();
    assert_eq!(collector.into_image().unwrap(), image(GRAPH, 3));
    drop(store);
    assert!(matches!(
        verify_migration_copy(&root, GRAPH, copy_options()),
        Err(TransferError::InvalidState(_))
    ));
    assert!(delete_migration_copy(&root).unwrap());
}

/// The log of a graph that was replicated keeps its epochs when it moves: the
/// copy has the source's history from the checkpoint on.
#[test]
fn a_log_with_epochs_moves_with_them() {
    let tagged = |n, epoch| LogRecord { epoch, ..record(n) };
    let mut source = Source::new();
    source.commit_to(2);
    source.checkpoint();
    // The copy starts in the middle of epoch 4.
    for (n, epoch) in [(2, 4), (3, 4)] {
        source.log.append(&tagged(n, epoch)).unwrap();
        source.window.observe(&tagged(n, epoch)).unwrap();
    }
    source.log.sync().unwrap();
    source.checkpoint();
    for (n, epoch) in [(4, 4), (5, 7)] {
        source.log.append(&tagged(n, epoch)).unwrap();
    }
    source.log.sync().unwrap();
    let root = TestDir::new();
    let mut transfer = source.open().unwrap();
    let mut copy = started_copy(&root.0, &mut transfer);
    assert_eq!(copy.received_position(), Some(p(4)));
    // A chunk that starts at another epoch than the copy ended at is damage.
    let (_, first) = chunk_bytes(&transfer, p(4), Some(p(5)), u64::MAX);
    receive(&mut copy, &first).unwrap();
    let wrong = crate::wal::segment::encode_header(p(5), GRAPH, Some(6));
    assert!(matches!(
        receive(&mut copy, &wrong),
        Err(TransferError::Log(WalError::Corrupt { .. }))
    ));
    stream_all(&transfer, &mut copy);
    copy.publish(p(6)).unwrap();
    let dir = copy.dir().to_path_buf();
    drop(copy);
    let (log, _) = LocalLogStore::open(dir.join("wal"), GRAPH, small_segments()).unwrap();
    let mut expected = crate::wal::EpochHistory::new(p(4), 4);
    expected.record(p(5), 7);
    assert_eq!(log.epochs(), expected);
    let mut found = Vec::new();
    log.read_from(p(4), &mut |record| {
        found.push(record);
        Ok(())
    })
    .unwrap();
    assert_eq!(found, source.records_after(4));
}
