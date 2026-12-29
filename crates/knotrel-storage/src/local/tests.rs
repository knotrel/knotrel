//! Fault injection at every publication step through the private I/O layer.

use super::*;
use crate::image::{GraphConfig, GraphIdentity, ImageCollector, LogicalImage, SourceProgress};
use crate::testfs::{FaultFs, Op, TestDir};

fn image(marker: u64) -> LogicalImage {
    let config = GraphConfig {
        engine: "compact-bfs".into(),
        authority: "external".into(),
        persistence: "snapshot".into(),
        topology_lifecycle: true,
        ..GraphConfig::default()
    };
    let progress = SourceProgress {
        generation: marker,
        revision: marker.to_string(),
        source_position: Some(format!("pos-{marker}")),
        ..SourceProgress::default()
    };
    let nodes = (1..=6).map(|id| NodeRecord {
        id,
        active: id != 4,
    });
    let edges = [(1, 2, true), (2, 3, false), (5, 1, true)]
        .map(|(a, b, enabled)| EdgeRecord::new(a, b, enabled).unwrap());
    LogicalImage::new(GraphIdentity::default(), config, progress, nodes, edges).unwrap()
}

#[test]
fn a_read_only_store_reads_beside_its_owner_and_changes_nothing() {
    let dir = TestDir::new();
    let owner = LocalStore::open(&dir.0, LocalStoreOptions::default()).unwrap();
    let id = owner.publish(&mut image(1).source()).unwrap().snapshot.id;
    let leftover = dir.0.join(format!("{}{TEMP_SUFFIX}", snapshot_name(9)));
    std::fs::write(&leftover, b"partial").unwrap();
    let reader = LocalStore::read_only(&dir.0, LocalStoreOptions::default());
    assert_eq!(reader.latest().unwrap().unwrap().id, id);
    assert_eq!(restored(&reader, id), restored(&owner, id));
    assert!(leftover.exists());
    let refused = Some(StoreError::Locked);
    assert_eq!(reader.publish(&mut image(2).source()).err(), refused);
    assert_eq!(reader.prune(NonZeroUsize::MIN).err(), refused);
    assert_eq!(reader.delete_all().err(), refused);
    assert_eq!(owner.latest().unwrap().unwrap().id, id);
    // A missing directory is not created.
    let missing = dir.0.join("missing");
    let reader = LocalStore::read_only(&missing, LocalStoreOptions::default());
    assert!(reader.latest().is_err());
    assert!(!missing.exists());
}

fn restored(store: &LocalStore, id: SnapshotId) -> LogicalImage {
    let mut collector = ImageCollector::new();
    store.restore(id, &mut collector).unwrap();
    collector.into_image().unwrap()
}

fn temp_files(dir: &Path) -> Vec<String> {
    RealFs
        .list(dir)
        .unwrap()
        .into_iter()
        .filter(|name| is_temp_name(name))
        .collect()
}

fn expected_op(op: Op) -> IoOp {
    op.io_op()
}

/// A fault at every call of every publication step (disk full, permission
/// denied), with and without a simulated process death, leaves the previous
/// snapshot as the latest valid one, and no temporary file after reopening.
#[test]
fn every_publication_fault_keeps_the_previous_snapshot() {
    let first = image(1);
    let second = image(2);
    let mut cases = 0;
    for op in [Op::Create, Op::Write, Op::Sync, Op::Rename, Op::SyncDir] {
        for kind in [io::ErrorKind::StorageFull, io::ErrorKind::PermissionDenied] {
            for crash in [false, true] {
                for skip in 0.. {
                    let dir = TestDir::new();
                    let fs = FaultFs::default();
                    let store = LocalStore::open_with(
                        &dir.0,
                        LocalStoreOptions::default(),
                        Box::new(fs.clone()),
                    )
                    .unwrap();
                    let previous = store.publish(&mut first.source()).unwrap().snapshot.id;
                    fs.arm(op, skip, kind, crash);
                    let result = store.publish(&mut second.source());
                    if fs.pending() {
                        // The fault was past the last call of this step.
                        assert!(result.is_ok(), "{op:?} skip {skip}: {result:?}");
                        assert!(skip > 0, "{op:?} never called");
                        break;
                    }
                    cases += 1;
                    assert_eq!(
                        result.err(),
                        Some(StoreError::Io {
                            op: expected_op(op),
                            kind
                        }),
                        "{op:?} skip {skip} crash {crash}"
                    );
                    if !crash {
                        assert!(
                            temp_files(&dir.0).is_empty(),
                            "{op:?} left a temporary file"
                        );
                        assert_eq!(store.latest().unwrap().map(|info| info.id), Some(previous));
                    }
                    drop(store);

                    let reopened = LocalStore::open(&dir.0, LocalStoreOptions::default()).unwrap();
                    assert!(temp_files(&dir.0).is_empty());
                    let latest = reopened.latest().unwrap().expect("a valid snapshot");
                    if crash && op == Op::SyncDir {
                        // Killed after the rename: the new file is complete
                        // and valid, and may legitimately be the latest.
                        let image = restored(&reopened, latest.id);
                        assert!(image == first || image == second);
                    } else {
                        assert_eq!(latest.id, previous, "{op:?} skip {skip} crash {crash}");
                        assert_eq!(restored(&reopened, latest.id), first);
                    }
                    // The store keeps working after the fault.
                    let next = reopened.publish(&mut second.source()).unwrap();
                    assert!(next.snapshot.id > latest.id);
                    assert_eq!(restored(&reopened, next.snapshot.id), second);
                }
            }
        }
    }
    assert!(cases > 40, "only {cases} fault cases ran");
}

/// Retention runs only after the durable publication, and a retention failure
/// does not undo it.
#[test]
fn retention_failure_does_not_fail_the_publication() {
    let dir = TestDir::new();
    let fs = FaultFs::default();
    let store =
        LocalStore::open_with(&dir.0, LocalStoreOptions::default(), Box::new(fs.clone())).unwrap();
    for marker in 1..=2 {
        store.publish(&mut image(marker).source()).unwrap();
    }
    fs.arm(Op::Remove, 0, io::ErrorKind::PermissionDenied, false);
    let report = store.publish(&mut image(3).source()).unwrap();
    assert_eq!(report.pruned, 0);
    assert_eq!(
        report.prune_error,
        Some(StoreError::Io {
            op: IoOp::Remove,
            kind: io::ErrorKind::PermissionDenied
        })
    );
    assert_eq!(store.latest().unwrap().unwrap().id, report.snapshot.id);
    // The next prune catches up.
    assert_eq!(store.prune(DEFAULT_KEEP).unwrap(), 1);
}

/// Retention never removes anything when the publication failed.
#[test]
fn no_rotation_without_a_durable_publication() {
    let dir = TestDir::new();
    let fs = FaultFs::default();
    let store =
        LocalStore::open_with(&dir.0, LocalStoreOptions::default(), Box::new(fs.clone())).unwrap();
    let ids: Vec<SnapshotId> = (1..=2)
        .map(|marker| {
            store
                .publish(&mut image(marker).source())
                .unwrap()
                .snapshot
                .id
        })
        .collect();
    fs.arm(Op::SyncDir, 0, io::ErrorKind::StorageFull, false);
    assert!(store.publish(&mut image(3).source()).is_err());
    let present = store.sequences().unwrap();
    assert_eq!(
        present,
        ids.iter().rev().map(|id| id.get()).collect::<Vec<_>>()
    );
}

/// I/O errors while reading are reported, never mistaken for corruption.
#[test]
fn read_errors_are_reported_not_skipped() {
    let dir = TestDir::new();
    let fs = FaultFs::default();
    let store =
        LocalStore::open_with(&dir.0, LocalStoreOptions::default(), Box::new(fs.clone())).unwrap();
    let id = store.publish(&mut image(1).source()).unwrap().snapshot.id;
    fs.arm(Op::List, 0, io::ErrorKind::PermissionDenied, false);
    assert!(matches!(
        store.latest(),
        Err(StoreError::Io { op: IoOp::List, .. })
    ));
    fs.arm(Op::Open, 0, io::ErrorKind::PermissionDenied, false);
    assert!(matches!(
        store.latest(),
        Err(StoreError::Io { op: IoOp::Open, .. })
    ));
    fs.arm(Op::Open, 0, io::ErrorKind::PermissionDenied, false);
    assert!(matches!(
        store.prune(DEFAULT_KEEP),
        Err(StoreError::Io { op: IoOp::Open, .. })
    ));
    assert_eq!(store.latest().unwrap().unwrap().id, id);
}

/// I/O failures of retention, deletion and restore are reported with their
/// step.
#[test]
fn retention_deletion_and_restore_faults_are_reported() {
    let io_error = |op| StoreError::Io {
        op: expected_op(op),
        kind: io::ErrorKind::PermissionDenied,
    };
    let dir = TestDir::new();
    let fs = FaultFs::default();
    let store =
        LocalStore::open_with(&dir.0, LocalStoreOptions::default(), Box::new(fs.clone())).unwrap();
    for marker in 1..=2 {
        store.publish(&mut image(marker).source()).unwrap();
    }
    // The first directory sync belongs to the publication, the second to
    // retention.
    fs.arm(Op::SyncDir, 1, io::ErrorKind::PermissionDenied, false);
    let report = store.publish(&mut image(3).source()).unwrap();
    assert_eq!(report.pruned, 0);
    assert_eq!(report.prune_error, Some(io_error(Op::SyncDir)));
    assert_eq!(store.latest().unwrap().unwrap().id, report.snapshot.id);

    fs.arm(Op::Open, 0, io::ErrorKind::PermissionDenied, false);
    assert_eq!(
        store
            .restore(report.snapshot.id, &mut ImageCollector::new())
            .err(),
        Some(io_error(Op::Open))
    );

    for op in [Op::List, Op::Remove, Op::SyncDir] {
        fs.arm(op, 0, io::ErrorKind::PermissionDenied, false);
        assert_eq!(store.delete_all(), Err(io_error(op)), "{op:?}");
    }
    store.delete_all().unwrap();
    assert_eq!(store.latest().unwrap(), None);
}

#[test]
fn file_names_round_trip() {
    assert_eq!(snapshot_name(7), "snapshot-00000000000000000007.knrs");
    assert_eq!(
        parse_snapshot_name(&snapshot_name(u64::MAX)),
        Some(u64::MAX)
    );
    assert_eq!(parse_snapshot_name("snapshot-7.knrs"), None);
    assert_eq!(
        parse_snapshot_name("snapshot-0000000000000000000a.knrs"),
        None
    );
    assert!(is_temp_name("snapshot-00000000000000000007.knrs.tmp"));
    assert!(!is_temp_name("other.tmp"));
}

mod checkpoints {
    use std::io::ErrorKind;

    use super::*;
    use crate::checkpoint::{CHECKPOINT_FORMAT_VERSION, CheckpointState, CheckpointStore};
    use crate::wal::{
        CommitPosition, IdempotencyStamp, LocalLogOptions, LocalLogStore, LogRecord, LogStore,
        WindowEntry,
    };

    fn p(n: u64) -> CommitPosition {
        CommitPosition::new(n)
    }

    fn checkpoint_image(graph_id: &str, marker: u64) -> LogicalImage {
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
        let progress = SourceProgress {
            revision: marker.to_string(),
            ..SourceProgress::default()
        };
        let nodes = (1..=marker + 1).map(|id| NodeRecord { id, active: true });
        LogicalImage::new(identity, config, progress, nodes, None).unwrap()
    }

    fn state(position: u64) -> CheckpointState {
        let mut window = crate::wal::IdempotencyWindow::with_capacity(3);
        for n in 1..=position.min(5) {
            window
                .insert(WindowEntry {
                    key: format!("k{n}"),
                    request_digest: vec![n as u8; 4],
                    position: p(n),
                    outcomes: vec![n as u8; n as usize],
                })
                .unwrap();
        }
        CheckpointState {
            position: p(position),
            window,
        }
    }

    #[test]
    fn a_checkpoint_of_a_newer_format_stops_the_listing() {
        let dir = TestDir::new();
        let store = LocalStore::open(&dir.0, LocalStoreOptions::default()).unwrap();
        let published = store
            .publish_checkpoint(&state(4), &mut checkpoint_image("g", 4).source())
            .unwrap();
        let path = store.path(published.snapshot.id.get());
        let mut bytes = fs::read(&path).unwrap();
        bytes[8..10].copy_from_slice(&3_u16.to_le_bytes());
        let crc = crate::crc::crc32c(&bytes[..12]);
        bytes[12..16].copy_from_slice(&crc.to_le_bytes());
        fs::write(&path, &bytes).unwrap();
        let refused = store.checkpoints().unwrap_err();
        assert_eq!(refused, StoreError::UnsupportedVersion { found: 3 });
        assert!(
            refused
                .to_string()
                .ends_with("this release reads snapshot version 1 and checkpoint version 2"),
            "{refused}"
        );
    }

    #[test]
    fn checkpoints_round_trip_and_snapshots_stay_readable() {
        let dir = TestDir::new();
        let store = LocalStore::open(&dir.0, LocalStoreOptions::default()).unwrap();
        // A plain snapshot (format version 1, as 1.3 wrote it).
        let plain = store.publish(&mut image(1).source()).unwrap();
        assert!(store.checkpoints().unwrap().is_empty());
        assert_eq!(store.retained_floor().unwrap(), None);

        let published = store
            .publish_checkpoint(&state(4), &mut checkpoint_image("g", 4).source())
            .unwrap();
        let bytes = fs::read(store.path(published.snapshot.id.get())).unwrap();
        assert_eq!(
            u16::from_le_bytes([bytes[8], bytes[9]]),
            CHECKPOINT_FORMAT_VERSION
        );
        let found = store.checkpoints().unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!((found[0].position, found[0].window_keys), (p(4), 3));
        // The plain snapshot is still listed by `latest`-based APIs.
        assert_eq!(restored(&store, plain.snapshot.id), image(1));
        // The checkpoint restores through both APIs.
        assert_eq!(
            restored(&store, published.snapshot.id),
            checkpoint_image("g", 4)
        );
        let mut collector = ImageCollector::new();
        let window = store
            .restore_checkpoint(&found[0], "g", &mut collector)
            .unwrap();
        assert_eq!(window, state(4).window);
        assert_eq!(collector.into_image().unwrap(), checkpoint_image("g", 4));

        // Another graph's checkpoint is refused before the sink sees it.
        let mut collector = ImageCollector::new();
        assert_eq!(
            store.restore_checkpoint(&found[0], "other", &mut collector),
            Err(StoreError::GraphMismatch {
                expected: "other".into(),
                found: "g".into()
            })
        );
        assert!(!collector.is_finished());
        // A plain snapshot is not a checkpoint.
        let pretend = CheckpointInfo {
            snapshot: plain.snapshot.clone(),
            position: p(0),
            window_keys: 0,
        };
        assert_eq!(
            store.restore_checkpoint(&pretend, "", &mut ImageCollector::new()),
            Err(StoreError::NotACheckpoint)
        );

        // Retention keeps the two newest: the floor is the older one.
        store
            .publish_checkpoint(&state(8), &mut checkpoint_image("g", 8).source())
            .unwrap();
        assert_eq!(store.retained_floor().unwrap(), Some(p(4)));
        store
            .publish_checkpoint(&state(9), &mut checkpoint_image("g", 9).source())
            .unwrap();
        let positions: Vec<_> = store
            .checkpoints()
            .unwrap()
            .iter()
            .map(|c| c.position)
            .collect();
        assert_eq!(positions, [p(9), p(8)]);
        assert_eq!(store.retained_floor().unwrap(), Some(p(8)));
    }

    #[test]
    fn invalid_checkpoint_states_are_refused() {
        let dir = TestDir::new();
        let store = LocalStore::open(&dir.0, LocalStoreOptions::default()).unwrap();
        let mut bad = state(5);
        bad.position = p(2); // window entries after the position
        assert!(matches!(
            store.publish_checkpoint(&bad, &mut checkpoint_image("g", 1).source()),
            Err(StoreError::InvalidImage(_))
        ));
        assert!(store.checkpoints().unwrap().is_empty());
    }

    /// A corrupt newest checkpoint is ignored and recovery falls back to the
    /// older retained one.
    #[test]
    fn a_corrupt_checkpoint_is_ignored() {
        let dir = TestDir::new();
        let store = LocalStore::open(&dir.0, LocalStoreOptions::default()).unwrap();
        store
            .publish_checkpoint(&state(3), &mut checkpoint_image("g", 3).source())
            .unwrap();
        let newest = store
            .publish_checkpoint(&state(6), &mut checkpoint_image("g", 6).source())
            .unwrap();
        let path = store.path(newest.snapshot.id.get());
        let mut bytes = fs::read(&path).unwrap();
        let middle = bytes.len() / 2;
        bytes[middle] ^= 0x20;
        fs::write(&path, &bytes).unwrap();
        let found = store.checkpoints().unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(found[0].position, p(3));
        assert_eq!(store.retained_floor().unwrap(), None);
    }

    fn log_record(before: u64) -> LogRecord {
        LogRecord {
            before: p(before),
            after: p(before + 1),
            operations: vec![before as u8; 20],
            idempotency: Some(IdempotencyStamp {
                key: format!("k{before}"),
                request_digest: vec![1; 8],
            }),
            outcomes: vec![2; 4],
            epoch: 0,
        }
    }

    const LOG_OPTIONS: LocalLogOptions = LocalLogOptions {
        segment_bytes: 150,
        max_record_bytes: 1024,
    };

    /// Storage-level support for recovery check R2: a process death at every
    /// mutating file-system call while checkpoints are published and the
    /// log is truncated behind them (during the write, before the rename,
    /// after the rename and before the directory sync, during segment
    /// removal). After a restart the log still holds every committed record,
    /// and every checkpoint that verifies can be rolled forward from the log:
    /// no segment it needs is missing.
    #[test]
    fn a_crash_during_checkpoints_and_truncation_loses_nothing() {
        for (crash_points, calls) in (0..).enumerate() {
            let dir = TestDir::new();
            let snapshots = dir.0.join("snapshots");
            let wal = dir.0.join("wal");
            {
                // Setup without faults: 12 committed records, one checkpoint.
                let log = LocalLogStore::create(&wal, "g", p(0), LOG_OPTIONS).unwrap();
                for n in 0..12 {
                    log.append(&log_record(n)).unwrap();
                }
                log.sync().unwrap();
                let store = LocalStore::open(&snapshots, LocalStoreOptions::default()).unwrap();
                store
                    .publish_checkpoint(&state(3), &mut checkpoint_image("g", 3).source())
                    .unwrap();
            }
            let faults = FaultFs::default();
            faults.crash_after(calls);
            let workload = || -> Result<(), Box<dyn std::error::Error>> {
                let (log, _) =
                    LocalLogStore::open_with(&wal, "g", LOG_OPTIONS, Box::new(faults.clone()))?;
                let store = LocalStore::open_with(
                    &snapshots,
                    LocalStoreOptions::default(),
                    Box::new(faults.clone()),
                )?;
                for position in [6, 9, 12] {
                    store.publish_checkpoint(
                        &state(position),
                        &mut checkpoint_image("g", position).source(),
                    )?;
                    if let Some(floor) = store.retained_floor()? {
                        log.remove_segments(floor)?;
                    }
                }
                Ok(())
            };
            let result = workload();
            if !faults.dead() {
                result.unwrap();
                assert!(crash_points > 30, "{crash_points}");
                return;
            }

            let opened = LocalLogStore::open(&wal, "g", LOG_OPTIONS);
            assert!(opened.is_ok(), "crash after {calls} calls: {opened:?}");
            let (log, report) = opened.unwrap();
            assert_eq!(report.last, p(12), "crash after {calls} calls");
            let store = LocalStore::open(&snapshots, LocalStoreOptions::default()).unwrap();
            let checkpoints = store.checkpoints().unwrap();
            assert!(!checkpoints.is_empty(), "crash after {calls} calls");
            for checkpoint in &checkpoints {
                assert!(
                    log.first_position() <= checkpoint.position,
                    "crash after {calls} calls: checkpoint at {} but log starts at {}",
                    checkpoint.position,
                    log.first_position()
                );
                let mut collector = ImageCollector::new();
                let window = store
                    .restore_checkpoint(checkpoint, "g", &mut collector)
                    .unwrap();
                assert_eq!(window, state(checkpoint.position.get()).window);
                let mut replayed = 0;
                log.read_from(checkpoint.position, &mut |_| {
                    replayed += 1;
                    Ok(())
                })
                .unwrap();
                assert_eq!(replayed, 12 - checkpoint.position.get());
            }
        }
    }

    #[test]
    fn checkpoint_listing_reports_io_errors() {
        let dir = TestDir::new();
        let faults = FaultFs::default();
        let store = LocalStore::open_with(
            &dir.0,
            LocalStoreOptions::default(),
            Box::new(faults.clone()),
        )
        .unwrap();
        store
            .publish_checkpoint(&state(1), &mut checkpoint_image("g", 1).source())
            .unwrap();
        faults.arm(Op::Open, 0, ErrorKind::PermissionDenied, false);
        assert_eq!(
            store.checkpoints(),
            Err(StoreError::Io {
                op: IoOp::Open,
                kind: ErrorKind::PermissionDenied
            })
        );
    }
}
