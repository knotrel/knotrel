//! Fault injection at every publication step through the private I/O layer.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use super::*;
use crate::image::{GraphConfig, GraphIdentity, ImageCollector, LogicalImage, SourceProgress};

/// A unique temporary directory, removed on drop.
struct TestDir(PathBuf);

impl TestDir {
    fn new() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let name = format!(
            "knotrel-storage-unit-{}-{}-{nanos}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        );
        Self(std::env::temp_dir().join(name))
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Create,
    Write,
    Sync,
    Rename,
    SyncDir,
    Remove,
    List,
    Open,
}

#[derive(Debug, Default)]
struct Plan {
    /// Fail the matching call after skipping this many of them.
    fail: Option<(Op, usize, io::ErrorKind)>,
    /// After the fault, every later call fails too, as if the process died
    /// (no cleanup reaches the disk).
    crash: bool,
    dead: Option<io::ErrorKind>,
}

#[derive(Debug, Clone, Default)]
struct FaultFs {
    plan: Arc<Mutex<Plan>>,
}

impl FaultFs {
    fn arm(&self, op: Op, skip: usize, kind: io::ErrorKind, crash: bool) {
        let mut plan = self.plan.lock().unwrap();
        plan.fail = Some((op, skip, kind));
        plan.crash = crash;
        plan.dead = None;
    }

    /// Whether the armed fault has not fired yet.
    fn pending(&self) -> bool {
        self.plan.lock().unwrap().fail.is_some()
    }

    fn check(&self, op: Op) -> io::Result<()> {
        let mut plan = self.plan.lock().unwrap();
        if let Some(kind) = plan.dead {
            return Err(kind.into());
        }
        if let Some((fault, skip, kind)) = plan.fail
            && fault == op
        {
            if skip == 0 {
                plan.fail = None;
                if plan.crash {
                    plan.dead = Some(kind);
                }
                return Err(kind.into());
            }
            plan.fail = Some((fault, skip - 1, kind));
        }
        Ok(())
    }
}

/// Writes at most 7 bytes per call, so a publication makes many write calls
/// and a fault at call `n` leaves a partial file.
struct FaultFile {
    file: File,
    fs: FaultFs,
}

impl Write for FaultFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.fs.check(Op::Write)?;
        self.file.write(&buf[..buf.len().min(7)])
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

impl WriteFile for FaultFile {
    fn sync(&mut self) -> io::Result<()> {
        self.fs.check(Op::Sync)?;
        self.file.sync_all()
    }
}

impl Fs for FaultFs {
    fn create_new(&self, path: &Path) -> io::Result<Box<dyn WriteFile>> {
        self.check(Op::Create)?;
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;
        Ok(Box::new(FaultFile {
            file,
            fs: self.clone(),
        }))
    }

    fn open(&self, path: &Path) -> io::Result<(Box<dyn Read + Send>, u64)> {
        self.check(Op::Open)?;
        RealFs.open(path)
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.check(Op::Rename)?;
        RealFs.rename(from, to)
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        self.check(Op::SyncDir)?;
        RealFs.sync_dir(dir)
    }

    fn remove(&self, path: &Path) -> io::Result<()> {
        self.check(Op::Remove)?;
        RealFs.remove(path)
    }

    fn list(&self, dir: &Path) -> io::Result<Vec<String>> {
        self.check(Op::List)?;
        RealFs.list(dir)
    }
}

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
    match op {
        Op::Create => IoOp::Create,
        Op::Write => IoOp::Write,
        Op::Sync => IoOp::Sync,
        Op::Rename => IoOp::Rename,
        Op::SyncDir => IoOp::SyncDir,
        Op::Remove => IoOp::Remove,
        Op::List => IoOp::List,
        Op::Open => IoOp::Open,
    }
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
