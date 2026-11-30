//! Local store behavior through the public API: publication and restore,
//! retention, recovery after an interrupted write, and the store lock between
//! threads and between processes.

use std::fs;
use std::io::{BufRead, BufReader};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier, PoisonError, RwLock, RwLockReadGuard};
use std::time::{SystemTime, UNIX_EPOCH};

use knotrel_storage::{
    DEFAULT_KEEP, EdgeRecord, GraphConfig, GraphIdentity, ImageCollector, ImageError, ImageHeader,
    ImageLimits, ImageSource, IoOp, Limit, LocalStore, LocalStoreOptions, LogicalImage, NodeRecord,
    SnapshotId, SnapshotStore, SourceProgress, StoreError,
};

/// Serializes spawning a child process against every test that holds a store
/// lock. Spawning copies all of this process's open descriptors into the
/// child until it executes its program, and the advisory lock belongs to the
/// open file, not to the process. A test that drops its store while another
/// test spawns could otherwise find the lock still held by the half-started
/// child and see `Locked` when it reopens the directory (seen on Linux CI).
/// Each [`TestDir`] holds a read guard for the whole test; a spawn takes the
/// write guard, so it waits until no other test holds a lock.
static SPAWN: RwLock<()> = RwLock::new(());

/// A unique temporary directory, removed on drop. Unless created with
/// [`TestDir::unguarded`], it keeps the test from overlapping a spawn.
struct TestDir(PathBuf, Option<RwLockReadGuard<'static, ()>>);

impl TestDir {
    fn new() -> Self {
        let mut dir = Self::unguarded();
        dir.1 = Some(SPAWN.read().unwrap_or_else(PoisonError::into_inner));
        dir
    }

    /// For the test that spawns: it takes the write guard itself.
    fn unguarded() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        Self(
            std::env::temp_dir().join(format!(
                "knotrel-storage-it-{}-{}-{nanos}",
                std::process::id(),
                COUNTER.fetch_add(1, Ordering::Relaxed)
            )),
            None,
        )
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn image(marker: u64) -> LogicalImage {
    let config = GraphConfig {
        engine: "compact-bfs".into(),
        authority: "external".into(),
        persistence: "snapshot".into(),
        ..GraphConfig::default()
    };
    let progress = SourceProgress {
        generation: marker,
        revision: (marker * 10).to_string(),
        source_id: Some("source".into()),
        source_epoch: Some("epoch".into()),
        source_position: Some(format!("pos-{marker}")),
        delivery_sequence: marker * 10,
    };
    let nodes = (1..=20 + marker).map(|id| NodeRecord {
        id,
        active: id % 7 != 0,
    });
    let edges = (1..10).map(|i| EdgeRecord::new(i, i + 1, i % 3 != 0).unwrap());
    LogicalImage::new(GraphIdentity::default(), config, progress, nodes, edges).unwrap()
}

fn open(dir: &Path) -> LocalStore {
    LocalStore::open(dir, LocalStoreOptions::default()).unwrap()
}

fn restored(store: &LocalStore, id: SnapshotId) -> LogicalImage {
    let mut collector = ImageCollector::new();
    store.restore(id, &mut collector).unwrap();
    collector.into_image().unwrap()
}

fn snapshot_files(dir: &Path) -> Vec<String> {
    let mut names: Vec<String> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .filter(|name| name.starts_with("snapshot-"))
        .collect();
    names.sort();
    names
}

fn file_of(dir: &Path, id: SnapshotId) -> PathBuf {
    dir.join(format!("snapshot-{:020}.knrs", id.get()))
}

#[test]
fn publish_latest_restore() {
    let dir = TestDir::new();
    let store = open(&dir.0);
    assert_eq!(store.dir(), dir.0);
    assert_eq!(SnapshotId::new(42).to_string(), "42");
    assert_eq!(store.latest().unwrap(), None);
    assert_eq!(
        store.restore(SnapshotId::new(1), &mut ImageCollector::new()),
        Err(StoreError::NotFound)
    );
    let first = store.publish(&mut image(1).source()).unwrap();
    let second = store.publish(&mut image(2).source()).unwrap();
    assert!(second.snapshot.id > first.snapshot.id);
    assert_eq!(&second.snapshot.header, image(2).header());
    let latest = store.latest().unwrap().unwrap();
    assert_eq!(latest, second.snapshot);
    assert_eq!(restored(&store, latest.id), image(2));
    assert_eq!(restored(&store, first.snapshot.id), image(1));
    assert_eq!(
        fs::metadata(file_of(&dir.0, latest.id)).unwrap().len(),
        latest.size_bytes
    );
}

/// A lock file that cannot be opened is reported as a lock failure.
#[test]
fn unusable_lock_file_is_reported() {
    let dir = TestDir::new();
    fs::create_dir_all(dir.0.join("store.lock")).unwrap();
    assert!(matches!(
        LocalStore::open(&dir.0, LocalStoreOptions::default()),
        Err(StoreError::Io { op: IoOp::Lock, .. })
    ));
}

/// The same image published in two stores gives byte-identical files.
#[test]
fn published_files_are_deterministic() {
    let (a, b) = (TestDir::new(), TestDir::new());
    let id_a = open(&a.0)
        .publish(&mut image(5).source())
        .unwrap()
        .snapshot
        .id;
    let id_b = open(&b.0)
        .publish(&mut image(5).source())
        .unwrap()
        .snapshot
        .id;
    assert_eq!(
        fs::read(file_of(&a.0, id_a)).unwrap(),
        fs::read(file_of(&b.0, id_b)).unwrap()
    );
}

/// Retention keeps the newest `keep` (default 2) after every publication.
#[test]
fn retention_keeps_the_newest_two_by_default() {
    let dir = TestDir::new();
    let store = open(&dir.0);
    assert_eq!(store.options().keep, DEFAULT_KEEP);
    let mut ids = Vec::new();
    for marker in 1..=5 {
        let report = store.publish(&mut image(marker).source()).unwrap();
        assert_eq!(report.prune_error, None);
        assert_eq!(report.pruned, usize::from(marker > 2));
        ids.push(report.snapshot.id);
        assert!(snapshot_files(&dir.0).len() <= 2);
    }
    assert_eq!(
        snapshot_files(&dir.0),
        vec![
            format!("snapshot-{:020}.knrs", ids[3].get()),
            format!("snapshot-{:020}.knrs", ids[4].get()),
        ]
    );
    assert_eq!(store.prune(NonZeroUsize::MIN).unwrap(), 1);
    assert_eq!(store.latest().unwrap().unwrap().id, ids[4]);
}

/// A corrupt newest snapshot is skipped by `latest` and does not count as a
/// kept snapshot in retention.
#[test]
fn corrupt_snapshots_are_skipped_and_never_counted() {
    let dir = TestDir::new();
    let options = LocalStoreOptions {
        keep: NonZeroUsize::new(5).unwrap(),
        ..LocalStoreOptions::default()
    };
    let store = LocalStore::open(&dir.0, options).unwrap();
    let ids: Vec<SnapshotId> = (1..=3)
        .map(|m| store.publish(&mut image(m).source()).unwrap().snapshot.id)
        .collect();
    // Flip one byte in the middle of the newest file.
    let newest = file_of(&dir.0, ids[2]);
    let mut bytes = fs::read(&newest).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0x10;
    fs::write(&newest, bytes).unwrap();

    assert_eq!(store.latest().unwrap().unwrap().id, ids[1]);
    let mut collector = ImageCollector::new();
    assert!(matches!(
        store.restore(ids[2], &mut collector),
        Err(StoreError::Corrupt(_))
    ));
    assert!(!collector.is_finished());
    // keep = 1 keeps ids[1] (newest valid); the corrupt newer file stays,
    // the older one goes.
    assert_eq!(store.prune(NonZeroUsize::MIN).unwrap(), 1);
    assert!(file_of(&dir.0, ids[2]).exists());
    assert!(file_of(&dir.0, ids[1]).exists());
    assert!(!file_of(&dir.0, ids[0]).exists());
    // After the next publication the corrupt one is older than the cutoff.
    let next = store.publish(&mut image(4).source()).unwrap().snapshot.id;
    assert_eq!(store.prune(NonZeroUsize::MIN).unwrap(), 2);
    assert_eq!(snapshot_files(&dir.0).len(), 1);
    assert_eq!(store.latest().unwrap().unwrap().id, next);
}

/// An interrupted write (killed process) leaves the last valid snapshot
/// recoverable: a leftover temporary file is removed on open, a torn final
/// file is skipped, and new snapshots get larger IDs.
#[test]
fn interrupted_write_leaves_the_last_valid_snapshot() {
    let dir = TestDir::new();
    let store = open(&dir.0);
    let valid = store.publish(&mut image(1).source()).unwrap().snapshot.id;
    let full = fs::read(file_of(&dir.0, valid)).unwrap();
    drop(store);

    // A killed publication: a partial temporary file...
    let temp = dir
        .0
        .join(format!("snapshot-{:020}.knrs.tmp", valid.get() + 1));
    fs::write(&temp, &full[..full.len() / 3]).unwrap();
    // ...and, as after a power loss on a file system that broke its
    // promises, a torn final file of a later sequence.
    let torn = dir.0.join(format!("snapshot-{:020}.knrs", valid.get() + 2));
    fs::write(&torn, &full[..full.len() - 1]).unwrap();

    let store = open(&dir.0);
    assert!(!temp.exists(), "leftover temporary file not removed");
    let latest = store.latest().unwrap().unwrap();
    assert_eq!(latest.id, valid);
    assert_eq!(restored(&store, latest.id), image(1));
    let next = store.publish(&mut image(2).source()).unwrap().snapshot.id;
    assert!(next.get() > valid.get() + 2);
    assert_eq!(store.latest().unwrap().unwrap().id, next);
}

/// A source that cancels mid-stream, like a snapshot interrupted by
/// shutdown.
struct CancelAfter {
    inner: LogicalImage,
    position: usize,
    cancel_at: usize,
}

impl ImageSource for CancelAfter {
    fn header(&mut self) -> Result<ImageHeader, ImageError> {
        Ok(self.inner.header().clone())
    }
    fn next_node(&mut self) -> Result<Option<NodeRecord>, ImageError> {
        if self.position == self.cancel_at {
            return Err(ImageError::Cancelled);
        }
        self.position += 1;
        Ok(self.inner.nodes().get(self.position - 1).copied())
    }
    fn next_edge(&mut self) -> Result<Option<EdgeRecord>, ImageError> {
        Ok(None)
    }
}

#[test]
fn cancelled_publication_keeps_the_previous_snapshot() {
    let dir = TestDir::new();
    let store = open(&dir.0);
    let previous = store.publish(&mut image(1).source()).unwrap().snapshot.id;
    for cancel_at in [0, 5] {
        let mut source = CancelAfter {
            inner: image(2),
            position: 0,
            cancel_at,
        };
        assert_eq!(
            store.publish(&mut source).err(),
            Some(StoreError::Cancelled)
        );
        assert_eq!(snapshot_files(&dir.0).len(), 1, "temporary file left");
        assert_eq!(store.latest().unwrap().unwrap().id, previous);
    }
}

#[test]
fn restore_limits_apply_to_restore_and_latest() {
    let dir = TestDir::new();
    let id = open(&dir.0)
        .publish(&mut image(1).source())
        .unwrap()
        .snapshot
        .id;
    let options = LocalStoreOptions {
        limits: ImageLimits {
            max_nodes: Some(10),
            max_edges: None,
        },
        ..LocalStoreOptions::default()
    };
    let store = LocalStore::open(&dir.0, options).unwrap();
    assert!(matches!(
        store.restore(id, &mut ImageCollector::new()),
        Err(StoreError::LimitExceeded {
            what: Limit::Nodes,
            ..
        })
    ));
    assert_eq!(store.latest().unwrap(), None);
}

#[test]
fn delete_all_removes_every_snapshot() {
    let dir = TestDir::new();
    let store = open(&dir.0);
    for marker in 1..=2 {
        store.publish(&mut image(marker).source()).unwrap();
    }
    fs::write(dir.0.join("unrelated.txt"), b"kept").unwrap();
    store.delete_all().unwrap();
    assert!(snapshot_files(&dir.0).is_empty());
    assert!(dir.0.join("unrelated.txt").exists());
    assert_eq!(store.latest().unwrap(), None);
    // The store stays usable.
    let id = store.publish(&mut image(3).source()).unwrap().snapshot.id;
    assert_eq!(restored(&store, id), image(3));
}

/// Two writers racing for the same directory: exactly one gets the lock,
/// the other is refused and the winner's publications are intact. The lock
/// is released when the owner is dropped.
#[test]
fn concurrent_writers_respect_the_lock() {
    let dir = TestDir::new();
    let path = Arc::new(dir.0.clone());
    let barrier = Arc::new(Barrier::new(2));
    let handles: Vec<_> = (0..2u64)
        .map(|writer| {
            let (path, barrier) = (Arc::clone(&path), Arc::clone(&barrier));
            std::thread::spawn(move || {
                barrier.wait();
                let store = LocalStore::open(path.as_path(), LocalStoreOptions::default());
                let result = store.map(|store| {
                    let id = store
                        .publish(&mut image(writer + 1).source())
                        .unwrap()
                        .snapshot
                        .id;
                    // Hold the lock until the other writer has tried.
                    barrier.wait();
                    (store, id, writer)
                });
                if result.is_err() {
                    barrier.wait();
                }
                result.map(|(store, id, writer)| {
                    drop(store);
                    (id, writer)
                })
            })
        })
        .collect();
    let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let winners: Vec<_> = results.iter().filter_map(|r| r.as_ref().ok()).collect();
    assert_eq!(winners.len(), 1, "{results:?}");
    assert!(results.iter().any(|r| r == &Err(StoreError::Locked)));
    let (id, writer) = *winners[0];
    let store = open(&dir.0);
    assert_eq!(restored(&store, id), image(writer + 1));
}

const CHILD_ENV: &str = "KNOTREL_STORAGE_LOCK_CHILD_DIR";
const CHILD_READY: &str = "KNOTREL_STORAGE_CHILD_LOCKED";

/// Child-process half of `lock_is_held_across_processes`: holds the store
/// lock until its stdin closes. Does nothing in a normal test run.
#[test]
fn lock_holder_child() {
    let Some(dir) = std::env::var_os(CHILD_ENV) else {
        return;
    };
    let store = LocalStore::open(PathBuf::from(dir), LocalStoreOptions::default()).unwrap();
    println!("{CHILD_READY}");
    let mut line = String::new();
    let _ = std::io::stdin().read_line(&mut line);
    drop(store);
}

/// The lock excludes another process, and the operating system releases it
/// when that process is killed.
#[test]
fn lock_is_held_across_processes() {
    let dir = TestDir::unguarded();
    // No other test holds a store lock while the child is being spawned.
    let spawning = SPAWN.write().unwrap_or_else(PoisonError::into_inner);
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "lock_holder_child",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD_ENV, &dir.0)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    drop(spawning);
    let stdout = child.stdout.take().unwrap();
    let ready = BufReader::new(stdout)
        .lines()
        .map_while(Result::ok)
        .any(|line| line.contains(CHILD_READY));
    assert!(ready, "child did not take the lock");

    assert_eq!(
        LocalStore::open(&dir.0, LocalStoreOptions::default()).err(),
        Some(StoreError::Locked)
    );
    child.kill().unwrap();
    child.wait().unwrap();
    let store = open(&dir.0);
    store.publish(&mut image(1).source()).unwrap();
}
