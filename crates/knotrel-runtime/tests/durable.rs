//! The durable commit path (ADR 0019) on the local stores: commit and
//! replay, mutation idempotency, group commit, sync failure, checkpoints and
//! retention, and recovery checks R1 and R2 of the integration specification
//! on a small set-of-nodes state.

use std::collections::BTreeSet;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use knotrel_runtime::{
    AdmissionLimits, DurableLog, DurableOptions, DurableStores, GroupCommit, GroupWriteError,
    Growth, Lane, RecoveryError, Runtime, RuntimeConfig, TenantId, TenantQuotas, recover,
};
use knotrel_storage::checkpoint::{CheckpointState, CheckpointStore};
use knotrel_storage::wal::{
    CommitPosition, HoldId, IdempotencyLookup, IdempotencyStamp, LocalLogOptions, LocalLogStore,
    LogRecord, LogStore, MemoryLogStore, SegmentInfo, WalError,
};
use knotrel_storage::{
    GraphConfig, GraphIdentity, LocalStore, LocalStoreOptions, LogicalImage, NodeRecord,
    SourceProgress,
};

const GRAPH: &str = "g-durable";

/// A unique temporary directory, removed on drop.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "knotrel-runtime-durable-{name}-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        Self(dir)
    }

    fn wal(&self) -> PathBuf {
        self.0.join("wal")
    }

    fn snapshots(&self) -> PathBuf {
        self.0.join("snapshots")
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The test state: a set of nodes, its version (the commit position) and
/// its durable log.
#[derive(Debug)]
struct Nodes {
    nodes: BTreeSet<u64>,
    version: u64,
    log: Option<DurableLog>,
}

impl GroupCommit for Nodes {
    type Error = knotrel_runtime::DurabilityError;

    fn commit(&mut self) -> Result<(), Self::Error> {
        self.log.as_mut().expect("durable").commit()
    }
}

/// Operations: node IDs to add, little-endian. Outcomes: one byte per
/// operation, 1 if it changed the graph.
fn encode(ops: &[u64]) -> Vec<u8> {
    ops.iter().flat_map(|op| op.to_le_bytes()).collect()
}

fn decode(bytes: &[u8]) -> Vec<u64> {
    bytes
        .as_chunks::<8>()
        .0
        .iter()
        .map(|chunk| u64::from_le_bytes(*chunk))
        .collect()
}

fn apply(nodes: &mut BTreeSet<u64>, version: &mut u64, ops: &[u64]) -> Vec<u8> {
    ops.iter()
        .map(|&node| {
            let changed = nodes.insert(node);
            if changed {
                *version += 1;
            }
            u8::from(changed)
        })
        .collect()
}

/// What a write answered.
#[derive(Debug, PartialEq, Eq)]
enum Answer {
    Applied(Vec<u8>),
    Replayed(Vec<u8>),
    Reused,
}

/// One mutating request on the commit path, without the sync.
fn write(state: &mut Nodes, ops: &[u64], key: Option<&str>) -> Answer {
    let digest = encode(ops).iter().fold(vec![0u8; 8], |mut acc, byte| {
        acc[usize::from(*byte) % 8] ^= byte.wrapping_add(1);
        acc
    });
    let log = state.log.as_ref().expect("durable");
    if let Some(key) = key {
        match log.lookup(key, &digest) {
            IdempotencyLookup::Replay(entry) => return Answer::Replayed(entry.outcomes.clone()),
            IdempotencyLookup::Conflict(_) => return Answer::Reused,
            IdempotencyLookup::Absent => {}
        }
    }
    let before = state.version;
    let outcomes = apply(&mut state.nodes, &mut state.version, ops);
    if state.version != before {
        let record = LogRecord {
            before: CommitPosition::new(before),
            after: CommitPosition::new(state.version),
            operations: encode(ops),
            idempotency: key.map(|key| IdempotencyStamp {
                key: key.to_owned(),
                request_digest: digest,
            }),
            outcomes: outcomes.clone(),
        };
        state.log.as_mut().unwrap().stage(record).expect("stage");
    }
    Answer::Applied(outcomes)
}

/// One request, staged and synced.
fn commit(state: &mut Nodes, ops: &[u64], key: Option<&str>) -> Answer {
    let answer = write(state, ops, key);
    state.log.as_mut().unwrap().sync().expect("sync");
    answer
}

fn image(nodes: &BTreeSet<u64>, version: u64) -> LogicalImage {
    LogicalImage::new(
        GraphIdentity {
            graph_id: GRAPH.into(),
            store_key: GRAPH.as_bytes().to_vec(),
            ..GraphIdentity::default()
        },
        GraphConfig {
            engine: "compact-bfs".into(),
            authority: "knotrel".into(),
            persistence: "wal".into(),
            ..GraphConfig::default()
        },
        SourceProgress {
            revision: version.to_string(),
            ..SourceProgress::default()
        },
        nodes.iter().map(|&id| NodeRecord { id, active: true }),
        [],
    )
    .unwrap()
}

/// Takes a checkpoint as the server does: capture under the lock, publish
/// off-lock.
fn checkpoint(state: &Nodes) -> knotrel_runtime::CheckpointReport {
    let ticket = state.log.as_ref().unwrap().begin_checkpoint().unwrap();
    let copy = image(&state.nodes, state.version);
    ticket.publish(&copy).unwrap()
}

fn log_options() -> LocalLogOptions {
    LocalLogOptions {
        segment_bytes: 256,
        ..LocalLogOptions::default()
    }
}

fn checkpoint_store(dir: &TempDir) -> LocalStore {
    LocalStore::open(
        dir.snapshots(),
        LocalStoreOptions {
            keep: NonZeroUsize::new(2).unwrap(),
            ..LocalStoreOptions::default()
        },
    )
    .unwrap()
}

fn stores(
    log: Arc<dyn LogStore>,
    checkpoints: LocalStore,
    options: DurableOptions,
) -> DurableStores {
    DurableStores {
        graph_id: GRAPH.into(),
        log,
        checkpoints: Arc::new(checkpoints),
        options,
    }
}

fn recover_nodes(stores: DurableStores) -> Result<Nodes, RecoveryError> {
    let recovered = recover(
        stores,
        |image, position| {
            let nodes = image
                .map(|image| image.nodes().iter().map(|node| node.id).collect())
                .unwrap_or_default();
            Ok((nodes, position.get()))
        },
        |(nodes, version), record| {
            let outcomes = apply(nodes, version, &decode(&record.operations));
            if outcomes != record.outcomes {
                return Err("outcomes differ".into());
            }
            Ok(CommitPosition::new(*version))
        },
    )?;
    let (nodes, version) = recovered.state;
    assert_eq!(version, recovered.log.position().get());
    Ok(Nodes {
        nodes,
        version,
        log: Some(recovered.log),
    })
}

/// Opens (or creates) the graph's stores in `dir` and recovers it.
fn open_with(dir: &TempDir, options: DurableOptions) -> Result<Nodes, RecoveryError> {
    let log = match LocalLogStore::open(dir.wal(), GRAPH, log_options()) {
        Ok((log, _report)) => log,
        Err(WalError::NotFound) => {
            LocalLogStore::create(dir.wal(), GRAPH, CommitPosition::ZERO, log_options()).unwrap()
        }
        Err(error) => return Err(RecoveryError::Log(error)),
    };
    recover_nodes(stores(Arc::new(log), checkpoint_store(dir), options))
}

fn open(dir: &TempDir) -> Nodes {
    open_with(dir, DurableOptions::default()).unwrap()
}

fn set(nodes: &[u64]) -> BTreeSet<u64> {
    nodes.iter().copied().collect()
}

#[test]
fn committed_writes_survive_a_restart() {
    let dir = TempDir::new("restart");
    let mut graph = open(&dir);
    assert_eq!(graph.version, 0);
    assert_eq!(
        commit(&mut graph, &[1, 2], None),
        Answer::Applied(vec![1, 1])
    );
    assert_eq!(
        commit(&mut graph, &[2, 3], None),
        Answer::Applied(vec![0, 1])
    );
    // A batch that changes nothing writes no record.
    assert_eq!(commit(&mut graph, &[3], None), Answer::Applied(vec![0]));
    assert_eq!(
        graph.log.as_ref().unwrap().position(),
        CommitPosition::new(3)
    );
    drop(graph);

    let graph = open(&dir);
    assert_eq!(graph.nodes, set(&[1, 2, 3]));
    assert_eq!(graph.version, 3);
}

#[test]
fn r1_crash_after_commit_before_the_response_then_retry() {
    let dir = TempDir::new("r1");
    let mut graph = open(&dir);
    commit(&mut graph, &[10], None);
    // The mutation is synced; the process stops before the response.
    let original = commit(&mut graph, &[11, 12], Some("key-1"));
    assert_eq!(original, Answer::Applied(vec![1, 1]));
    drop(graph);

    let mut graph = open(&dir);
    assert_eq!(graph.nodes, set(&[10, 11, 12]));
    let version = graph.version;
    // The retry returns the original outcome and applies nothing.
    assert_eq!(
        commit(&mut graph, &[11, 12], Some("key-1")),
        Answer::Replayed(vec![1, 1])
    );
    assert_eq!(graph.version, version);
    // The same key with a different request is refused.
    assert_eq!(commit(&mut graph, &[13], Some("key-1")), Answer::Reused);
    assert_eq!(graph.version, version);
    assert!(!graph.nodes.contains(&13));
    drop(graph);
    // Present exactly once, also after another restart.
    let graph = open(&dir);
    assert_eq!(graph.nodes, set(&[10, 11, 12]));
    assert_eq!(graph.version, version);
}

#[test]
fn the_window_survives_checkpoints_and_restarts_and_evicts_the_oldest_key() {
    let dir = TempDir::new("window");
    let options = DurableOptions {
        window_keys: 3,
        ..DurableOptions::default()
    };
    let mut graph = open_with(&dir, options).unwrap();
    commit(&mut graph, &[1], Some("a"));
    commit(&mut graph, &[2], Some("b"));
    checkpoint(&graph);
    commit(&mut graph, &[3], Some("c"));
    drop(graph);

    let mut graph = open_with(&dir, options).unwrap();
    assert_eq!(graph.log.as_ref().unwrap().window().len(), 3);
    assert_eq!(
        commit(&mut graph, &[1], Some("a")),
        Answer::Replayed(vec![1])
    );
    // A fourth key evicts the oldest one, `a`.
    commit(&mut graph, &[4], Some("d"));
    checkpoint(&graph);
    drop(graph);

    let mut graph = open_with(&dir, options).unwrap();
    let window = graph.log.as_ref().unwrap().window();
    let keys: Vec<&str> = window.iter().map(|entry| entry.key.as_str()).collect();
    assert_eq!(keys, ["b", "c", "d"]);
    // `a` is no longer deduplicated: the retry runs again (and changes
    // nothing, since node 1 exists).
    assert_eq!(
        commit(&mut graph, &[1], Some("a")),
        Answer::Applied(vec![0])
    );
}

#[test]
fn checkpoints_bound_the_log_and_respect_holds() {
    let dir = TempDir::new("retention");
    let mut graph = open(&dir);
    for node in 0..40 {
        commit(&mut graph, &[node], None);
    }
    let log = Arc::clone(graph.log.as_ref().unwrap().log());
    let segments_before = log.segments_from(CommitPosition::ZERO).unwrap().len();
    assert!(segments_before > 3, "{segments_before} segments");
    // One checkpoint: fewer than two are published, nothing is removable.
    let first = checkpoint(&graph);
    assert_eq!(first.position, CommitPosition::new(40));
    assert_eq!(first.removed_segments, 0);
    // A hold at 20 keeps every segment holding a record after 20.
    let hold: HoldId = log.place_hold(CommitPosition::new(20)).unwrap();
    for node in 40..80 {
        commit(&mut graph, &[node], None);
    }
    let second = checkpoint(&graph);
    assert!(second.retention_error.is_none());
    let remaining: Vec<SegmentInfo> = log.segments_from(CommitPosition::ZERO).unwrap();
    assert!(remaining[0].base <= CommitPosition::new(20));
    log.release_hold(hold).unwrap();
    for node in 80..90 {
        commit(&mut graph, &[node], None);
    }
    let third = checkpoint(&graph);
    assert!(third.removed_segments > 0);
    // Never past the older retained checkpoint (80).
    assert!(log.first_position() <= CommitPosition::new(80));
    assert!(log.first_position() > CommitPosition::new(20));
    drop((log, graph));

    let graph = open(&dir);
    assert_eq!(graph.nodes, (0..90).collect());
}

#[test]
fn a_checkpoint_is_due_by_size_and_one_runs_at_a_time() {
    let dir = TempDir::new("due");
    let options = DurableOptions {
        checkpoint_bytes: 1024,
        ..DurableOptions::default()
    };
    let mut graph = open_with(&dir, options).unwrap();
    assert!(!graph.log.as_ref().unwrap().checkpoint_due());
    let mut node = 0;
    while !graph.log.as_ref().unwrap().checkpoint_due() {
        commit(&mut graph, &[node], None);
        node += 1;
        assert!(node < 1000, "never due");
    }
    let log = graph.log.as_ref().unwrap();
    assert!(log.bytes_since_checkpoint() >= 1024);
    let ticket = log.begin_checkpoint().unwrap();
    assert!(log.begin_checkpoint().is_none());
    assert!(!log.checkpoint_due());
    ticket.publish(&image(&graph.nodes, graph.version)).unwrap();
    let log = graph.log.as_ref().unwrap();
    assert_eq!(log.bytes_since_checkpoint(), 0);
    assert!(!log.checkpoint_due());
    // Disabled with 0.
    let off = DurableOptions {
        checkpoint_bytes: 0,
        ..DurableOptions::default()
    };
    drop(graph);
    let mut graph = open_with(&dir, off).unwrap();
    for node in 1000..1100 {
        commit(&mut graph, &[node], None);
    }
    assert!(!graph.log.as_ref().unwrap().checkpoint_due());
}

/// Copies the newest checkpoint file of `dir` and returns (source, copy).
fn newest_checkpoint(dir: &Path) -> PathBuf {
    let mut names: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "knrs"))
        .collect();
    names.sort();
    names.pop().expect("a checkpoint")
}

/// Builds a graph with two published checkpoints (at 20 and 40) and
/// committed records up to 50, then closes it.
fn graph_with_checkpoints(dir: &TempDir) {
    let mut graph = open(dir);
    for node in 0..20 {
        commit(&mut graph, &[node], Some(&format!("k{node}")));
    }
    checkpoint(&graph);
    for node in 20..40 {
        commit(&mut graph, &[node], None);
    }
    checkpoint(&graph);
    for node in 40..50 {
        commit(&mut graph, &[node], None);
    }
}

/// After a restart, the graph is at exactly the last committed position and
/// every segment a retained checkpoint needs is present.
fn assert_recovered_at_50(dir: &TempDir) {
    let graph = open(dir);
    assert_eq!(graph.version, 50);
    assert_eq!(graph.nodes, (0..50).collect());
    drop(graph);
    let floor = checkpoint_store(dir).retained_floor().unwrap();
    let (log, _) = LocalLogStore::open(dir.wal(), GRAPH, log_options()).unwrap();
    if let Some(floor) = floor {
        assert!(log.first_position() <= floor);
    }
    drop(log);
    // The window came through too.
    let mut graph = open(dir);
    assert_eq!(
        commit(&mut graph, &[3], Some("k3")),
        Answer::Replayed(vec![1])
    );
}

#[test]
fn r2_crash_while_writing_the_checkpoint() {
    let dir = TempDir::new("r2-write");
    graph_with_checkpoints(&dir);
    // A partial temporary file of a third publication.
    let newest = newest_checkpoint(&dir.snapshots());
    let bytes = std::fs::read(&newest).unwrap();
    let temp = dir
        .snapshots()
        .join("snapshot-00000000000000000099.knrs.tmp");
    std::fs::write(&temp, &bytes[..bytes.len() / 2]).unwrap();
    assert_recovered_at_50(&dir);
    assert!(!temp.exists(), "the leftover temporary file is removed");
}

#[test]
fn r2_crash_before_the_rename() {
    let dir = TempDir::new("r2-rename");
    graph_with_checkpoints(&dir);
    // A complete, synced temporary file that was never renamed.
    let newest = newest_checkpoint(&dir.snapshots());
    let temp = dir
        .snapshots()
        .join("snapshot-00000000000000000099.knrs.tmp");
    std::fs::copy(&newest, &temp).unwrap();
    assert_recovered_at_50(&dir);
}

#[test]
fn r2_crash_after_the_rename_before_the_directory_sync() {
    let dir = TempDir::new("r2-dirsync");
    let mut graph = open(&dir);
    for node in 0..20 {
        commit(&mut graph, &[node], Some(&format!("k{node}")));
    }
    checkpoint(&graph);
    for node in 20..50 {
        commit(&mut graph, &[node], None);
    }
    // After a process kill the renamed file is there: the checkpoint at 50
    // counts, and no segment was removed yet (that happens after the sync).
    checkpoint(&graph);
    drop(graph);
    assert_recovered_at_50(&dir);
    // A torn version of it (a power loss that dropped part of the file) is
    // invalid and ignored: the older checkpoint and the log are used.
    let newest = newest_checkpoint(&dir.snapshots());
    let bytes = std::fs::read(&newest).unwrap();
    std::fs::write(&newest, &bytes[..bytes.len() - 7]).unwrap();
    assert_recovered_at_50(&dir);
}

#[test]
fn r2_crash_during_segment_deletion() {
    let dir = TempDir::new("r2-delete");
    graph_with_checkpoints(&dir);
    // A third checkpoint (at 50) is published, then the process stops after
    // removing only the first of the segments it made deletable.
    let graph = open(&dir);
    let window = graph.log.as_ref().unwrap().window().clone();
    let (nodes, position) = (graph.nodes.clone(), graph.version);
    drop(graph);
    checkpoint_store(&dir)
        .publish_checkpoint(
            &CheckpointState {
                position: CommitPosition::new(position),
                window,
            },
            &mut image(&nodes, position).source(),
        )
        .unwrap();
    let floor = checkpoint_store(&dir).retained_floor().unwrap().unwrap();
    assert_eq!(floor, CommitPosition::new(40));
    let (log, _) = LocalLogStore::open(dir.wal(), GRAPH, log_options()).unwrap();
    let deletable: Vec<SegmentInfo> = log
        .segments_from(CommitPosition::ZERO)
        .unwrap()
        .into_iter()
        .filter(|segment| !segment.active && segment.end <= floor)
        .collect();
    assert!(deletable.len() >= 2, "{deletable:?}");
    let path = log.segment_path(&deletable[0]);
    drop(log);
    std::fs::remove_file(path).unwrap();
    assert_recovered_at_50(&dir);
}

#[test]
fn recovery_refuses_a_gap_and_a_corrupt_record() {
    let dir = TempDir::new("gap");
    graph_with_checkpoints(&dir);
    // Remove every checkpoint: the log no longer starts at zero.
    for entry in std::fs::read_dir(dir.snapshots()).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|ext| ext == "knrs") {
            std::fs::remove_file(path).unwrap();
        }
    }
    let (log, _) = LocalLogStore::open(dir.wal(), GRAPH, log_options()).unwrap();
    let first = log.first_position();
    drop(log);
    if first > CommitPosition::ZERO {
        assert!(matches!(
            open_with(&dir, DurableOptions::default()),
            Err(RecoveryError::Gap { .. })
        ));
    }

    // A record whose replay differs fails recovery.
    let log = MemoryLogStore::new(GRAPH, CommitPosition::ZERO, 4);
    log.append(&LogRecord {
        before: CommitPosition::ZERO,
        after: CommitPosition::new(2),
        operations: encode(&[1]),
        idempotency: None,
        outcomes: vec![1],
    })
    .unwrap();
    log.sync().unwrap();
    let empty = TempDir::new("gap-empty");
    let result = recover_nodes(stores(
        Arc::new(log),
        checkpoint_store(&empty),
        DurableOptions::default(),
    ));
    assert!(
        matches!(result, Err(RecoveryError::Replay { position, .. }) if position == CommitPosition::new(2)),
        "{result:?}"
    );
}

/// A log store that counts syncs and can fail them.
#[derive(Debug)]
struct Counting {
    inner: MemoryLogStore,
    syncs: AtomicUsize,
}

impl LogStore for Counting {
    fn graph_id(&self) -> &str {
        self.inner.graph_id()
    }
    fn first_position(&self) -> CommitPosition {
        self.inner.first_position()
    }
    fn appended_position(&self) -> CommitPosition {
        self.inner.appended_position()
    }
    fn durable_position(&self) -> CommitPosition {
        self.inner.durable_position()
    }
    fn append(&self, record: &LogRecord) -> Result<CommitPosition, WalError> {
        self.inner.append(record)
    }
    fn sync(&self) -> Result<CommitPosition, WalError> {
        self.syncs.fetch_add(1, Ordering::SeqCst);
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

fn memory_graph(dir: &TempDir) -> (Nodes, Arc<Counting>) {
    let counting = Arc::new(Counting {
        inner: MemoryLogStore::new(GRAPH, CommitPosition::ZERO, 8),
        syncs: AtomicUsize::new(0),
    });
    let graph = recover_nodes(stores(
        Arc::clone(&counting) as Arc<dyn LogStore>,
        checkpoint_store(dir),
        DurableOptions::default(),
    ))
    .unwrap();
    (graph, counting)
}

fn block_on<F: std::future::Future>(future: F) -> F::Output {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(future)
}

#[test]
fn group_commit_syncs_once_for_the_queued_writes_in_admission_order() {
    let dir = TempDir::new("group");
    let (graph, counting) = memory_graph(&dir);
    // Enough executing slots for the holder and every writer.
    let quotas = TenantQuotas::new(4, 64, 16).unwrap();
    let runtime: Runtime<Nodes> = Runtime::new(RuntimeConfig::default().with_tenant_quotas(quotas));
    let limits = AdmissionLimits::new(64, 4, 2).unwrap();
    let handle = runtime
        .create(&TenantId::new("t").unwrap(), limits, graph)
        .unwrap();
    const WRITERS: u64 = 8;
    let queued = Arc::new(AtomicUsize::new(0));
    let results = {
        // Hold the lock so that every writer queues behind it.
        let holder = block_on(handle.admit(Lane::Shared).unwrap().start());
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let holder = std::thread::spawn(move || {
            holder
                .write(&(), |_| {
                    locked_tx.send(()).unwrap();
                    release_rx.recv().unwrap();
                })
                .unwrap();
        });
        locked_rx.recv().unwrap();
        let threads: Vec<_> = (0..WRITERS)
            .map(|node| {
                let job = block_on(handle.admit(Lane::Shared).unwrap().start());
                let queued = Arc::clone(&queued);
                std::thread::spawn(move || {
                    queued.fetch_add(1, Ordering::SeqCst);
                    job.write_group(
                        &(),
                        |_| Growth::NONE,
                        move |state| {
                            let key = format!("w{node}");
                            write(state, &[node], Some(&key))
                        },
                    )
                })
            })
            .collect();
        while queued.load(Ordering::SeqCst) < WRITERS as usize {
            std::thread::yield_now();
        }
        // Let the last writer reach the queue.
        std::thread::sleep(std::time::Duration::from_millis(200));
        release_tx.send(()).unwrap();
        holder.join().unwrap();
        threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .collect::<Vec<_>>()
    };
    for result in &results {
        assert_eq!(result, &Ok(Answer::Applied(vec![1])));
    }
    assert_eq!(counting.syncs.load(Ordering::SeqCst), 1);
    let (nodes, position) = handle
        .read_now(|state| (state.nodes.clone(), state.log.as_ref().unwrap().position()))
        .unwrap();
    assert_eq!(nodes, (0..WRITERS).collect());
    assert_eq!(position, CommitPosition::new(WRITERS));
    // Records are in the order the batches ran, with contiguous positions.
    let mut previous = CommitPosition::ZERO;
    counting
        .read_from(CommitPosition::ZERO, &mut |record| {
            assert_eq!(record.before, previous);
            previous = record.after;
            Ok(())
        })
        .unwrap();
    assert_eq!(previous, CommitPosition::new(WRITERS));
}

#[test]
fn a_sync_failure_fails_the_graph_before_anything_is_served() {
    let dir = TempDir::new("sync-failure");
    let (graph, counting) = memory_graph(&dir);
    let runtime: Runtime<Nodes> = Runtime::new(RuntimeConfig::default());
    let limits = AdmissionLimits::new(8, 4, 2).unwrap();
    let handle = runtime
        .create(&TenantId::new("t").unwrap(), limits, graph)
        .unwrap();
    let job = block_on(handle.admit(Lane::Shared).unwrap().start());
    let first = job.write_group(&(), |_| Growth::NONE, |state| write(state, &[1], None));
    assert_eq!(first, Ok(Answer::Applied(vec![1])));
    drop(job);

    counting.inner.fail_next_sync(std::io::ErrorKind::Other);
    let job = block_on(handle.admit(Lane::Shared).unwrap().start());
    let failed = job.write_group(&(), |_| Growth::NONE, |state| write(state, &[2], None));
    match failed {
        Err(GroupWriteError::Commit(error)) => {
            assert!(matches!(error.cause(), WalError::Io { .. }), "{error}");
        }
        other => panic!("expected a commit failure, got {other:?}"),
    }
    // The graph is failed: no read and no write is served from memory.
    assert!(handle.is_failed());
    assert!(handle.read_now(|state| state.nodes.len()).is_err());
    assert!(handle.admit(Lane::Shared).is_err());
    // The sync was not retried.
    assert_eq!(counting.syncs.load(Ordering::SeqCst), 2);
}

#[test]
fn a_failed_log_refuses_every_later_call() {
    let dir = TempDir::new("failed-log");
    let (mut graph, counting) = memory_graph(&dir);
    counting.inner.fail_next_append(std::io::ErrorKind::Other);
    let log = graph.log.as_mut().unwrap();
    let record = LogRecord {
        before: CommitPosition::ZERO,
        after: CommitPosition::new(1),
        operations: encode(&[1]),
        idempotency: None,
        outcomes: vec![1],
    };
    let error = log.stage(record.clone()).unwrap_err();
    assert!(log.is_failed());
    assert_eq!(log.failure(), Some(&error));
    assert_eq!(log.stage(record).unwrap_err(), error);
    assert_eq!(log.sync().unwrap_err(), error);
    assert!(log.begin_checkpoint().is_none());
    assert!(!log.checkpoint_due());

    // A record out of position fails the log too: the batch is applied.
    let (mut graph, _) = memory_graph(&TempDir::new("failed-position"));
    let log = graph.log.as_mut().unwrap();
    let error = log
        .stage(LogRecord {
            before: CommitPosition::new(5),
            after: CommitPosition::new(6),
            operations: Vec::new(),
            idempotency: None,
            outcomes: Vec::new(),
        })
        .unwrap_err();
    assert!(matches!(error.cause(), WalError::PositionMismatch { .. }));
    assert!(log.is_failed());
    let _ = graph;
}
