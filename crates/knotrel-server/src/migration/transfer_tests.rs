//! The transfer between a source export and a destination copy, over a
//! loopback transport, on real local stores and the in-memory control plane.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use knotrel_cluster::{
    ClaimRequest, ClusterNodeId, ControlPlane, Epoch, GraphId, LeaseTtl, MemoryClient,
    MemoryControlPlane, NewGraph, NewMigration, NodeRegistration, TenantId, TransferRequest,
    TransferToken,
};
use knotrel_storage::checkpoint::{CheckpointState, CheckpointStore};
use knotrel_storage::transfer::{
    CopyOptions, CopyState, TransferError, read_copy_mark, verify_migration_copy,
};
use knotrel_storage::wal::{
    CommitPosition, IdempotencyStamp, IdempotencyWindow, LocalLogOptions, LocalLogStore, LogRecord,
    LogStore, WindowEntry,
};
use knotrel_storage::{GraphConfig, GraphIdentity, LogicalImage, SourceProgress};

use super::*;

const GRAPH: &str = "g_moving";

fn p(position: u64) -> CommitPosition {
    CommitPosition::new(position)
}

/// A unique directory, removed on drop.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "knotrel-server-transfer-{name}-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A durable graph's stores on the source.
struct Source {
    _dir: TempDir,
    log: Arc<dyn LogStore>,
    checkpoints: Arc<dyn CheckpointStore + Send + Sync>,
}

impl Source {
    /// An empty durable graph, with a checkpoint at 0 if asked.
    fn new(with_checkpoint: bool) -> Self {
        let dir = TempDir::new("source");
        let (wal, snapshots) = (dir.0.join("wal"), dir.0.join("snapshots"));
        crate::durable::prepare_dirs(GRAPH, &wal, &snapshots).unwrap();
        let (log, _) = LocalLogStore::open(&wal, GRAPH, LocalLogOptions::default()).unwrap();
        let source = Self {
            log: Arc::new(log),
            checkpoints: Arc::new(crate::durable::checkpoint_store(&snapshots).unwrap()),
            _dir: dir,
        };
        if with_checkpoint {
            source.checkpoint(p(0), IdempotencyWindow::new());
        }
        source
    }

    /// Publishes a checkpoint at `position` with `window`.
    fn checkpoint(&self, position: CommitPosition, window: IdempotencyWindow) {
        let image = LogicalImage::new(
            GraphIdentity {
                graph_id: GRAPH.into(),
                ..GraphIdentity::default()
            },
            GraphConfig {
                engine: "compact-bfs".into(),
                authority: "knotrel".into(),
                persistence: "wal".into(),
                ..GraphConfig::default()
            },
            SourceProgress::default(),
            None,
            None,
        )
        .unwrap();
        let state = CheckpointState { position, window };
        self.checkpoints
            .publish_checkpoint(&state, &mut image.source())
            .unwrap();
    }

    /// Appends and syncs `count` records after the durable position, the
    /// odd ones with an idempotency key.
    fn append(&self, count: u64, payload: usize) {
        let start = self.log.durable_position().get();
        for n in start..start + count {
            self.log
                .append(&LogRecord {
                    before: p(n),
                    after: p(n + 1),
                    operations: vec![n as u8; payload],
                    idempotency: (n % 2 == 1).then(|| IdempotencyStamp {
                        key: format!("key-{n}"),
                        request_digest: vec![n as u8],
                    }),
                    outcomes: vec![],
                    epoch: 0,
                })
                .unwrap();
        }
        self.log.sync().unwrap();
    }
}

/// The control plane with a migration of [`GRAPH`] from `n0` to `n1` at
/// epoch 1.
struct Plane {
    _plane: MemoryControlPlane,
    cp: MemoryClient,
    request: TransferRequest,
}

impl Plane {
    async fn new() -> Self {
        let plane = MemoryControlPlane::new();
        let cp = plane.connect();
        let node = |name: &str| ClusterNodeId::new(name).unwrap();
        let mut leases = Vec::new();
        for name in ["n0", "n1"] {
            let lease = cp
                .grant_lease(LeaseTtl::from_secs(10).unwrap())
                .await
                .unwrap()
                .lease;
            cp.register_node(NodeRegistration {
                node: node(name),
                lease,
                client_url: format!("https://{name}.example"),
                internal_url: format!("http://{name}.internal"),
                advertised: String::new(),
            })
            .await
            .unwrap();
            leases.push(lease);
        }
        let graph = GraphId::new(GRAPH).unwrap();
        let registration = cp.node(node("n0")).await.unwrap().unwrap();
        cp.create_graph(NewGraph {
            graph: graph.clone(),
            tenant: TenantId::named("acme").unwrap(),
            record: "{}".into(),
            owner: node("n0"),
            creation: None,
            tenant_max_graphs: None,
            reservation: knotrel_cluster::ReservationRequest {
                bytes: 0,
                registration: registration.revision,
                room: knotrel_cluster::Room::UNBOUNDED,
            },
            replica_set: None,
            now_ms: 0,
        })
        .await
        .unwrap();
        cp.claim(ClaimRequest {
            graph: graph.clone(),
            node: node("n0"),
            lease: leases[0],
            expected_epoch: Epoch::ZERO,
        })
        .await
        .unwrap();
        cp.activate_graph(graph.clone(), node("n0"), Epoch::new(1))
            .await
            .unwrap();
        let token = TransferToken::generate().unwrap();
        cp.begin_migration(NewMigration {
            graph: graph.clone(),
            source: node("n0"),
            destination: node("n1"),
            token: token.clone(),
        })
        .await
        .unwrap();
        Self {
            request: TransferRequest {
                graph,
                epoch: Epoch::new(1),
                destination: node("n1"),
                token: token.expose_hex(),
            },
            _plane: plane,
            cp,
        }
    }
}

/// The transport, as an in-process call to the source's exports.
struct Loopback {
    exports: Arc<Exports>,
    cp: MemoryClient,
    request: TransferRequest,
    log: Arc<dyn LogStore>,
    checkpoints: Arc<dyn CheckpointStore + Send + Sync>,
}

impl Loopback {
    fn new(plane: &Plane, source: &Source, exports: &Arc<Exports>) -> Arc<Self> {
        Arc::new(Self {
            exports: Arc::clone(exports),
            cp: plane.cp.clone(),
            request: plane.request.clone(),
            log: Arc::clone(&source.log),
            checkpoints: Arc::clone(&source.checkpoints),
        })
    }
}

impl TransferPeer for Loopback {
    fn open(&self) -> BoxFuture<'_, Result<CommitPosition, PeerError>> {
        Box::pin(async move {
            Ok(self
                .exports
                .open(
                    &self.cp,
                    self.request.clone(),
                    GRAPH,
                    Arc::clone(&self.log),
                    Arc::clone(&self.checkpoints),
                )
                .await?
                .0)
        })
    }

    fn checkpoint(&self) -> BoxFuture<'_, Result<Vec<u8>, PeerError>> {
        Box::pin(async move { Ok(self.exports.checkpoint(&self.request).await?) })
    }

    fn records(
        &self,
        after: CommitPosition,
        up_to: Option<CommitPosition>,
        max_bytes: u64,
    ) -> BoxFuture<'_, Result<Vec<u8>, PeerError>> {
        Box::pin(async move {
            Ok(self
                .exports
                .records(&self.request, after, up_to, max_bytes)
                .await?)
        })
    }
}

async fn driver(dir: &TempDir, peer: Arc<Loopback>) -> CopyDriver {
    CopyDriver::create(copy_dir(&dir.0, GRAPH), GRAPH, "move-1", peer)
        .await
        .unwrap()
}

/// Every record of the log in `dir`, from 0.
fn records_in(wal: PathBuf) -> Vec<LogRecord> {
    let (log, _) = LocalLogStore::open(wal, GRAPH, LocalLogOptions::default()).unwrap();
    let mut records = Vec::new();
    log.read_from(log.first_position(), &mut |record| {
        records.push(record);
        Ok(())
    })
    .unwrap();
    records
}

#[tokio::test]
async fn a_live_graph_is_copied_then_published_at_p() {
    let source = Source::new(false);
    source.append(3, 16);
    // A checkpoint at 3 with one key, then more writes while the copy runs.
    let mut window = IdempotencyWindow::new();
    window
        .insert(WindowEntry {
            key: "key-1".into(),
            request_digest: vec![1],
            position: p(2),
            outcomes: vec![],
        })
        .unwrap();
    source.checkpoint(p(3), window);
    source.append(4, 16);
    let plane = Plane::new().await;
    let exports = Arc::new(Exports::default());
    let data = TempDir::new("dest");
    let mut copy = driver(&data, Loopback::new(&plane, &source, &exports)).await;
    copy.chunk_bytes = 1;

    // One record per chunk: the copy follows the log to its durable end.
    assert_eq!(copy.catch_up().await.unwrap(), p(7));
    source.append(3, 16);
    assert_eq!(copy.catch_up().await.unwrap(), p(10));
    // The source records P after two more writes.
    source.append(2, 16);
    let report = copy.finish(p(12)).await.unwrap();
    assert_eq!(report.checkpoint_position, p(3));
    assert_eq!(report.final_position, p(12));
    assert_eq!(report.records, 9);
    assert_eq!(report.window_keys, 1);

    // The copy keeps its stores locked until it is dropped.
    drop(copy);
    let dir = copy_dir(&data.0, GRAPH);
    let mark = read_copy_mark(&dir).unwrap().unwrap();
    assert!(matches!(mark.state, CopyState::Published { .. }));
    verify_migration_copy(&dir, GRAPH, CopyOptions::default()).unwrap();
    // The records after the checkpoint, with their keys, as on the source.
    let copied = records_in(dir.join(knotrel_storage::transfer::WAL_DIR));
    assert_eq!(copied.len(), 9);
    assert_eq!(copied[0].before, p(3));
    assert_eq!(copied[8].after, p(12));
    let keyed: Vec<_> = copied
        .iter()
        .filter_map(|record| record.idempotency.as_ref().map(|stamp| stamp.key.clone()))
        .collect();
    assert_eq!(keyed, ["key-3", "key-5", "key-7", "key-9", "key-11"]);

    assert!(exports.close(&plane.request.graph));
    assert!(!exports.close(&plane.request.graph));
}

#[tokio::test]
async fn a_full_chunk_asks_for_the_next_one() {
    let source = Source::new(true);
    source.append(3, 8);
    let plane = Plane::new().await;
    let exports = Arc::new(Exports::default());
    let data = TempDir::new("dest");
    let mut copy = driver(&data, Loopback::new(&plane, &source, &exports)).await;
    assert!(format!("{copy:?}").starts_with("CopyDriver"));
    // The default chunk size: one chunk holds every record.
    assert_eq!(copy.catch_up().await.unwrap(), p(3));
    // `finish` first catches up a copy without a checkpoint.
    let data2 = TempDir::new("dest2");
    let mut fresh = driver(&data2, Loopback::new(&plane, &source, &exports)).await;
    assert!(fresh.copy().unwrap().received_position().is_none());
    assert_eq!(fresh.finish(p(3)).await.unwrap().final_position, p(3));
}

#[tokio::test]
async fn the_source_refuses_requests_that_do_not_match_the_migration() {
    let source = Source::new(true);
    source.append(2, 8);
    let plane = Plane::new().await;
    let exports = Exports::default();
    let open = |request: TransferRequest| {
        exports.open(
            &plane.cp,
            request,
            GRAPH,
            Arc::clone(&source.log),
            Arc::clone(&source.checkpoints),
        )
    };

    // The control plane refuses another token.
    let mut forged = plane.request.clone();
    forged.token = "00".repeat(32);
    assert!(matches!(
        open(forged.clone()).await,
        Err(ExportError::Refused)
    ));
    assert!(matches!(
        exports.checkpoint(&plane.request).await,
        Err(ExportError::Refused)
    ));

    assert_eq!(open(plane.request.clone()).await.unwrap().0, p(0));
    // Every later request must match the opened one exactly.
    let mut other_epoch = plane.request.clone();
    other_epoch.epoch = Epoch::new(2);
    let mut other_destination = plane.request.clone();
    other_destination.destination = ClusterNodeId::new("n2").unwrap();
    let mut short_token = plane.request.clone();
    short_token.token.pop();
    for request in [forged, other_epoch, other_destination, short_token] {
        assert!(matches!(
            exports.records(&request, p(0), None, 1).await,
            Err(ExportError::Refused)
        ));
    }
    assert!(!exports.checkpoint(&plane.request).await.unwrap().is_empty());
    // A second checkpoint request restores it from the store again.
    assert!(!exports.checkpoint(&plane.request).await.unwrap().is_empty());
    assert!(format!("{exports:?}").contains(GRAPH));
    assert!(!format!("{exports:?}").contains(&plane.request.token));

    // After the move ends, nothing is served.
    exports.close(&plane.request.graph);
    assert!(matches!(
        exports.records(&plane.request, p(0), None, 1).await,
        Err(ExportError::Refused)
    ));
}

#[tokio::test]
async fn an_unreachable_control_plane_opens_nothing() {
    let source = Source::new(true);
    let plane = Plane::new().await;
    let exports = Exports::default();
    plane.cp.set_reachable(false);
    let opened = exports
        .open(
            &plane.cp,
            plane.request.clone(),
            GRAPH,
            Arc::clone(&source.log),
            Arc::clone(&source.checkpoints),
        )
        .await;
    assert!(matches!(opened, Err(ExportError::ControlPlane(_))));
    assert!(format!("{exports:?}") == "{}");
}

#[tokio::test]
async fn a_graph_without_a_checkpoint_is_not_exported() {
    let source = Source::new(false);
    source.append(1, 8);
    let plane = Plane::new().await;
    let exports = Arc::new(Exports::default());
    let data = TempDir::new("dest");
    let mut copy = driver(&data, Loopback::new(&plane, &source, &exports)).await;
    let error = copy.catch_up().await.unwrap_err();
    assert!(matches!(error, CopyError::Peer(PeerError::NoCheckpoint)));
    assert!(!error.is_gap());
    // The incomplete copy is deleted.
    copy.delete().await.unwrap();
    assert!(!copy_dir(&data.0, GRAPH).exists());
}

#[tokio::test]
async fn a_copy_behind_a_newer_export_finds_a_gap() {
    let source = Source::new(true);
    source.append(2, 8);
    let plane = Plane::new().await;
    let exports = Arc::new(Exports::default());
    let data = TempDir::new("dest");
    let peer = Loopback::new(&plane, &source, &exports);
    let mut copy = driver(&data, Arc::clone(&peer)).await;
    assert_eq!(copy.catch_up().await.unwrap(), p(2));

    // The export is opened again from a newer checkpoint (another copy):
    // the records after 2 are no longer held for this one.
    source.append(2, 8);
    source.checkpoint(p(4), IdempotencyWindow::new());
    source.append(1, 8);
    assert_eq!(peer.open().await.unwrap(), p(4));
    let error = copy.catch_up().await.unwrap_err();
    assert!(error.is_gap(), "{error}");
    assert!(matches!(
        exports.records(&plane.request, p(2), None, 1).await,
        Err(ExportError::Gap {
            requested,
            available
        }) if requested == p(2) && available == p(4)
    ));
}

#[tokio::test]
async fn a_final_position_the_source_never_reached_is_refused() {
    let source = Source::new(true);
    source.append(2, 8);
    let plane = Plane::new().await;
    let exports = Arc::new(Exports::default());
    let data = TempDir::new("dest");
    let mut copy = driver(&data, Loopback::new(&plane, &source, &exports)).await;
    let error = copy.finish(p(5)).await.unwrap_err();
    assert!(
        matches!(
            error,
            CopyError::Storage(TransferError::FinalPosition { expected, reached })
                if expected == p(5) && reached == p(2)
        ),
        "{error}"
    );
    // Past the durable position, the source reports a storage error.
    assert!(matches!(
        exports.records(&plane.request, p(9), None, 1).await,
        Err(ExportError::Storage(_))
    ));
}

#[tokio::test]
async fn a_second_copy_in_the_same_directory_is_refused() {
    let source = Source::new(true);
    let plane = Plane::new().await;
    let exports = Arc::new(Exports::default());
    let data = TempDir::new("dest");
    let _first = driver(&data, Loopback::new(&plane, &source, &exports)).await;
    let second = CopyDriver::create(
        copy_dir(&data.0, GRAPH),
        GRAPH,
        "move-2",
        Loopback::new(&plane, &source, &exports),
    )
    .await
    .unwrap_err();
    assert!(matches!(
        second,
        CopyError::Storage(TransferError::AlreadyExists)
    ));
}

#[test]
fn errors_explain_themselves() {
    let gap = ExportError::Gap {
        requested: p(2),
        available: p(4),
    };
    let control_plane = ExportError::ControlPlane(knotrel_cluster::ControlPlaneError::Unavailable(
        "down".into(),
    ));
    let storage = ExportError::Storage(TransferError::InvalidState("x"));
    for (error, text) in [
        (ExportError::Refused, "no open migration"),
        (ExportError::NoCheckpoint, "no published checkpoint"),
        (gap, "no longer held"),
        (control_plane, "cannot check"),
        (storage, "storage error"),
        (ExportError::Stopped, "stopped unexpectedly"),
    ] {
        assert!(error.to_string().contains(text), "{error}");
    }
    for (error, text) in [
        (PeerError::Refused, "refused"),
        (PeerError::NoCheckpoint, "no checkpoint"),
        (PeerError::Gap, "no longer holds"),
        (PeerError::Unavailable("timeout".into()), "timeout"),
        (PeerError::NotMovable("uninitialized".into()), "cannot move"),
    ] {
        assert!(error.to_string().contains(text), "{error}");
    }
    assert!(matches!(
        PeerError::from(ExportError::Stopped),
        PeerError::Unavailable(_)
    ));
    assert!(matches!(
        PeerError::from(ExportError::Refused),
        PeerError::Refused
    ));
    for (error, text) in [
        (CopyError::Peer(PeerError::Gap), "no longer holds"),
        (
            CopyError::Storage(TransferError::InvalidState("x")),
            "copy error",
        ),
        (CopyError::Stopped, "stopped unexpectedly"),
    ] {
        assert!(error.to_string().contains(text), "{error}");
    }
    assert!(
        CopyError::Storage(TransferError::Gap {
            requested: p(1),
            available: p(2)
        })
        .is_gap()
    );
    assert!(same_secret("abc", "abc"));
    assert!(!same_secret("abc", "abd"));
    assert!(!same_secret("abc", "ab"));
}

#[tokio::test]
async fn closing_an_export_by_its_handle_spares_a_newer_one() {
    let source = Source::new(true);
    source.append(2, 8);
    let plane = Plane::new().await;
    let exports = Exports::default();
    let open = || {
        exports.open(
            &plane.cp,
            plane.request.clone(),
            GRAPH,
            Arc::clone(&source.log),
            Arc::clone(&source.checkpoints),
        )
    };
    let (_, first) = open().await.unwrap();
    // A newer export of the graph replaces the first and tells its task.
    let (_, second) = open().await.unwrap();
    first.dropped().await;
    exports.close_export(&first);
    assert!(exports.is_open(&plane.request));
    // Its own handle closes it; a second close changes nothing.
    exports.close_export(&second);
    assert!(!exports.is_open(&plane.request));
    exports.close_export(&second);
    assert!(!exports.close(&plane.request.graph));
}
