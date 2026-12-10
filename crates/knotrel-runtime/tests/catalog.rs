//! Functional tests of the persistent catalog in the runtime (ADR 0022,
//! issues #155 and #157): durability points of creation, record updates and
//! deletion, the startup rules (finished deletions, orphan directories,
//! failure on a bad data directory), creation idempotency with its window,
//! and registration of catalogued graphs. Functional checks only; no
//! performance claim.

use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use knotrel_runtime::{
    AdmissionLimits, Authority, CatalogOpenError, CatalogOptions, CatalogWriteError,
    CataloguedGraph, CreateError, CreationKey, DataLayout, GraphCatalog, GraphId, GraphKind,
    GraphRecord, GraphStatus, KindError, Persistence, RecordPatch, Residency, Runtime,
    RuntimeConfig, TenantId,
};
use knotrel_storage::catalog::{
    Catalog, CatalogError, CatalogGraph, CatalogStore, CreationDecision, GraphLifecycle,
    MAX_CREATION_ENTRIES_PER_TENANT, MemoryCatalogStore, OwnershipStamp,
};

/// A fresh, empty directory removed when dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "knotrel-runtime-catalog-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&path);
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// A memory catalog store shared with the test, for fault injection.
#[derive(Debug, Clone)]
struct Shared(Arc<MemoryCatalogStore>);

impl CatalogStore for Shared {
    fn load(&self) -> Result<Catalog, CatalogError> {
        self.0.load()
    }
    fn publish(&self, catalog: &Catalog) -> Result<(), CatalogError> {
        self.0.publish(catalog)
    }
}

fn limits() -> AdmissionLimits {
    AdmissionLimits::new(4, 0, 0).unwrap()
}

fn acme() -> TenantId {
    TenantId::new("acme").unwrap()
}

fn snapshot_kind() -> GraphKind {
    GraphKind::new(Authority::External, Persistence::Snapshot).unwrap()
}

fn record(name: &str) -> GraphRecord {
    GraphRecord::new(1_764_000_000)
        .with_engine("compact-bfs")
        .unwrap()
        .with_patch(&RecordPatch {
            name: Some(Some(name.into())),
            ..RecordPatch::default()
        })
        .unwrap()
}

fn open(dir: &Path) -> (GraphCatalog, knotrel_runtime::StartupReport) {
    GraphCatalog::open(dir, CatalogOptions::default()).unwrap()
}

/// Creates a persisted graph the way the server does: registered loading,
/// published, then installed.
fn create(
    runtime: &Runtime<u32>,
    catalog: &GraphCatalog,
    tenant: &TenantId,
    name: &str,
    key: Option<CreationKey<'_>>,
) -> Result<CataloguedGraph, CatalogWriteError> {
    let mut txn = catalog.transaction();
    let loading = runtime
        .create_loading_with_record(tenant, limits(), record(name), Residency::Resident)
        .unwrap();
    let graph = CataloguedGraph::new(
        catalog.layout(),
        loading.id().clone(),
        tenant.clone(),
        snapshot_kind(),
        Residency::Resident,
        record(name),
    )
    .unwrap();
    txn.publish_creation(&graph, key, |_| Ok(()))?;
    loading.finish(0).unwrap();
    Ok(graph)
}

#[test]
fn a_created_graph_survives_a_restart_with_its_record() {
    let dir = TempDir::new("restart");
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let (catalog, report) = open(dir.path());
    assert!(report.graphs.is_empty());
    let graph = create(&runtime, &catalog, &acme(), "billing", None).unwrap();
    assert!(graph.dirs.snapshots.is_dir() && graph.dirs.wal.is_dir());
    assert_eq!(
        graph.dirs.dir,
        dir.path().join("graphs").join(graph.id.as_str())
    );

    // A record update is durable before it is applied.
    let mut updated = graph.record.clone();
    assert!(
        updated
            .apply(&RecordPatch {
                description: Some(Some("ledger".into())),
                ..RecordPatch::default()
            })
            .unwrap()
    );
    catalog
        .transaction()
        .publish_record(&graph.id, &updated)
        .unwrap();
    drop(catalog);

    let (catalog, report) = open(dir.path());
    assert_eq!(report.graphs.len(), 1);
    let reopened = &report.graphs[0];
    assert_eq!(reopened.id, graph.id);
    assert_eq!(reopened.tenant, acme());
    assert_eq!(reopened.kind, snapshot_kind());
    assert_eq!(reopened.record.revision(), 2);
    assert_eq!(reopened.record.name(), Some("billing"));
    assert_eq!(reopened.record.description(), Some("ledger"));
    assert_eq!(reopened.record.mode(), Some("source_managed"));
    assert_eq!(reopened.record.persistence(), Some("snapshot"));
    assert_eq!(reopened.record.created_at(), 1_764_000_000);
    assert!(catalog.contains(&graph.id));

    // Registered under its recorded identifier, loading until installed.
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let loading = runtime.register_catalogued(reopened, limits()).unwrap();
    assert_eq!(loading.handle().status(), GraphStatus::Loading);
    assert_eq!(
        runtime.register_catalogued(reopened, limits()).unwrap_err(),
        CreateError::IdTaken
    );
    let handle = loading.finish(7).unwrap();
    assert_eq!(handle.record(), reopened.record);
    assert_eq!(
        runtime.get(&acme(), &graph.id).unwrap().read_now(|s| *s),
        Ok(7)
    );
}

#[test]
fn a_second_owner_of_the_data_directory_is_refused() {
    let dir = TempDir::new("locked");
    let (_catalog, _) = open(dir.path());
    let error = GraphCatalog::open(dir.path(), CatalogOptions::default()).unwrap_err();
    assert_eq!(error, CatalogOpenError::Catalog(CatalogError::Locked));
}

#[test]
fn a_corrupt_catalog_fails_startup() {
    let dir = TempDir::new("corrupt");
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let (catalog, _) = open(dir.path());
    create(&runtime, &catalog, &acme(), "a", None).unwrap();
    drop(catalog);
    let file = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| path.extension().is_some_and(|ext| ext == "knrc"))
        .unwrap();
    let mut bytes = std::fs::read(&file).unwrap();
    let middle = bytes.len() / 2;
    bytes[middle] ^= 0xff;
    std::fs::write(&file, bytes).unwrap();
    assert!(matches!(
        GraphCatalog::open(dir.path(), CatalogOptions::default()),
        Err(CatalogOpenError::Catalog(CatalogError::Corrupt(_)))
    ));
}

#[test]
fn a_catalog_over_the_graph_limit_fails_startup() {
    let dir = TempDir::new("over-limit");
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let (catalog, _) = open(dir.path());
    create(&runtime, &catalog, &acme(), "a", None).unwrap();
    create(&runtime, &catalog, &acme(), "b", None).unwrap();
    drop(catalog);
    assert!(matches!(
        GraphCatalog::open(dir.path(), CatalogOptions::default().with_max_graphs(1)),
        Err(CatalogOpenError::Catalog(CatalogError::LimitExceeded {
            limit: 1,
            found: 2
        }))
    ));
}

#[test]
fn the_graph_limit_refuses_a_creation_before_anything_is_written() {
    let dir = TempDir::new("limit");
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let (catalog, _) =
        GraphCatalog::open(dir.path(), CatalogOptions::default().with_max_graphs(1)).unwrap();
    create(&runtime, &catalog, &acme(), "a", None).unwrap();
    let error = create(&runtime, &catalog, &acme(), "b", None).unwrap_err();
    assert_eq!(error, CatalogWriteError::Full { limit: 1 });
    assert_eq!(catalog.len(), 1);
    assert_eq!(
        std::fs::read_dir(dir.path().join("graphs"))
            .unwrap()
            .count(),
        1
    );
}

#[test]
fn a_deletion_is_durable_once_marked_and_finished_at_startup() {
    let dir = TempDir::new("delete");
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let (catalog, _) = open(dir.path());
    let kept = create(&runtime, &catalog, &acme(), "kept", None).unwrap();
    let gone = create(&runtime, &catalog, &acme(), "gone", None).unwrap();
    let removed = create(&runtime, &catalog, &acme(), "removed", None).unwrap();

    // Marked, then a crash before the files are removed.
    catalog.transaction().publish_deleting(&gone.id).unwrap();
    assert!(!catalog.contains(&gone.id));
    // Marking twice publishes nothing and succeeds.
    catalog.transaction().publish_deleting(&gone.id).unwrap();
    // Fully finished.
    let mut txn = catalog.transaction();
    txn.publish_deleting(&removed.id).unwrap();
    txn.finish_deletion(&removed.id).unwrap();
    assert!(!removed.dirs.dir.exists());
    assert_eq!(
        txn.finish_deletion(&removed.id).unwrap_err(),
        CatalogWriteError::NotCatalogued
    );
    assert!(matches!(
        txn.finish_deletion(&kept.id),
        Err(CatalogWriteError::Invalid(_))
    ));
    drop(txn);
    drop(catalog);

    let (catalog, report) = open(dir.path());
    assert_eq!(report.finished_deletions, vec![gone.id.as_str().to_owned()]);
    assert_eq!(
        report.graphs.iter().map(|g| &g.id).collect::<Vec<_>>(),
        vec![&kept.id]
    );
    assert!(!gone.dirs.dir.exists());
    assert!(kept.dirs.dir.exists());
    assert_eq!(catalog.len(), 1);
    drop(catalog);
    // The finished deletion was published: nothing to do the next time.
    let (_, report) = open(dir.path());
    assert!(report.finished_deletions.is_empty());
}

#[test]
fn orphan_graph_directories_are_removed_at_startup() {
    let dir = TempDir::new("orphans");
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let (catalog, _) = open(dir.path());
    let kept = create(&runtime, &catalog, &acme(), "kept", None).unwrap();
    drop(catalog);
    let layout = DataLayout::new(dir.path());
    let orphan = layout.graph(&knotrel_runtime::GraphId::generate().unwrap());
    orphan.create().unwrap();
    std::fs::write(orphan.wal.join("segment"), b"x").unwrap();
    let default = layout.graph(&knotrel_runtime::GraphId::default_graph());
    default.create().unwrap();
    let foreign = layout.graphs_dir().join("not-a-graph");
    std::fs::create_dir_all(&foreign).unwrap();

    let (_, report) = open(dir.path());
    assert_eq!(report.removed_orphans, vec![orphan.dir.clone()]);
    assert!(!orphan.dir.exists());
    assert!(kept.dirs.dir.exists() && default.dir.exists() && foreign.exists());
}

#[test]
fn a_failed_publication_leaves_nothing_behind() {
    let dir = TempDir::new("publish-fails");
    let store = Shared(Arc::new(MemoryCatalogStore::new()));
    let (catalog, _) = GraphCatalog::open_with_store(
        DataLayout::new(dir.path()),
        Box::new(store.clone()),
        CatalogOptions::default(),
    )
    .unwrap();
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());

    store.0.fail_next_publish(io::ErrorKind::StorageFull);
    let error = create(&runtime, &catalog, &acme(), "a", None).unwrap_err();
    assert!(matches!(
        error,
        CatalogWriteError::Catalog(CatalogError::Io { .. })
    ));
    assert!(catalog.is_empty());
    assert_eq!(
        std::fs::read_dir(dir.path().join("graphs"))
            .unwrap()
            .count(),
        0
    );

    // The preparation of a durable graph's files fails: same outcome.
    let mut txn = catalog.transaction();
    let graph = CataloguedGraph::new(
        catalog.layout(),
        knotrel_runtime::GraphId::generate().unwrap(),
        acme(),
        GraphKind::new(Authority::Knotrel, Persistence::Wal).unwrap(),
        Residency::Bounded,
        record("durable"),
    )
    .unwrap();
    let error = txn
        .publish_creation(&graph, None, |dirs| {
            assert!(dirs.wal.is_dir());
            Err("disk full".into())
        })
        .unwrap_err();
    assert_eq!(error, CatalogWriteError::Prepare("disk full".into()));
    assert!(!graph.dirs.dir.exists());
    txn.publish_creation(&graph, None, |_| Ok(())).unwrap();
    drop(txn);

    // A failed deletion mark keeps the graph active.
    store.0.fail_next_publish(io::ErrorKind::Other);
    assert!(catalog.transaction().publish_deleting(&graph.id).is_err());
    assert!(catalog.contains(&graph.id));
}

#[test]
fn direct_graphs_are_never_catalogued() {
    let layout = DataLayout::new("/unused");
    assert!(
        CataloguedGraph::new(
            &layout,
            knotrel_runtime::GraphId::generate().unwrap(),
            acme(),
            GraphKind::STANDALONE,
            Residency::Resident,
            record("x"),
        )
        .is_err()
    );
    assert!(GraphKind::new(Authority::External, Persistence::Wal).is_err());
    assert_eq!(
        GraphKind::new(Authority::Knotrel, Persistence::Wal)
            .unwrap()
            .mode(),
        "durable"
    );
}

#[test]
fn creation_keys_replay_refuse_reuse_and_answer_deleted() {
    let dir = TempDir::new("keys");
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let (catalog, _) = open(dir.path());
    let key = CreationKey {
        key: "create-1",
        request_digest: &[1; 32],
    };
    assert_eq!(
        catalog.transaction().decide_creation(&acme(), key),
        CreationDecision::New
    );
    let graph = create(&runtime, &catalog, &acme(), "a", Some(key)).unwrap();
    drop(catalog);

    // After a restart, the same request replays the same graph.
    let (catalog, _) = open(dir.path());
    let txn = catalog.transaction();
    assert_eq!(
        txn.decide_creation(&acme(), key),
        CreationDecision::Replay {
            graph_id: graph.id.as_str().into()
        }
    );
    assert_eq!(
        txn.decide_creation(
            &acme(),
            CreationKey {
                request_digest: &[2; 32],
                ..key
            }
        ),
        CreationDecision::Reused {
            graph_id: graph.id.as_str().into()
        }
    );
    // Another tenant's key space is separate.
    assert_eq!(
        txn.decide_creation(&TenantId::new("other").unwrap(), key),
        CreationDecision::New
    );
    drop(txn);

    // A deleted graph keeps its entry: the retry answers deleted, also after
    // a restart.
    let mut txn = catalog.transaction();
    txn.publish_deleting(&graph.id).unwrap();
    txn.finish_deletion(&graph.id).unwrap();
    drop(txn);
    drop(catalog);
    let (catalog, _) = open(dir.path());
    assert_eq!(
        catalog.transaction().decide_creation(&acme(), key),
        CreationDecision::Deleted {
            graph_id: graph.id.as_str().into()
        }
    );
    // Publishing a refused key fails before anything is written.
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    assert!(matches!(
        create(&runtime, &catalog, &acme(), "b", Some(key)),
        Err(CatalogWriteError::Catalog(CatalogError::CreationRefused(
            CreationDecision::Deleted { .. }
        )))
    ));
    assert!(catalog.is_empty());
}

#[test]
fn a_full_creation_window_refuses_new_keys_until_expiry() {
    let dir = TempDir::new("window");
    let now = Arc::new(AtomicU64::new(1_000_000));
    let clock = {
        let now = Arc::clone(&now);
        Arc::new(move || now.load(Ordering::SeqCst))
    };
    let runtime: Runtime<u32> = Runtime::new(
        RuntimeConfig::default()
            .with_tenant_quotas(knotrel_runtime::TenantQuotas::new(1_000, 16, 4).unwrap()),
    );
    let (catalog, _) = open(dir.path());
    let catalog = catalog.with_clock(clock);
    let keys: Vec<String> = (0..=MAX_CREATION_ENTRIES_PER_TENANT)
        .map(|i| format!("k{i}"))
        .collect();
    let key = |i: usize| CreationKey {
        key: &keys[i],
        request_digest: &[9; 32],
    };
    for i in 0..MAX_CREATION_ENTRIES_PER_TENANT {
        create(&runtime, &catalog, &acme(), "g", Some(key(i))).unwrap();
        now.fetch_add(1, Ordering::SeqCst);
    }
    let before = catalog.snapshot();
    let last = MAX_CREATION_ENTRIES_PER_TENANT;
    assert_eq!(
        catalog.transaction().decide_creation(&acme(), key(last)),
        CreationDecision::WindowFull
    );
    assert!(matches!(
        create(&runtime, &catalog, &acme(), "g", Some(key(last))),
        Err(CatalogWriteError::Catalog(CatalogError::CreationRefused(
            CreationDecision::WindowFull
        )))
    ));
    assert_eq!(catalog.snapshot(), before);
    // A present key still replays.
    assert!(matches!(
        catalog.transaction().decide_creation(&acme(), key(5)),
        CreationDecision::Replay { .. }
    ));
    // Past the oldest entry's expiry, the new key takes the freed slot.
    now.store(1_000_000 + 24 * 60 * 60 * 1000, Ordering::SeqCst);
    create(&runtime, &catalog, &acme(), "g", Some(key(last))).unwrap();
    let entries = catalog.snapshot();
    assert_eq!(entries.creations().len(), MAX_CREATION_ENTRIES_PER_TENANT);
    assert!(entries.creations().iter().all(|entry| entry.key != "k0"));
}

#[test]
fn kind_tokens_round_trip_and_unknown_ones_are_refused() {
    for authority in [Authority::Direct, Authority::External, Authority::Knotrel] {
        assert_eq!(Authority::parse(authority.as_str()), Some(authority));
    }
    for persistence in [Persistence::None, Persistence::Snapshot, Persistence::Wal] {
        assert_eq!(Persistence::parse(persistence.as_str()), Some(persistence));
    }
    assert_eq!(Authority::parse("feeder"), None);
    assert_eq!(Persistence::parse("disk"), None);
    let standalone = GraphKind::STANDALONE;
    assert_eq!(standalone.authority(), Authority::Direct);
    assert_eq!(standalone.persistence(), Persistence::None);
    assert_eq!(standalone.mode(), "standalone");
    let durable = GraphKind::new(Authority::Knotrel, Persistence::Wal).unwrap();
    assert_eq!(durable.mode(), "durable");
    assert!(KindError.to_string().contains("knotrel/wal"));
    let record = GraphRecord::new(0).with_persistence("snapshot").unwrap();
    assert_eq!(record.persistence(), Some("snapshot"));
    assert!(GraphRecord::new(0).with_persistence("Snap shot").is_err());
}

#[test]
fn errors_convert_and_describe_themselves() {
    let open_errors = [
        CatalogOpenError::Catalog(CatalogError::Locked),
        CatalogOpenError::Io {
            op: "list",
            path: PathBuf::from("/data/graphs"),
            kind: io::ErrorKind::PermissionDenied,
        },
        CatalogOpenError::InvalidGraph {
            graph_id: "g_x".into(),
            reason: "unknown authority".into(),
        },
    ];
    for error in &open_errors {
        assert!(!error.to_string().is_empty());
    }
    assert!(open_errors[1].to_string().contains("/data/graphs"));

    let write_errors = [
        CatalogWriteError::Full { limit: 3 },
        CatalogWriteError::NotCatalogued,
        CatalogWriteError::Invalid("bad".into()),
        CatalogWriteError::Prepare("no log".into()),
        CatalogWriteError::Io {
            op: "remove",
            kind: io::ErrorKind::PermissionDenied,
        },
        CatalogWriteError::Catalog(CatalogError::Locked),
    ];
    for error in &write_errors {
        assert!(!error.to_string().is_empty());
    }

    let from = CatalogWriteError::from;
    assert_eq!(
        from(CatalogError::UnknownGraph("g".into())),
        CatalogWriteError::NotCatalogued
    );
    assert_eq!(
        from(CatalogError::LimitExceeded { limit: 2, found: 3 }),
        CatalogWriteError::Full { limit: 2 }
    );
    assert_eq!(
        from(CatalogError::Invalid("x".into())),
        CatalogWriteError::Invalid("x".into())
    );
    assert!(matches!(
        from(CatalogError::GraphDeleting("g".into())),
        CatalogWriteError::Invalid(_)
    ));
    assert_eq!(
        from(CatalogError::Locked),
        CatalogWriteError::Catalog(CatalogError::Locked)
    );
}

#[test]
fn the_catalog_and_its_transactions_are_inspectable() {
    let dir = TempDir::new("inspect");
    let (catalog, _) =
        GraphCatalog::open(dir.path(), CatalogOptions::default().with_max_graphs(7)).unwrap();
    assert_eq!(catalog.max_graphs(), 7);
    assert!(format!("{catalog:?}").contains("max_graphs: 7"));
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let graph = create(&runtime, &catalog, &acme(), "a", None).unwrap();
    let txn = catalog.transaction();
    assert!(format!("{txn:?}").contains("graphs: 1"));
    assert_eq!(txn.graph(&graph.id).unwrap().graph_id, graph.id.as_str());
}

/// A valid catalog entry of an `external/snapshot` graph.
fn entry(graph_id: &str) -> CatalogGraph {
    CatalogGraph {
        graph_id: graph_id.into(),
        tenant_id: None,
        created_at_ms: 1_764_000_000_000,
        revision: 3,
        engine: "compact-bfs".into(),
        authority: "external".into(),
        persistence: "snapshot".into(),
        residency: "bounded".into(),
        metadata: [("team".to_owned(), "payments".to_owned())].into(),
        lifecycle: GraphLifecycle::Active,
        ..CatalogGraph::default()
    }
}

const ID_A: &str = "g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90";
const ID_B: &str = "g_1c8e2d41-6b30-4f7c-8b5e-3e2f4a6b7c81";

/// Opens a data directory whose catalog holds `graphs`.
fn open_with(
    dir: &Path,
    graphs: Vec<CatalogGraph>,
) -> Result<(GraphCatalog, knotrel_runtime::StartupReport), CatalogOpenError> {
    let store = MemoryCatalogStore::new();
    let mut catalog = Catalog::new();
    for graph in graphs {
        catalog.create_graph(graph, None, 0).unwrap();
    }
    store.publish(&catalog).unwrap();
    GraphCatalog::open_with_store(
        DataLayout::new(dir),
        Box::new(store),
        CatalogOptions::default(),
    )
}

#[test]
fn catalogued_entries_are_rebuilt_and_checked_at_startup() {
    let dir = TempDir::new("entries");
    let (_, report) = open_with(dir.path(), vec![entry(ID_A)]).unwrap();
    let graph = &report.graphs[0];
    assert_eq!(graph.tenant, TenantId::local_default());
    assert_eq!(graph.residency, Residency::Bounded);
    assert_eq!(graph.kind, snapshot_kind());
    assert_eq!(graph.record.revision(), 3);
    assert_eq!(graph.record.mode(), Some("source_managed"));
    assert_eq!(graph.record.persistence(), Some("snapshot"));
    assert_eq!(
        graph.record.metadata().get("team").map(String::as_str),
        Some("payments")
    );

    let direct = CatalogGraph {
        authority: "direct".into(),
        persistence: "none".into(),
        ..entry(ID_A)
    };
    let error = open_with(dir.path(), vec![direct]).unwrap_err();
    assert!(
        matches!(&error, CatalogOpenError::InvalidGraph { graph_id, .. } if graph_id == ID_A),
        "{error}"
    );

    let warm = CatalogGraph {
        residency: "warm".into(),
        ..entry(ID_A)
    };
    let error = open_with(dir.path(), vec![warm]).unwrap_err();
    assert!(
        matches!(&error, CatalogOpenError::InvalidGraph { reason, .. } if reason == "unknown residency"),
        "{error}"
    );

    // The catalog's bound on names (256 bytes) is wider than the record's.
    let long_name = CatalogGraph {
        name: Some("n".repeat(200)),
        ..entry(ID_B)
    };
    let error = open_with(dir.path(), vec![entry(ID_A), long_name]).unwrap_err();
    assert!(
        matches!(&error, CatalogOpenError::InvalidGraph { graph_id, reason } if graph_id == ID_B && reason.starts_with("record")),
        "{error}"
    );
}

#[test]
fn directory_failures_fail_startup() {
    // `graphs` cannot be listed.
    let dir = TempDir::new("graphs-file");
    std::fs::create_dir_all(dir.path()).unwrap();
    std::fs::write(dir.path().join("graphs"), b"").unwrap();
    let error = GraphCatalog::open(dir.path(), CatalogOptions::default()).unwrap_err();
    assert!(
        matches!(error, CatalogOpenError::Io { op: "list", .. }),
        "{error}"
    );

    // An orphan named like a graph cannot be removed as a directory.
    let dir = TempDir::new("orphan-file");
    std::fs::create_dir_all(dir.path().join("graphs")).unwrap();
    std::fs::write(dir.path().join("graphs").join(ID_A), b"").unwrap();
    let error = GraphCatalog::open(dir.path(), CatalogOptions::default()).unwrap_err();
    assert!(
        matches!(
            error,
            CatalogOpenError::Io {
                op: "remove orphan graph directory",
                ..
            }
        ),
        "{error}"
    );

    // Neither can a deleted graph's directory.
    let dir = TempDir::new("deleting-file");
    std::fs::create_dir_all(dir.path().join("graphs")).unwrap();
    std::fs::write(dir.path().join("graphs").join(ID_A), b"").unwrap();
    let deleting = CatalogGraph {
        lifecycle: GraphLifecycle::Deleting,
        ..entry(ID_A)
    };
    let error = open_with(dir.path(), vec![deleting]).unwrap_err();
    assert!(
        matches!(
            error,
            CatalogOpenError::Io {
                op: "remove the directory of deleted graph",
                ..
            }
        ),
        "{error}"
    );
}

#[test]
fn directory_failures_refuse_changes_and_publish_nothing() {
    let dir = TempDir::new("change-fails");
    let (catalog, _) = open(dir.path());
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let graph = create(&runtime, &catalog, &acme(), "a", None).unwrap();

    // The deleted graph's directory cannot be removed: the entry stays.
    let mut txn = catalog.transaction();
    txn.publish_deleting(&graph.id).unwrap();
    std::fs::remove_dir_all(&graph.dirs.dir).unwrap();
    std::fs::write(&graph.dirs.dir, b"").unwrap();
    let error = txn.finish_deletion(&graph.id).unwrap_err();
    assert!(matches!(error, CatalogWriteError::Io { .. }), "{error}");
    assert!(txn.graph(&graph.id).is_some());

    // A record update of a deleting graph is refused.
    let updated = graph.record.clone();
    assert!(matches!(
        txn.publish_record(&graph.id, &updated),
        Err(CatalogWriteError::Invalid(_))
    ));
    drop(txn);

    // The new graph's directories cannot be created.
    std::fs::remove_dir_all(dir.path().join("graphs")).unwrap();
    std::fs::write(dir.path().join("graphs"), b"").unwrap();
    let error = create(&runtime, &catalog, &acme(), "b", None).unwrap_err();
    assert!(matches!(error, CatalogWriteError::Io { .. }), "{error}");
    assert_eq!(catalog.len(), 1);
}

#[test]
fn a_record_without_an_engine_is_not_catalogued() {
    let dir = TempDir::new("no-engine");
    let (catalog, _) = open(dir.path());
    let graph = CataloguedGraph::new(
        catalog.layout(),
        GraphId::parse(ID_A).unwrap(),
        acme(),
        snapshot_kind(),
        Residency::Resident,
        GraphRecord::new(0),
    )
    .unwrap();
    let error = catalog
        .transaction()
        .publish_creation(&graph, None, |_| Ok(()))
        .unwrap_err();
    assert!(matches!(error, CatalogWriteError::Invalid(_)), "{error}");
    assert!(catalog.is_empty());
}

#[test]
fn the_default_graph_is_never_registered_from_the_catalog() {
    let graph = CataloguedGraph::new(
        &DataLayout::new("/data"),
        GraphId::default_graph(),
        acme(),
        snapshot_kind(),
        Residency::Resident,
        record("a"),
    )
    .unwrap();
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    assert!(matches!(
        runtime.register_catalogued(&graph, limits()),
        Err(CreateError::IdTaken)
    ));
}

/// Writes `marker` into `<dir>/wal/marker`.
fn mark(dir: &Path, marker: &str) {
    std::fs::create_dir_all(dir.join("wal")).unwrap();
    std::fs::write(dir.join("wal").join("marker"), marker).unwrap();
}

fn marker(dir: &Path) -> String {
    std::fs::read_to_string(dir.join("wal").join("marker")).unwrap()
}

#[test]
fn a_replace_swap_publishes_the_staged_files() {
    let dir = TempDir::new("replace-swap");
    let (catalog, _) = open(dir.path());
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let id = create(&runtime, &catalog, &acme(), "g", None).unwrap().id;
    let layout = catalog.layout().clone();
    mark(&layout.graph(&id).dir, "old");

    // Nothing staged: refused, the graph's files untouched.
    assert_eq!(
        layout.swap_replacement(&id).unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
    assert_eq!(marker(&layout.graph(&id).dir), "old");

    let staged = layout.replace_staging(&id);
    assert_eq!(
        staged.dir,
        layout.graphs_dir().join(format!("{}.replace", id.as_str()))
    );
    assert_eq!(staged.wal, staged.dir.join("wal"));
    mark(&staged.dir, "new");
    layout.swap_replacement(&id).unwrap();
    assert_eq!(marker(&layout.graph(&id).dir), "new");
    assert!(!staged.dir.exists());
    assert!(
        !layout
            .graphs_dir()
            .join(format!("{}.replaced", id.as_str()))
            .exists()
    );

    // A restart keeps the published replace.
    drop(catalog);
    let (_catalog, report) = open(dir.path());
    assert_eq!(marker(&layout.graph(&id).dir), "new");
    assert!(report.rolled_back_replacements.is_empty());
    assert!(report.removed_replace_leftovers.is_empty());
}

#[test]
fn an_interrupted_replace_is_rolled_back_or_cleaned_at_startup() {
    let dir = TempDir::new("replace-crash");
    let (catalog, _) = open(dir.path());
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let crashed_between = create(&runtime, &catalog, &acme(), "g", None).unwrap().id;
    let crashed_staging = create(&runtime, &catalog, &acme(), "g", None).unwrap().id;
    let crashed_after = create(&runtime, &catalog, &acme(), "g", None).unwrap().id;
    let layout = catalog.layout().clone();
    let graphs = layout.graphs_dir();
    drop(catalog);

    // Crash between the two renames: the graph's directory is missing.
    mark(
        &graphs.join(format!("{}.replaced", crashed_between.as_str())),
        "old",
    );
    std::fs::remove_dir_all(layout.graph(&crashed_between).dir).unwrap();
    mark(&layout.replace_staging(&crashed_between).dir, "new");
    // Crash while staging: only a staging directory.
    mark(&layout.graph(&crashed_staging).dir, "old");
    mark(&layout.replace_staging(&crashed_staging).dir, "partial");
    // Crash after the publication point: the previous files remain.
    mark(&layout.graph(&crashed_after).dir, "new");
    mark(
        &graphs.join(format!("{}.replaced", crashed_after.as_str())),
        "old",
    );
    // Not a graph identifier: left alone.
    mark(&graphs.join("notes.replace"), "keep");
    mark(&graphs.join("notes.replaced"), "keep");

    let (_catalog, report) = open(dir.path());
    assert_eq!(
        report.rolled_back_replacements,
        [crashed_between.as_str().to_owned()]
    );
    assert_eq!(marker(&layout.graph(&crashed_between).dir), "old");
    assert_eq!(marker(&layout.graph(&crashed_staging).dir), "old");
    assert_eq!(marker(&layout.graph(&crashed_after).dir), "new");
    assert_eq!(report.removed_replace_leftovers.len(), 3);
    for id in [&crashed_between, &crashed_staging, &crashed_after] {
        assert!(!layout.replace_staging(id).dir.exists());
        assert!(!graphs.join(format!("{}.replaced", id.as_str())).exists());
    }
    assert_eq!(marker(&graphs.join("notes.replace")), "keep");
    assert_eq!(marker(&graphs.join("notes.replaced")), "keep");
    assert_eq!(report.graphs.len(), 3);
}

#[test]
fn a_rolled_back_replace_of_a_deleted_graph_is_removed_as_an_orphan() {
    let dir = TempDir::new("replace-deleted");
    let (catalog, _) = open(dir.path());
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let id = create(&runtime, &catalog, &acme(), "g", None).unwrap().id;
    catalog.transaction().publish_deleting(&id).unwrap();
    let layout = catalog.layout().clone();
    drop(catalog);
    let replaced = layout
        .graphs_dir()
        .join(format!("{}.replaced", id.as_str()));
    std::fs::rename(layout.graph(&id).dir, &replaced).unwrap();

    let (_catalog, report) = open(dir.path());
    assert_eq!(report.finished_deletions, [id.as_str().to_owned()]);
    assert!(!replaced.exists());
    assert!(!layout.graph(&id).dir.exists());
    assert!(report.graphs.is_empty());
}

fn stamp(node: &str, epoch: u64) -> OwnershipStamp {
    OwnershipStamp {
        node: node.into(),
        epoch,
    }
}

/// The format version of the newest catalog file of `dir`.
fn catalog_version(dir: &Path) -> u8 {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "knrc"))
        .collect();
    files.sort();
    std::fs::read(files.last().unwrap()).unwrap()[8]
}

#[test]
fn ownership_stamps_and_quarantines_survive_a_restart() {
    let dir = TempDir::new("cluster");
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let (stamped, quarantined) = {
        let (catalog, _) = open(dir.path());
        // A creation carries the epoch claimed before it.
        let mut txn = catalog.transaction();
        let loading = runtime
            .create_loading_with_record(&acme(), limits(), record("a"), Residency::Resident)
            .unwrap();
        let first = CataloguedGraph::new(
            catalog.layout(),
            loading.id().clone(),
            acme(),
            snapshot_kind(),
            Residency::Resident,
            record("a"),
        )
        .unwrap()
        .with_ownership(stamp("n1", 1));
        txn.publish_creation(&first, None, |_| Ok(())).unwrap();
        loading.finish(0).unwrap();
        drop(txn);
        let second = create(&runtime, &catalog, &acme(), "b", None).unwrap();
        assert_eq!(catalog_version(dir.path()), 2);

        let mut txn = catalog.transaction();
        txn.publish_ownership(&first.id, stamp("n1", 2)).unwrap();
        assert_eq!(
            txn.graph(&first.id).unwrap().ownership,
            Some(stamp("n1", 2))
        );
        // Several stamps at once, all or none; no stamp publishes nothing.
        txn.publish_ownerships(&[]).unwrap();
        txn.publish_ownerships(&[
            (second.id.clone(), stamp("n1", 4)),
            (first.id.clone(), stamp("n1", 3)),
        ])
        .unwrap();
        assert_eq!(
            txn.graph(&second.id).unwrap().ownership,
            Some(stamp("n1", 4))
        );
        assert!(matches!(
            txn.publish_ownerships(&[
                (second.id.clone(), stamp("n1", 5)),
                (first.id.clone(), stamp("n1", 0))
            ]),
            Err(CatalogWriteError::Invalid(_))
        ));
        assert_eq!(
            txn.graph(&second.id).unwrap().ownership,
            Some(stamp("n1", 4))
        );
        txn.publish_ownership(&first.id, stamp("n1", 2)).unwrap();
        assert!(matches!(
            txn.publish_ownership(&first.id, stamp("n1", 0)),
            Err(CatalogWriteError::Invalid(_))
        ));
        txn.publish_quarantine(&second.id).unwrap();
        // Again: nothing to publish.
        txn.publish_quarantine(&second.id).unwrap();
        assert_eq!(
            txn.publish_ownership(&second.id, stamp("n1", 3)),
            Err(CatalogWriteError::Invalid(
                "the graph is quarantined".into()
            ))
        );
        let unknown = GraphId::parse(ID_A).unwrap();
        assert_eq!(
            txn.publish_quarantine(&unknown),
            Err(CatalogWriteError::NotCatalogued)
        );
        assert_eq!(
            txn.publish_ownership(&unknown, stamp("n1", 1)),
            Err(CatalogWriteError::NotCatalogued)
        );
        drop(txn);
        assert!(!catalog.contains(&second.id));
        (first.id, second.id)
    };
    std::fs::create_dir_all(dir.path().join("graphs").join(quarantined.as_str())).unwrap();
    let (catalog, report) = open(dir.path());
    assert_eq!(report.graphs.len(), 1);
    assert_eq!(report.graphs[0].id, stamped);
    assert_eq!(report.graphs[0].ownership, Some(stamp("n1", 2)));
    assert_eq!(report.quarantined.len(), 1);
    assert_eq!(report.quarantined[0].id, quarantined);
    // A quarantined copy keeps its files and is deleted like any graph.
    assert!(report.removed_orphans.is_empty());
    let mut txn = catalog.transaction();
    txn.publish_deleting(&quarantined).unwrap();
    assert_eq!(
        txn.publish_quarantine(&quarantined),
        Err(CatalogWriteError::Invalid(
            "the graph is being deleted".into()
        ))
    );
    txn.finish_deletion(&quarantined).unwrap();
    assert!(
        !dir.path()
            .join("graphs")
            .join(quarantined.as_str())
            .exists()
    );
}

#[test]
fn a_catalog_without_cluster_data_keeps_version_1() {
    let dir = TempDir::new("plain");
    let runtime: Runtime<u32> = Runtime::new(RuntimeConfig::default());
    let (catalog, _) = open(dir.path());
    let graph = create(&runtime, &catalog, &acme(), "a", None).unwrap();
    assert_eq!(catalog_version(dir.path()), 1);
    catalog
        .transaction()
        .publish_record(
            &graph.id,
            &record("b").with_revision(std::num::NonZeroU64::new(2).unwrap()),
        )
        .unwrap();
    assert_eq!(catalog_version(dir.path()), 1);
}

#[test]
fn the_etcd_cluster_id_is_recorded_once_and_survives_a_restart() {
    let dir = TempDir::new("pinned");
    {
        let (catalog, _) = open(dir.path());
        let mut txn = catalog.transaction();
        assert_eq!(txn.etcd_cluster_id(), None);
        assert!(matches!(
            txn.publish_etcd_cluster_id(0),
            Err(CatalogWriteError::Invalid(_))
        ));
        txn.publish_etcd_cluster_id(7).unwrap();
        // Recording it again publishes nothing.
        txn.publish_etcd_cluster_id(7).unwrap();
        assert_eq!(txn.etcd_cluster_id(), Some(7));
    }
    assert_eq!(catalog_version(dir.path()), 2);
    let (catalog, _) = open(dir.path());
    assert_eq!(catalog.snapshot().etcd_cluster_id(), Some(7));
}
