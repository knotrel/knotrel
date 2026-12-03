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
    CataloguedGraph, CreateError, CreationKey, DataLayout, GraphCatalog, GraphKind, GraphRecord,
    GraphStatus, Persistence, RecordPatch, Residency, Runtime, RuntimeConfig, TenantId,
};
use knotrel_storage::catalog::{
    Catalog, CatalogError, CatalogStore, CreationDecision, MAX_CREATION_ENTRIES_PER_TENANT,
    MemoryCatalogStore,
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
