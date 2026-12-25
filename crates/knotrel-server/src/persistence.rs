//! The data directory (`KNOTREL_DATA_DIR`, experimental, new in 1.4): the
//! persistent catalog of graphs in the server (ADR 0022, #155, #157).
//!
//! [`Persistence::open`] runs when the configuration is built: it opens and
//! locks the directory, recovers the catalog (finishing published deletions
//! and removing orphan graph directories) and checks every catalogued graph
//! against the settings, so a bad data directory refuses to start.
//! [`Persistence::reopen`] then registers every catalogued graph in the
//! router's runtime under its recorded identifier and record:
//!
//! - an `external/none` graph, or an `external/snapshot` graph without a
//!   snapshot, starts empty and uninitialized, and its feeder rebuilds it
//!   (ADR 0016);
//! - an `external/snapshot` graph with snapshots is registered as loading
//!   (it refuses work with 503) and restored from its newest valid snapshot
//!   on a background thread, one graph at a time; it then catches up until
//!   its feeder's barrier, or starts empty if the snapshot cannot be used
//!   (ADR 0022 decision 3);
//! - a `knotrel/wal` graph is opened by [`crate::durable::open`] (WP-I2);
//! - with a memory budget, a `bounded` graph of either persisted kind is
//!   registered unloaded instead, and loaded by its first request
//!   ([`crate::residency::Loader`], ADR 0020 decision 4).
//!
//! Creation, record updates and deletion of catalogued graphs go through
//! the catalog's transaction in [`crate::graphs`].

use std::collections::HashMap;
use std::path::{Path, PathBuf};

use knotrel_core::EngineConfig;
use knotrel_runtime::{
    CatalogClock, CatalogOpenError, CatalogOptions, CataloguedGraph, GraphCatalog, GraphId,
    Persistence as PersistenceKind, Runtime, StartupReport, TenantId,
};
use knotrel_storage::catalog::CatalogError;
use knotrel_storage::upgrade::{UpgradeError, UpgradeOptions, UpgradeReport, prepare_data_dir};
use parking_lot::Mutex;

use crate::ServerConfig;
use crate::graph::ServiceGraph;
use crate::service::GraphState;
use crate::snapshot::GraphSettings;

/// A shared [`Persistence`], held by [`ServerConfig`].
///
/// `ServerConfig` is stable and unwind safe; the catalog holds a trait
/// object and a lock, which are not. Asserting unwind safety is sound here:
/// every catalog change is all-or-nothing (the published catalog is replaced
/// only after a successful publication), so a panic during a change leaves
/// the previous catalog in force, in memory and on disk.
#[derive(Clone, Debug)]
pub(crate) struct SharedPersistence(pub(crate) std::sync::Arc<Persistence>);

impl std::panic::UnwindSafe for SharedPersistence {}
impl std::panic::RefUnwindSafe for SharedPersistence {}

/// An open, locked data directory with its catalog.
pub(crate) struct Persistence {
    catalog: GraphCatalog,
    /// The catalogued graphs found at startup, until a router reopens them.
    startup: Mutex<Option<StartupReport>>,
    /// The recovered durable default graph (`KNOTREL_MODE=durable`), until
    /// a router serves it.
    default_graph: Mutex<Option<crate::durable::OpenedGraph>>,
}

impl std::fmt::Debug for Persistence {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Persistence")
            .field("catalog", &self.catalog)
            .finish_non_exhaustive()
    }
}

/// The engine of a recorded engine token, as [`EngineConfig::as_str`] wrote
/// it.
pub(crate) fn engine_from_token(token: &str) -> Option<EngineConfig> {
    [
        EngineConfig::CompactBfs,
        EngineConfig::EulerTour,
        EngineConfig::Hdt,
        EngineConfig::ClusterForest,
    ]
    .into_iter()
    .find(|engine| engine.as_str() == token)
}

/// The settings of a catalogued graph's in-memory state under `config`.
pub(crate) fn settings(
    config: &ServerConfig,
    graph: &CataloguedGraph,
) -> Result<GraphSettings, String> {
    settings_of(config, graph.record.engine())
}

/// The settings under `config` of a graph recorded with engine `token`.
pub(crate) fn settings_of(
    config: &ServerConfig,
    token: Option<&str>,
) -> Result<GraphSettings, String> {
    let token = token.unwrap_or("");
    let engine = engine_from_token(token).ok_or_else(|| format!("unknown engine {token:?}"))?;
    if config.topology_lifecycle() && !knotrel_core::LifecycleGraph::supports_engine(engine) {
        return Err(format!(
            "engine {token} does not support topology lifecycle, which this server enables"
        ));
    }
    Ok(GraphSettings {
        engine,
        limits: config.graph_limits(),
        lifecycle: config.topology_lifecycle(),
        inspection: config.inspection(),
    })
}

/// The refusal of a data directory locked by another owner.
fn locked(dir: &Path) -> String {
    format!(
        "{} is locked by another process or server: two servers never share one data \
         directory",
        dir.display()
    )
}

/// The reason a data directory's format check or upgrade refused it.
fn upgrade_refusal(error: &UpgradeError, dir: &Path) -> String {
    match error {
        UpgradeError::Catalog(CatalogError::Locked) => locked(dir),
        UpgradeError::Required { .. } => format!(
            "{error}. Back up {} first (restoring that backup with the previous release is \
             the only way back), then start with KNOTREL_STORAGE_FORMAT_UPGRADE=true",
            dir.display()
        ),
        other => format!("cannot open {}: {other}", dir.display()),
    }
}

/// The reason the catalog of a data directory could not be opened.
fn catalog_refusal(error: &CatalogOpenError, dir: &Path) -> String {
    match error {
        CatalogOpenError::Catalog(CatalogError::Locked) => locked(dir),
        other => format!("cannot open {}: {other}", dir.display()),
    }
}

/// Logs what a format check did: an upgrade finished after a restart, and
/// every format rewritten.
fn log_upgrade(report: &UpgradeReport, dir: &Path) {
    if report.resumed {
        tracing::warn!(
            data_dir = %dir.display(),
            "finished a storage format upgrade interrupted before the restart"
        );
    }
    for change in &report.upgraded {
        tracing::warn!(
            data_dir = %dir.display(),
            format = %change.format,
            from = change.from,
            to = change.to,
            "upgraded the storage format; the previous release can no longer open this \
             data directory"
        );
    }
}

impl Persistence {
    /// Opens the data directory `dir` and checks every catalogued graph
    /// against `config` (its tenant quotas, topology lifecycle and graph
    /// limit). Blocking. The error is the reason, for a configuration error.
    pub(crate) fn open(
        dir: PathBuf,
        config: &ServerConfig,
        clock: Option<CatalogClock>,
    ) -> Result<Self, String> {
        if dir.as_os_str().is_empty() {
            return Err("must be a nonempty directory path".into());
        }
        // The storage format is checked, and upgraded only with the opt-in
        // (ADR 0021 decision 7, #294), before the catalog is opened.
        // Cluster mode records ownership stamps in catalog version 2
        // (ADR 0026); `with_cluster` requires the opt-in.
        let upgrade = UpgradeOptions {
            allow_upgrade: config.storage_format_upgrade(),
            max_graphs: config.max_graphs(),
            cluster: config.cluster().is_some(),
        };
        let upgraded =
            prepare_data_dir(&dir, upgrade).map_err(|error| upgrade_refusal(&error, &dir))?;
        log_upgrade(&upgraded, &dir);
        let options = CatalogOptions::default().with_max_graphs(config.max_graphs());
        let (catalog, report) =
            GraphCatalog::open(&dir, options).map_err(|error| catalog_refusal(&error, &dir))?;
        let catalog = match clock {
            Some(clock) => catalog.with_clock(clock),
            None => catalog,
        };
        let mut per_tenant: HashMap<&TenantId, usize> = HashMap::new();
        for graph in &report.graphs {
            settings(config, graph)
                .map_err(|reason| format!("catalogued graph {}: {reason}", graph.id))?;
            let count = per_tenant.entry(&graph.tenant).or_default();
            *count += 1;
            if *count > config.tenant_max_graphs() {
                return Err(format!(
                    "a tenant owns more catalogued graphs than KNOTREL_TENANT_MAX_GRAPHS ({}); \
                     raise the quota",
                    config.tenant_max_graphs()
                ));
            }
        }
        for graph_id in &report.finished_deletions {
            tracing::info!(graph_id, "finished a deletion published before the restart");
        }
        for graph in &report.quarantined {
            tracing::warn!(
                graph_id = graph.id.as_str(),
                "kept a quarantined copy, not loaded"
            );
        }
        for path in &report.removed_orphans {
            tracing::info!(path = %path.display(), "removed a graph directory without a catalog entry");
        }
        let default_graph = if config.durable_default_graph() {
            let dirs = catalog.layout().graph(&GraphId::default_graph());
            Some(crate::durable::open_default(&dirs, config)?)
        } else {
            None
        };
        tracing::info!(
            data_dir = %dir.display(),
            graphs = report.graphs.len(),
            "data directory opened"
        );
        Ok(Self {
            catalog,
            startup: Mutex::new(Some(report)),
            default_graph: Mutex::new(default_graph),
        })
    }

    /// Takes the recovered durable default graph, once per data directory.
    pub(crate) fn take_default_graph(&self) -> Option<crate::durable::OpenedGraph> {
        self.default_graph.lock().take()
    }

    /// The catalog.
    pub(crate) fn catalog(&self) -> &GraphCatalog {
        &self.catalog
    }

    /// The default graph's snapshot directory, `graphs/default/snapshots/`.
    pub(crate) fn default_snapshots_dir(&self) -> PathBuf {
        self.catalog
            .layout()
            .graph(&GraphId::default_graph())
            .snapshots
    }

    /// Registers every catalogued graph found at startup in `runtime`, once
    /// per data directory (a second router built from the same
    /// configuration reopens nothing). Blocking.
    ///
    /// # Panics
    ///
    /// If a graph cannot be registered or opened. [`Self::open`] checked the
    /// settings and quotas, so this happens only for a durable graph this
    /// build cannot open: the server must not serve without it.
    pub(crate) fn reopen(
        &self,
        runtime: &Runtime<GraphState>,
        limits: knotrel_runtime::AdmissionLimits,
        config: &ServerConfig,
        loader: Option<&crate::residency::Loader>,
    ) {
        let Some(report) = self.startup.lock().take() else {
            return;
        };
        let mut restores = Vec::new();
        for graph in report.graphs {
            // With a loader, a `bounded` graph is registered unloaded and
            // loaded by its first request (ADR 0020 decision 4).
            if let Some(loader) = loader
                && graph.residency == knotrel_runtime::Residency::Bounded
            {
                // Fails only on an identifier already taken, which the
                // catalog's unique identifiers rule out.
                runtime
                    .register_unloaded(
                        &graph.tenant,
                        graph.id.clone(),
                        limits,
                        graph.record.clone(),
                    )
                    .expect("a catalogued graph registers unloaded");
                tracing::info!(
                    graph_id = graph.id.as_str(),
                    "catalogued bounded graph registered unloaded"
                );
                loader.track(graph);
                continue;
            }
            match reopen_one(runtime, limits, config, &graph) {
                Err(reason) => panic!("cannot reopen catalogued graph {}: {reason}", graph.id),
                Ok(Some(restore)) => restores.push(restore),
                Ok(None) => {}
            }
        }
        if restores.is_empty() {
            return;
        }
        let dedup_capacity = config.dedup_window_size();
        // The thread ends after the last restore; a server dropped meanwhile
        // only wastes the remaining loads.
        std::thread::Builder::new()
            .name("knotrel-restore".into())
            .spawn(move || {
                for restore in restores {
                    restore.run(dedup_capacity);
                }
            })
            .expect("the snapshot restore thread starts");
    }
}

/// A catalogued graph registered as loading, to restore from its snapshots.
struct Restore {
    loading: knotrel_runtime::LoadingGraph<GraphState>,
    graph: CataloguedGraph,
    settings: GraphSettings,
}

impl Restore {
    /// Restores the graph from its newest valid snapshot, or starts it empty
    /// when the snapshot cannot be used, and installs it. Blocking.
    fn run(self, dedup_capacity: usize) {
        let Self {
            loading,
            graph,
            settings,
        } = self;
        let id = graph.id.as_str();
        let restored = crate::snapshot::SnapshotDir::open_graph(
            graph.dirs.snapshots.clone(),
            id,
            graph.tenant.name(),
        )
        .map_err(crate::snapshot::because(
            "cannot open the snapshot directory",
        ))
        .and_then(|dir| dir.load(settings))
        .and_then(|loaded| {
            loaded
                .map(|restored| GraphState::restored(restored, dedup_capacity, id))
                .transpose()
        });
        let state = match restored {
            Ok(Some(state)) => state,
            Ok(None) => {
                tracing::info!(
                    graph_id = id,
                    "no valid snapshot to restore; waiting for the feeder's import"
                );
                empty_state(&graph, settings, dedup_capacity)
            }
            Err(reason) => {
                tracing::warn!(
                    graph_id = id,
                    reason,
                    "snapshot restore failed; falling back to a rebuild by the feeder"
                );
                empty_state(&graph, settings, dedup_capacity)
            }
        };
        // A graph deleted while restoring is dropped with its state.
        let _ = loading.finish(state);
    }
}

/// The empty, uninitialized state of catalogued graph `graph`.
pub(crate) fn empty_state(
    graph: &CataloguedGraph,
    settings: GraphSettings,
    dedup_capacity: usize,
) -> GraphState {
    let mut state = GraphState::new(
        ServiceGraph::empty(
            settings.engine,
            settings.limits,
            settings.lifecycle,
            settings.inspection,
        ),
        dedup_capacity,
    );
    state.set_graph_id(graph.id.as_str());
    state
}

/// Whether `dir` holds a published snapshot file. A missing or unreadable
/// directory holds none that can be restored without reading it.
pub(crate) fn has_snapshots(dir: &std::path::Path) -> bool {
    std::fs::read_dir(dir).is_ok_and(|entries| {
        entries.flatten().any(|entry| {
            entry
                .file_name()
                .to_str()
                .is_some_and(|name| name.starts_with("snapshot-") && name.ends_with(".knrs"))
        })
    })
}

/// Registers catalogued graph `graph` in `runtime` and installs its state,
/// or returns it as loading to restore from its snapshots. The error's
/// message is the reason.
fn reopen_one(
    runtime: &Runtime<GraphState>,
    limits: knotrel_runtime::AdmissionLimits,
    config: &ServerConfig,
    graph: &CataloguedGraph,
) -> Result<Option<Restore>, Box<dyn std::error::Error>> {
    let settings = settings(config, graph)?;
    let loading = runtime.register_catalogued(graph, limits)?;
    let state = match graph.kind.persistence() {
        PersistenceKind::Wal => crate::durable::open(graph, &settings, config)?,
        PersistenceKind::Snapshot if has_snapshots(&graph.dirs.snapshots) => {
            return Ok(Some(Restore {
                loading,
                graph: graph.clone(),
                settings,
            }));
        }
        _ => empty_state(graph, settings, config.dedup_window_size()),
    };
    loading.finish(state).map_err(|_| "deleted while loading")?;
    tracing::info!(
        graph_id = graph.id.as_str(),
        persistence = graph.kind.persistence().as_str(),
        "catalogued graph reopened"
    );
    Ok(None)
}

#[cfg(test)]
mod tests {
    use knotrel_storage::formats::Format;
    use knotrel_storage::upgrade::FormatChange;

    use super::*;

    #[test]
    fn format_refusals_name_the_directory_and_the_way_forward() {
        let dir = Path::new("/srv/knotrel/data");
        let required = UpgradeError::Required {
            format: Format::Catalog,
            found: 1,
            required: 2,
        };
        let reason = upgrade_refusal(&required, dir);
        assert!(reason.contains("catalog format version 1"), "{reason}");
        assert!(reason.contains("requires version 2"), "{reason}");
        assert!(
            reason.contains("Back up /srv/knotrel/data first"),
            "{reason}"
        );
        assert!(
            reason.ends_with("KNOTREL_STORAGE_FORMAT_UPGRADE=true"),
            "{reason}"
        );
        for reason in [
            upgrade_refusal(&UpgradeError::Catalog(CatalogError::Locked), dir),
            catalog_refusal(&CatalogOpenError::Catalog(CatalogError::Locked), dir),
        ] {
            assert!(reason.contains("is locked by another process"), "{reason}");
        }
        let marker = UpgradeError::UnsupportedMarker { found: 9 };
        assert!(upgrade_refusal(&marker, dir).starts_with("cannot open /srv/knotrel/data: "));
        let catalog = CatalogOpenError::Catalog(CatalogError::UpgradeUnfinished);
        assert!(catalog_refusal(&catalog, dir).contains("unfinished"));
    }

    #[test]
    fn upgrades_are_logged() {
        let lines = std::sync::Arc::new(Mutex::new(Vec::<u8>::new()));
        let writer = {
            let lines = lines.clone();
            move || Capture(lines.clone())
        };
        let subscriber = tracing_subscriber::fmt()
            .with_writer(writer)
            .with_ansi(false)
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            log_upgrade(
                &UpgradeReport {
                    upgraded: vec![FormatChange {
                        format: Format::Catalog,
                        from: 1,
                        to: 2,
                    }],
                    resumed: true,
                },
                Path::new("data"),
            );
            log_upgrade(&UpgradeReport::default(), Path::new("data"));
        });
        std::io::Write::flush(&mut Capture(lines.clone())).unwrap();
        let text = String::from_utf8(lines.lock().clone()).unwrap();
        assert!(text.contains("finished a storage format upgrade"), "{text}");
        assert!(text.contains("upgraded the storage format"), "{text}");
        assert!(text.contains("format=catalog from=1 to=2"), "{text}");
        assert_eq!(text.lines().count(), 2, "{text}");
    }

    /// A log writer into a shared buffer.
    struct Capture(std::sync::Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for Capture {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().extend_from_slice(bytes);
            Ok(bytes.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
}
