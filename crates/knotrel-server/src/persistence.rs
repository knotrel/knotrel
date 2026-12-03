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
//! - an `external` graph (persistence `none` or `snapshot`) starts empty
//!   and uninitialized, and its feeder rebuilds it (ADR 0016);
//! - a `knotrel/wal` graph is opened by [`crate::durable::open`] (WP-I2).
//!
//! Creation, record updates and deletion of catalogued graphs go through
//! the catalog's transaction in [`crate::graphs`].

use std::collections::HashMap;
use std::path::PathBuf;

use knotrel_core::EngineConfig;
use knotrel_runtime::{
    CatalogClock, CatalogOpenError, CatalogOptions, CataloguedGraph, GraphCatalog, GraphId,
    Persistence as PersistenceKind, Runtime, StartupReport, TenantId,
};
use knotrel_storage::catalog::CatalogError;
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
    let token = graph.record.engine().unwrap_or("");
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
        let options = CatalogOptions::default().with_max_graphs(config.max_graphs());
        let (catalog, report) = GraphCatalog::open(&dir, options).map_err(|error| match error {
            CatalogOpenError::Catalog(CatalogError::Locked) => format!(
                "{} is locked by another process or server: two servers never share one \
                 data directory",
                dir.display()
            ),
            other => format!("cannot open {}: {other}", dir.display()),
        })?;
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
        for path in &report.removed_orphans {
            tracing::info!(path = %path.display(), "removed a graph directory without a catalog entry");
        }
        tracing::info!(
            data_dir = %dir.display(),
            graphs = report.graphs.len(),
            "data directory opened"
        );
        Ok(Self {
            catalog,
            startup: Mutex::new(Some(report)),
        })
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
    ) {
        let Some(report) = self.startup.lock().take() else {
            return;
        };
        for graph in &report.graphs {
            if let Err(reason) = reopen_one(runtime, limits, config, graph) {
                panic!("cannot reopen catalogued graph {}: {reason}", graph.id);
            }
            tracing::info!(
                graph_id = graph.id.as_str(),
                persistence = graph.kind.persistence().as_str(),
                "catalogued graph reopened"
            );
        }
    }
}

/// Registers catalogued graph `graph` in `runtime` and installs its state.
/// The error's message is the reason.
fn reopen_one(
    runtime: &Runtime<GraphState>,
    limits: knotrel_runtime::AdmissionLimits,
    config: &ServerConfig,
    graph: &CataloguedGraph,
) -> Result<(), Box<dyn std::error::Error>> {
    let settings = settings(config, graph)?;
    let loading = runtime.register_catalogued(graph, limits)?;
    let state = match graph.kind.persistence() {
        PersistenceKind::Wal => crate::durable::open(graph, &settings)?,
        _ => {
            let mut state = GraphState::new(
                ServiceGraph::empty(
                    settings.engine,
                    settings.limits,
                    settings.lifecycle,
                    settings.inspection,
                ),
                config.dedup_window_size(),
            );
            state.set_graph_id(graph.id.as_str());
            state
        }
    };
    loading.finish(state).map_err(|_| "deleted while loading")?;
    Ok(())
}
