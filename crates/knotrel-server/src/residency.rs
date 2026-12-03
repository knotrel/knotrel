//! Memory budgets in the server (experimental, new in 1.4; ADR 0020 and
//! ADR 0023, #159).
//!
//! With `KNOTREL_MEMORY_BUDGET` the router's runtime accounts every graph:
//! its engine's report of the containers it owns plus the inspection node
//! index ([`crate::graph::ServiceGraph::allocated_bytes`]), and a fixed
//! amount per graph for the runtime's own structures. Work that adds memory
//! reserves it first, atomically over the graph, tenant and global budgets:
//!
//! - a batch reserves the growth its engine can bound beforehand
//!   ([`crate::graph::ServiceGraph::growth_bound`]) under the graph lock;
//!   after it, the graph's accounted bytes are reconciled with the engine's
//!   report, growth beyond the bound included (ADR 0023 decisions 2 and 3);
//! - a creation reserves the empty graph's bytes, and an import the bytes
//!   of the graph it builds, before anything changes ([`reserve`]); a
//!   restore (#160) does the same.
//!
//! While a graph, its tenant or the process is over budget, reads and
//! batches that cannot grow a graph are served and growing batches are
//! refused (ADR 0023 decision 4). This module maps the runtime's refusals
//! to the HTTP error codes and counts them for `/metrics`.
//!
//! With a data directory too, `bounded` graphs are unloaded by the
//! background eviction ([`Evictor`]) and loaded again on demand by the
//! [`Loader`]: every job first makes its graph resident, sharing one load
//! with the other jobs waiting for it (ADR 0020 decisions 3, 4 and 6).
//!
//! Without a budget nothing here runs: no reservation is taken and no
//! request is refused for memory (ADR 0020 decision 9).

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::{
    http::{HeaderValue, StatusCode, header::RETRY_AFTER},
    response::{IntoResponse, Response},
};
use knotrel_runtime::{
    BudgetScope, CataloguedGraph, GraphId, GraphKey, GraphLoader, LoadError, MemoryError,
    Persistence, Reservation, ResidencyError, TenantId,
};
use parking_lot::Mutex;

use crate::api::{ErrorCode, error_response};
use crate::service::{GraphState, Service};

/// The `Retry-After` of a `memory_busy` answer, in seconds: a hint, not a
/// promise. Room comes back when eviction or finishing work frees it, and
/// no recovery time is promised (ADR 0023 decision 4).
const RETRY_AFTER_SECONDS: u64 = 1;

/// A request refused for memory, with its HTTP error code. Nothing ran:
/// data and revision are unchanged, and reads are still served.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MemoryRefusal {
    /// 503 `memory_busy`, retryable: only the global budget has no room
    /// now.
    Busy,
    /// 409 `memory_budget_exceeded`: the graph's or the tenant's budget has
    /// no room, or is already exceeded.
    BudgetExceeded,
    /// 409 `graph_too_large`: the reservation alone exceeds a budget.
    TooLarge,
}

impl MemoryRefusal {
    /// Every refusal, in the order of the `code` label of
    /// `knotrel_memory_refusals_total`.
    pub(crate) const ALL: [Self; 3] = [Self::Busy, Self::BudgetExceeded, Self::TooLarge];

    /// The refusal of a growing batch (ADR 0020 decision 7, ADR 0023
    /// decision 4): `memory_budget_exceeded` when the graph or tenant
    /// budget is the limit, `memory_busy` when only the global one is.
    pub(crate) fn of_write(error: MemoryError) -> Self {
        match error {
            MemoryError::Busy | MemoryError::TooLarge(BudgetScope::Global) => Self::Busy,
            _ => Self::BudgetExceeded,
        }
    }

    /// The refusal of a creation, import or restore that could not reserve
    /// its peak (ADR 0020 decision 7).
    pub(crate) fn of_peak(error: MemoryError) -> Self {
        match error {
            MemoryError::TooLarge(_) => Self::TooLarge,
            MemoryError::BudgetExceeded(_) => Self::BudgetExceeded,
            _ => Self::Busy,
        }
    }

    /// The error code.
    pub(crate) fn code(self) -> ErrorCode {
        match self {
            Self::Busy => ErrorCode::MemoryBusy,
            Self::BudgetExceeded => ErrorCode::MemoryBudgetExceeded,
            Self::TooLarge => ErrorCode::GraphTooLarge,
        }
    }

    /// The HTTP status.
    pub(crate) fn status(self) -> StatusCode {
        match self {
            Self::Busy => StatusCode::SERVICE_UNAVAILABLE,
            Self::BudgetExceeded | Self::TooLarge => StatusCode::CONFLICT,
        }
    }

    /// The error message.
    pub(crate) fn message(self) -> &'static str {
        match self {
            Self::Busy => {
                "the global memory budget has no room now; nothing was applied, retry later"
            }
            Self::BudgetExceeded => {
                "the graph's or the tenant's memory budget has no room; nothing was applied and \
                 reads are still served"
            }
            Self::TooLarge => "the graph alone exceeds a memory budget; nothing was changed",
        }
    }

    /// The error response; `memory_busy` carries `Retry-After`.
    pub(crate) fn response(self) -> Response {
        let mut response = error_response(self.status(), self.code(), self.message().into());
        if self == Self::Busy {
            response
                .headers_mut()
                .insert(RETRY_AFTER, HeaderValue::from(RETRY_AFTER_SECONDS));
        }
        response
    }
}

impl IntoResponse for MemoryRefusal {
    fn into_response(self) -> Response {
        self.response()
    }
}

/// Counts of memory refusals by code, for `knotrel_memory_refusals_total`.
/// Kept whether or not metrics are enabled: three relaxed counters.
#[derive(Debug, Default)]
pub(crate) struct Refusals([AtomicU64; 3]);

impl Refusals {
    /// Counts `refusal`.
    pub(crate) fn count(&self, refusal: MemoryRefusal) {
        self.0[refusal as usize].fetch_add(1, Ordering::Relaxed);
    }

    /// The count of `refusal`.
    pub(crate) fn get(&self, refusal: MemoryRefusal) -> u64 {
        self.0[refusal as usize].load(Ordering::Relaxed)
    }
}

/// Reserves `bytes` for work that adds memory before it changes any state
/// (ADR 0020 decisions 5 and 7): a creation or a restore into a new graph
/// (`graph` is `None`), or an import or a replacing restore into `graph`,
/// whose current bytes stay counted until it is replaced. Hold the
/// reservation until the new state is installed, then drop it: the graph's
/// real size is accounted from then on. Never waits and never evicts.
/// Always succeeds, holding nothing, without a budget.
///
/// # Errors
///
/// The refusal, counted: `graph_too_large` if `bytes` alone exceed a
/// budget, `memory_budget_exceeded` if the graph or tenant budget has no
/// room, `memory_busy` if only the global one has none.
pub(crate) fn reserve(
    service: &Service,
    tenant: &TenantId,
    graph: Option<&GraphId>,
    bytes: u64,
) -> Result<Reservation, MemoryRefusal> {
    service
        .runtime()
        .try_reserve(tenant, graph, bytes)
        .map_err(|error| {
            let refusal = MemoryRefusal::of_peak(error);
            service.count_memory_refusal(refusal);
            tracing::warn!(
                code = refusal.code().as_str(),
                bytes,
                "memory reservation refused"
            );
            refusal
        })
}

/// The accounted bytes of a new, empty graph of `engine` under `config`:
/// what a creation reserves before anything changes. The runtime's fixed
/// amount per graph is included, because the reservation stands for the
/// whole settled size the graph will have.
pub(crate) fn creation_bytes(
    config: &crate::ServerConfig,
    engine: knotrel_core::EngineConfig,
) -> u64 {
    crate::graph::ServiceGraph::empty(
        engine,
        config.graph_limits(),
        config.topology_lifecycle(),
        config.inspection(),
    )
    .allocated_bytes()
    .saturating_add(config.residency_config().graph_overhead())
}

/// The expected peak accounted bytes of a graph rebuilt from `stored_bytes`
/// of checkpoint or snapshot and log on disk, without reading them: the
/// stored bytes themselves. The fixed amount per graph is added by the
/// runtime. The real size is accounted once the graph is installed; an
/// underestimate is handled like growth beyond a bound (ADR 0023
/// decision 4). For restores (#160) and loads of graphs not resident since
/// startup.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "called by the restore of #160 (WP-B2)")
)]
pub(crate) fn restore_estimate(stored_bytes: u64) -> u64 {
    stored_bytes
}

/// What [`Loader::prepare_unload`] saves before a graph is unloaded.
pub(crate) enum UnloadSave {
    /// Nothing: the files on disk already rebuild the state.
    Nothing,
    /// A due checkpoint of a durable graph, captured under the read lock.
    Checkpoint(
        knotrel_runtime::CheckpointTicket,
        crate::durable::CheckpointCopy,
    ),
    /// A fresh snapshot of an `external/snapshot` graph.
    Snapshot(crate::snapshot::GraphCopy),
}

/// How often a load retries a snapshot directory that a snapshot request
/// holds, and how long it waits between tries.
const LOCKED_RETRIES: u32 = 20;
const LOCKED_PAUSE: Duration = Duration::from_millis(50);

/// The server's [`GraphLoader`] (ADR 0020 decisions 3, 4 and 8): rebuilds
/// an unloaded `bounded` graph from its files, and saves what a load will
/// need before the runtime unloads one.
///
/// It knows the catalogued `bounded` graphs registered with
/// [`Self::track`]: a `knotrel/wal` graph is recovered from its newest
/// checkpoint and log like at startup; an `external/snapshot` graph is
/// restored from its newest snapshot as a new catching-up generation, and
/// its feeder session has ended (ADR 0016 decision 5).
pub(crate) struct Loader {
    config: crate::ServerConfig,
    graphs: Mutex<HashMap<GraphId, CataloguedGraph>>,
    /// The settled bytes of each graph when it was last unloaded: the
    /// estimate of its next load.
    sizes: Mutex<HashMap<GraphId, u64>>,
    /// Loads that installed a state, and loads that failed.
    loads: [AtomicU64; 2],
    /// Graphs whose unload was prepared (the runtime then unloads them
    /// unless a job pinned them meanwhile).
    unloads: AtomicU64,
}

impl std::fmt::Debug for Loader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Loader").finish_non_exhaustive()
    }
}

impl Loader {
    /// A loader for the catalogued graphs of `config`'s data directory.
    pub(crate) fn new(config: &crate::ServerConfig) -> Self {
        Self {
            config: config.clone(),
            graphs: Mutex::new(HashMap::new()),
            sizes: Mutex::new(HashMap::new()),
            loads: [AtomicU64::new(0), AtomicU64::new(0)],
            unloads: AtomicU64::new(0),
        }
    }

    /// Registers catalogued `bounded` graph `graph`, so it can be loaded.
    pub(crate) fn track(&self, graph: CataloguedGraph) {
        self.graphs.lock().insert(graph.id.clone(), graph);
    }

    /// Forgets graph `id`, once it is deleted.
    pub(crate) fn forget(&self, id: &GraphId) {
        self.graphs.lock().remove(id);
        self.sizes.lock().remove(id);
    }

    /// Loads that succeeded and loads that failed, since startup.
    pub(crate) fn loads(&self) -> (u64, u64) {
        (
            self.loads[0].load(Ordering::Relaxed),
            self.loads[1].load(Ordering::Relaxed),
        )
    }

    /// Unloads prepared since startup.
    pub(crate) fn unloads(&self) -> u64 {
        self.unloads.load(Ordering::Relaxed)
    }

    fn graph(&self, key: &GraphKey) -> Result<CataloguedGraph, LoadError> {
        self.graphs
            .lock()
            .get(&key.id)
            .filter(|graph| graph.tenant == key.tenant)
            .cloned()
            .ok_or_else(|| LoadError::new("the graph is not a catalogued bounded graph"))
    }

    fn build(&self, graph: &CataloguedGraph) -> Result<GraphState, String> {
        let settings = crate::persistence::settings(&self.config, graph)?;
        let dedup = self.config.dedup_window_size();
        let id = graph.id.as_str();
        match graph.kind.persistence() {
            Persistence::Wal => crate::durable::open(graph, &settings, &self.config),
            Persistence::Snapshot => {
                let dir = open_snapshots(graph)?;
                match dir.load(settings)? {
                    Some(restored) => GraphState::restored(restored, dedup, id),
                    None => Ok(crate::persistence::empty_state(graph, settings, dedup)),
                }
            }
            _ => Err("the graph has no persistence to load from".into()),
        }
    }
}

/// Opens graph `graph`'s snapshot directory, waiting briefly while a
/// snapshot request holds its lock.
fn open_snapshots(graph: &CataloguedGraph) -> Result<crate::snapshot::SnapshotDir, String> {
    let mut tries = 0;
    loop {
        match crate::snapshot::SnapshotDir::open_graph(
            graph.dirs.snapshots.clone(),
            graph.id.as_str(),
            graph.tenant.name(),
        ) {
            Ok(dir) => return Ok(dir),
            Err(knotrel_storage::StoreError::Locked) if tries < LOCKED_RETRIES => {
                tries += 1;
                std::thread::sleep(LOCKED_PAUSE);
            }
            Err(error) => return Err(format!("cannot open the snapshot directory: {error}")),
        }
    }
}

/// The bytes of the files in `dir`, and of its largest file.
fn dir_bytes(dir: &std::path::Path) -> (u64, u64) {
    std::fs::read_dir(dir).map_or((0, 0), |entries| {
        entries
            .flatten()
            .filter_map(|entry| entry.metadata().ok())
            .filter(std::fs::Metadata::is_file)
            .fold((0, 0), |(total, largest), metadata| {
                (
                    total.saturating_add(metadata.len()),
                    largest.max(metadata.len()),
                )
            })
    })
}

impl GraphLoader<GraphState> for Loader {
    /// The settled bytes of the graph when it was last unloaded; before its
    /// first unload (a graph registered unloaded at startup), the bytes of
    /// its log plus its largest checkpoint or snapshot file. An estimate:
    /// the real size is accounted once the graph is installed.
    fn load_estimate(&self, key: &GraphKey) -> Result<u64, LoadError> {
        if let Some(bytes) = self.sizes.lock().get(&key.id) {
            return Ok(*bytes);
        }
        let graph = self.graph(key)?;
        let (log, _) = dir_bytes(&graph.dirs.wal);
        let (_, snapshot) = dir_bytes(&graph.dirs.snapshots);
        Ok(log.saturating_add(snapshot))
    }

    fn load(&self, key: &GraphKey) -> Result<GraphState, LoadError> {
        let started = std::time::Instant::now();
        let delay = self.config.load_delay();
        if !delay.is_zero() {
            std::thread::sleep(delay);
        }
        let loaded = self
            .graph(key)
            .and_then(|graph| self.build(&graph).map_err(LoadError::new));
        let id = key.id.as_str();
        let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        match &loaded {
            Ok(_) => {
                self.loads[0].fetch_add(1, Ordering::Relaxed);
                tracing::info!(graph_id = id, elapsed_ms, "graph loaded");
            }
            Err(error) => {
                self.loads[1].fetch_add(1, Ordering::Relaxed);
                tracing::error!(
                    graph_id = id,
                    elapsed_ms,
                    reason = error.message(),
                    "graph load failed; it stays unloaded"
                );
            }
        }
        loaded
    }

    fn prepare_unload(&self, key: &GraphKey, state: &GraphState) -> Result<(), LoadError> {
        let graph = self.graph(key)?;
        let id = key.id.as_str();
        let refuse = |reason: String| {
            tracing::info!(graph_id = id, reason, "graph not unloaded");
            LoadError::new(reason)
        };
        let plan = state
            .unload_plan(key.tenant.name(), &graph.dirs.snapshots)
            .map_err(refuse)?;
        match plan {
            UnloadSave::Nothing => {}
            UnloadSave::Checkpoint(ticket, copy) => {
                // The log alone recovers the graph: a failed checkpoint
                // only makes the next load longer.
                let published = copy
                    .into_image()
                    .map_err(|error| error.to_string())
                    .and_then(|image| ticket.publish(&image).map_err(|error| error.to_string()));
                if let Err(reason) = published {
                    tracing::warn!(graph_id = id, reason, "checkpoint before unloading failed");
                }
            }
            UnloadSave::Snapshot(copy) => {
                let dir = open_snapshots(&graph).map_err(refuse)?;
                let report = dir.publish(copy).map_err(|error| {
                    refuse(format!("the snapshot before unloading failed: {error}"))
                })?;
                tracing::info!(
                    graph_id = id,
                    snapshot_id = %report.snapshot.id,
                    size_bytes = report.snapshot.size_bytes,
                    "snapshot published before unloading"
                );
            }
        }
        self.sizes.lock().insert(
            key.id.clone(),
            knotrel_runtime::Footprint::accounted_bytes(state),
        );
        self.unloads.fetch_add(1, Ordering::Relaxed);
        tracing::info!(graph_id = id, "graph unloading");
        Ok(())
    }
}

/// The answer to a job whose graph could not be made resident.
pub(crate) fn residency_refusal(error: &ResidencyError) -> Option<MemoryRefusal> {
    match error {
        ResidencyError::Busy => Some(MemoryRefusal::Busy),
        ResidencyError::TooLarge(_) => Some(MemoryRefusal::TooLarge),
        _ => None,
    }
}

/// How often the background eviction checks the budgets without being
/// woken: graphs whose cooldown ended become evictable without any request.
const EVICTION_TICK: Duration = Duration::from_secs(1);

/// The background eviction (ADR 0020 decision 6): a thread that unloads
/// inactive `bounded` graphs, least recently used first and outside their
/// cooldown, while accounted bytes are above the high watermark or a
/// tenant is over its budget. Woken after work that may have grown a
/// graph, and every second. It stops when the service is dropped.
pub(crate) struct Evictor(std::sync::mpsc::SyncSender<()>);

impl Evictor {
    /// Starts the eviction thread. Each round calls `round`, which returns
    /// `false` once the service is gone; the thread also stops when the
    /// returned `Evictor` is dropped.
    pub(crate) fn start(round: impl Fn() -> bool + Send + 'static) -> Self {
        let (wake, woken) = std::sync::mpsc::sync_channel::<()>(1);
        std::thread::Builder::new()
            .name("knotrel-evict".into())
            .spawn(move || {
                use std::sync::mpsc::RecvTimeoutError;
                loop {
                    match woken.recv_timeout(EVICTION_TICK) {
                        Ok(()) | Err(RecvTimeoutError::Timeout) => {}
                        Err(RecvTimeoutError::Disconnected) => return,
                    }
                    if !round() {
                        return;
                    }
                }
            })
            .expect("the eviction thread starts");
        Self(wake)
    }

    /// One eviction round on `runtime`: unloads graphs if the budgets
    /// call for it.
    pub(crate) fn evict(runtime: &knotrel_runtime::Runtime<GraphState>) {
        if !runtime.eviction_needed() {
            return;
        }
        let report = runtime.evict_to_low_watermark();
        if report.unloaded > 0 || report.prepare_failures > 0 {
            tracing::info!(
                unloaded = report.unloaded,
                freed_bytes = report.freed_bytes,
                kept = report.prepare_failures,
                "background eviction"
            );
        }
    }

    /// Wakes the eviction thread; a wake already pending is enough.
    pub(crate) fn wake(&self) {
        let _ = self.0.try_send(());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn writes_and_peaks_map_to_their_codes() {
        use BudgetScope::{Global, Graph, Tenant};
        for (error, write, peak) in [
            (MemoryError::Busy, MemoryRefusal::Busy, MemoryRefusal::Busy),
            (
                MemoryError::BudgetExceeded(Graph),
                MemoryRefusal::BudgetExceeded,
                MemoryRefusal::BudgetExceeded,
            ),
            (
                MemoryError::BudgetExceeded(Tenant),
                MemoryRefusal::BudgetExceeded,
                MemoryRefusal::BudgetExceeded,
            ),
            (
                MemoryError::TooLarge(Graph),
                MemoryRefusal::BudgetExceeded,
                MemoryRefusal::TooLarge,
            ),
            (
                MemoryError::TooLarge(Global),
                MemoryRefusal::Busy,
                MemoryRefusal::TooLarge,
            ),
        ] {
            assert_eq!(MemoryRefusal::of_write(error), write, "{error:?}");
            assert_eq!(MemoryRefusal::of_peak(error), peak, "{error:?}");
        }
    }

    #[test]
    fn residency_errors_map_to_memory_refusals_or_none() {
        assert_eq!(
            residency_refusal(&ResidencyError::Busy),
            Some(MemoryRefusal::Busy)
        );
        assert_eq!(
            residency_refusal(&ResidencyError::TooLarge(BudgetScope::Graph)),
            Some(MemoryRefusal::TooLarge)
        );
        for error in [
            ResidencyError::LoadFailed(LoadError::new("disk")),
            ResidencyError::Deleted,
            ResidencyError::Unavailable,
        ] {
            assert_eq!(residency_refusal(&error), None);
        }
        assert_eq!(
            dir_bytes(std::path::Path::new("/nonexistent/knotrel")),
            (0, 0)
        );
    }

    #[test]
    fn responses_carry_status_code_and_retry_after() {
        let busy = MemoryRefusal::Busy.response();
        assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(busy.headers()[RETRY_AFTER], "1");
        for refusal in [MemoryRefusal::BudgetExceeded, MemoryRefusal::TooLarge] {
            let response = refusal.into_response();
            assert_eq!(response.status(), StatusCode::CONFLICT);
            assert!(response.headers().get(RETRY_AFTER).is_none());
        }
        let refusals = Refusals::default();
        refusals.count(MemoryRefusal::TooLarge);
        assert_eq!(
            MemoryRefusal::ALL.map(|refusal| refusals.get(refusal)),
            [0, 0, 1]
        );
        assert_eq!(restore_estimate(42), 42);
    }
}
