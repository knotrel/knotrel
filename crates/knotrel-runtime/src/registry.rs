//! The registry of graphs and the process-wide import permit.

use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use parking_lot::RwLock;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::budget::{Account, Ledger, MemoryUsage, Reservation, ResidencyConfig};
use crate::deletion::Deletion;
use crate::fence::Fencing;
use crate::graph::{AdmissionLimits, CellInit, DELETING, GraphCell, GraphHandle, Pin};
use crate::id::{GraphId, IdError, TenantId};
use crate::record::{GraphRecord, RecordError, RecordPatch};
use crate::residency::{
    self, EvictionReport, Footprint, GraphLoader, MemoryError, Residency, ResidencyCore,
};
use crate::tenant::{TenantAccount, TenantQuotas, TenantUsage};

/// Process-wide settings of a [`Runtime`].
///
/// # Examples
///
/// ```
/// use std::time::Duration;
/// use knotrel_runtime::RuntimeConfig;
///
/// let config = RuntimeConfig::default().with_deletion_drain_deadline(Duration::from_secs(5));
/// assert_eq!(config.deletion_drain_deadline(), Duration::from_secs(5));
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RuntimeConfig {
    deletion_drain_deadline: Duration,
    tenant_quotas: TenantQuotas,
}

impl RuntimeConfig {
    /// Default drain deadline of a deletion: 30 s, the default request
    /// timeout of the server, so an admitted request normally finishes
    /// within it.
    pub const DEFAULT_DELETION_DRAIN_DEADLINE: Duration = Duration::from_secs(30);

    /// Sets how long [`Deletion::wait`] waits for admitted work to finish.
    /// The deadline bounds the wait only: a graph still pinned at the
    /// deadline stays `Deleting` and is removed when its last worker ends.
    pub fn with_deletion_drain_deadline(mut self, deadline: Duration) -> Self {
        self.deletion_drain_deadline = deadline;
        self
    }

    /// The deletion drain deadline.
    pub fn deletion_drain_deadline(&self) -> Duration {
        self.deletion_drain_deadline
    }

    /// Sets the quotas of every tenant. The local default tenant's graphs
    /// count against them too, except the default graph, which is exempt.
    pub fn with_tenant_quotas(mut self, quotas: TenantQuotas) -> Self {
        self.tenant_quotas = quotas;
        self
    }

    /// The quotas of every tenant (the default graph is exempt).
    pub fn tenant_quotas(&self) -> TenantQuotas {
        self.tenant_quotas
    }
}

impl Default for RuntimeConfig {
    /// The default drain deadline and [`TenantQuotas::default`].
    fn default() -> Self {
        Self {
            deletion_drain_deadline: Self::DEFAULT_DELETION_DRAIN_DEADLINE,
            tenant_quotas: TenantQuotas::default(),
        }
    }
}

/// Why [`Runtime::enable_fencing`] refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum FencingError {
    /// Fencing is already enabled.
    AlreadyEnabled,
    /// A graph other than the default graph is already registered.
    GraphsRegistered,
}

impl std::fmt::Display for FencingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::AlreadyEnabled => "ownership fencing is already enabled",
            Self::GraphsRegistered => {
                "ownership fencing must be enabled before any graph other than the default one \
                 is registered"
            }
        })
    }
}

impl std::error::Error for FencingError {}

/// Why a graph could not be created.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CreateError {
    /// [`Runtime::create_default`] was already called.
    DefaultExists,
    /// No graph identifier could be generated.
    Id(IdError),
    /// The tenant already has its quota of graphs (graphs being deleted
    /// count until they are removed).
    TenantQuota,
    /// [`Runtime::register_unloaded`]: a graph with this identifier is
    /// already registered.
    IdTaken,
    /// [`Runtime::register_unloaded`]: the runtime has no [`GraphLoader`]
    /// to load the graph with.
    NoLoader,
}

impl std::fmt::Display for CreateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DefaultExists => f.write_str("the default graph already exists"),
            Self::Id(error) => write!(f, "cannot create graph: {error}"),
            Self::TenantQuota => f.write_str("tenant graph quota reached"),
            Self::IdTaken => f.write_str("a graph with this identifier is already registered"),
            Self::NoLoader => f.write_str("the runtime has no graph loader"),
        }
    }
}

impl std::error::Error for CreateError {}

/// Why a graph lookup failed.
///
/// A graph of another tenant, a graph being deleted and a graph that never
/// existed all give [`LookupError::NotFound`]: the answer reveals nothing
/// about other tenants' graphs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum LookupError {
    /// No graph with this identifier is visible to this tenant.
    NotFound,
}

impl std::fmt::Display for LookupError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("graph not found")
    }
}

impl std::error::Error for LookupError {}

/// Why a graph could not be deleted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum DeleteError {
    /// No graph with this identifier exists for this tenant (including one
    /// already removed).
    NotFound,
    /// The default graph cannot be deleted.
    DefaultGraph,
    /// The graph's record is not at the expected revision
    /// ([`Runtime::delete_at_revision`]); nothing changed.
    RevisionMismatch,
}

impl std::fmt::Display for DeleteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NotFound => "graph not found",
            Self::DefaultGraph => "the default graph cannot be deleted",
            Self::RevisionMismatch => "the graph record is at another revision",
        })
    }
}

impl std::error::Error for DeleteError {}

/// Why a graph's record could not be updated. Nothing changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum UpdateError {
    /// No graph with this identifier is visible to this tenant.
    NotFound,
    /// The record is not at the expected revision.
    RevisionMismatch,
    /// The patch breaks a bound of the record.
    Invalid(RecordError),
}

impl std::fmt::Display for UpdateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotFound => f.write_str("graph not found"),
            Self::RevisionMismatch => f.write_str("the graph record is at another revision"),
            Self::Invalid(error) => write!(f, "invalid graph record: {error}"),
        }
    }
}

impl std::error::Error for UpdateError {}

/// One listed graph: identifier, status and a copy of its record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GraphEntry {
    /// The graph's identifier.
    pub id: GraphId,
    /// Its lifecycle status when listed.
    pub status: crate::GraphStatus,
    /// A copy of its descriptive record.
    pub record: GraphRecord,
}

/// One page of [`Runtime::list_page`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GraphPage {
    /// The entries, in ascending identifier text.
    pub entries: Vec<GraphEntry>,
    /// The identifier to pass as `after` for the next page, or `None` when
    /// this page is the last.
    pub next_after: Option<GraphId>,
}

/// Seconds since the Unix epoch, or 0 if the clock is before it.
fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

/// The process's single import permit is taken.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ImportBusy;

impl std::fmt::Display for ImportBusy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("another import holds the import permit")
    }
}

impl std::error::Error for ImportBusy {}

/// The process's import permit (decision Q4 of ADR 0015: one for the whole
/// process, whatever the number of graphs, so concurrent imports and their
/// memory do not grow with the graphs). Released when dropped.
#[derive(Debug)]
pub struct ImportPermit {
    _permit: OwnedSemaphorePermit,
}

/// A graph registered but whose state is still being constructed.
///
/// While it exists the graph is visible with status
/// [`GraphStatus::Loading`](crate::GraphStatus::Loading) and refuses work.
/// [`LoadingGraph::finish`] installs the state; dropping the value instead
/// abandons the graph, which is then removed.
pub struct LoadingGraph<S> {
    pin: Option<Pin<S>>,
}

impl<S> std::fmt::Debug for LoadingGraph<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LoadingGraph")
            .field("id", &self.id())
            .finish()
    }
}

/// [`LoadingGraph::finish`] found the graph deleted during loading; the
/// state was dropped.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DeletedWhileLoading;

impl std::fmt::Display for DeletedWhileLoading {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("graph was deleted while loading")
    }
}

impl std::error::Error for DeletedWhileLoading {}

impl<S> LoadingGraph<S> {
    fn pin(&self) -> &Pin<S> {
        self.pin.as_ref().expect("present until finish or drop")
    }

    /// The graph's identifier.
    pub fn id(&self) -> &GraphId {
        &self.pin().cell().id
    }

    /// A handle to the loading graph (for example to report its status).
    pub fn handle(&self) -> GraphHandle<S> {
        GraphHandle::from_pin(self.pin().clone())
    }

    /// Installs the constructed state: the graph becomes active.
    ///
    /// # Errors
    ///
    /// [`DeletedWhileLoading`] if the graph was deleted meanwhile; `state`
    /// is dropped and the graph is removed once unpinned.
    pub fn finish(mut self, state: S) -> Result<GraphHandle<S>, DeletedWhileLoading> {
        let pin = self.pin.take().expect("present until finish or drop");
        if pin.cell().install(state) {
            Ok(GraphHandle::from_pin(pin))
        } else {
            Err(DeletedWhileLoading)
        }
    }
}

impl<S> Drop for LoadingGraph<S> {
    fn drop(&mut self) {
        if let Some(pin) = self.pin.take() {
            // Abandoned: the graph never becomes active.
            pin.cell().begin_deletion();
        }
    }
}

/// The registry's maps, under one lock so that a graph and its tenant's
/// graph count change together.
struct RegistryState<S> {
    graphs: HashMap<GraphId, Arc<GraphCell<S>>>,
    /// Accounts of named tenants that have at least one registered graph.
    tenants: HashMap<TenantId, Arc<TenantAccount>>,
}

pub(crate) struct RegistryInner<S> {
    state: RwLock<RegistryState<S>>,
    import: Arc<Semaphore>,
    config: RuntimeConfig,
    /// `None` for a runtime built with [`Runtime::new`].
    residency: Option<Arc<ResidencyCore<S>>>,
    /// Set once by [`Runtime::enable_fencing`], under the registry's write
    /// lock, while no graph but the default one is registered; read by
    /// every insertion under the same lock.
    fencing: OnceLock<Fencing>,
}

impl<S> RegistryInner<S> {
    /// Every registered cell. O(n) under the registry's read lock.
    pub(crate) fn cells(&self) -> Vec<Arc<GraphCell<S>>> {
        self.state.read().graphs.values().cloned().collect()
    }

    /// Erases `cell`'s entry, and its tenant's account with its last graph.
    /// Called once per cell (`finalize`), and an identifier is never reused,
    /// so the entry under `cell.id` is `cell`. An account is registered from
    /// its tenant's first graph until its last one is removed, so the
    /// registered account of `cell.tenant` is `cell`'s.
    pub(crate) fn remove(&self, cell: &Arc<GraphCell<S>>) {
        let mut state = self.state.write();
        let removed = state.graphs.remove(&cell.id);
        debug_assert!(removed.is_some_and(|registered| Arc::ptr_eq(&registered, cell)));
        if let Some(account) = cell.account()
            && account.remove_graph() == 0
        {
            let removed = state.tenants.remove(&cell.tenant);
            debug_assert!(removed.is_some_and(|registered| Arc::ptr_eq(&registered, account)));
        }
    }

    /// The registered cell, if `tenant` owns it.
    fn find(&self, tenant: &TenantId, id: &GraphId) -> Option<Arc<GraphCell<S>>> {
        self.state
            .read()
            .graphs
            .get(id)
            .filter(|cell| cell.tenant == *tenant)
            .cloned()
    }
}

/// The graphs of one process: a registry keyed by tenant and graph
/// identifier, each graph with its own lock, lifecycle, fail-stop flag and
/// admission lanes, plus the process-wide import permit.
///
/// `S` is the per-graph state. The runtime never inspects it; it guards it
/// with the graph's read-write lock and runs jobs on it. Cloning a `Runtime`
/// is cheap and every clone shares the same registry.
///
/// Registry operations take a short registry lock: creation and lookup are
/// expected O(1) (hash map), [`Self::list`] is O(n log n) in the number of
/// graphs. Admission and job execution on a [`GraphHandle`] do not touch the
/// registry.
///
/// # Examples
///
/// ```
/// use knotrel_runtime::{AdmissionLimits, Lane, Runtime, RuntimeConfig, TenantId};
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let runtime: Runtime<Vec<u64>> = Runtime::new(RuntimeConfig::default());
/// let acme = TenantId::new("acme")?;
/// let graph = runtime.create(&acme, AdmissionLimits::new(8, 0, 0)?, Vec::new())?;
///
/// // Same tenant: found. Another tenant: indistinguishable from missing.
/// assert!(runtime.get(&acme, graph.id()).is_ok());
/// assert!(runtime.get(&TenantId::new("other")?, graph.id()).is_err());
///
/// // Admission on the async side, the job itself on a worker thread.
/// let admitted = graph.admit(Lane::Shared)?;
/// let job = futures_lite_block_on(admitted.start());
/// job.write(&(), |state| state.push(7))?;
/// assert_eq!(graph.read_now(|state| state.clone())?, vec![7]);
///
/// let deletion = runtime.delete(&acme, graph.id())?;
/// drop((job, graph)); // the last pins: the graph is removed
/// assert!(deletion.is_drained());
/// # Ok(())
/// # }
/// # fn futures_lite_block_on<F: std::future::Future>(f: F) -> F::Output {
/// #     tokio::runtime::Builder::new_current_thread().build().unwrap().block_on(f)
/// # }
/// ```
pub struct Runtime<S> {
    inner: Arc<RegistryInner<S>>,
}

impl<S> Clone for Runtime<S> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<S> std::fmt::Debug for Runtime<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Runtime")
            .field("graphs", &self.graph_count())
            .field("tenants", &self.inner.state.read().tenants.len())
            .field("config", &self.inner.config)
            .finish()
    }
}

impl<S> Runtime<S> {
    /// Number of import permits of the process.
    pub const IMPORT_PERMITS: usize = 1;

    /// An empty runtime.
    pub fn new(config: RuntimeConfig) -> Self {
        Self {
            inner: Arc::new(RegistryInner {
                state: RwLock::new(RegistryState {
                    graphs: HashMap::new(),
                    tenants: HashMap::new(),
                }),
                import: Arc::new(Semaphore::new(Self::IMPORT_PERMITS)),
                config,
                residency: None,
                fencing: OnceLock::new(),
            }),
        }
    }

    /// An empty runtime with residency ([ADR 0020](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0020-memory-budgets-and-whole-graph-residency.md)).
    ///
    /// With budgets in `residency`, the runtime accounts every graph's
    /// [`Footprint`] plus a fixed amount, takes reservations for loads,
    /// imports, restores, creations and growing batches, and evicts
    /// inactive [`Residency::Bounded`] graphs through `loader`. Without
    /// budgets it behaves as [`Self::new`], except that graphs registered
    /// unloaded ([`Self::register_unloaded`]) are loaded on demand. Without
    /// a loader nothing is ever unloaded or loaded.
    ///
    /// # Examples
    ///
    /// ```
    /// use knotrel_runtime::{
    ///     AdmissionLimits, Footprint, MemoryBudgets, ResidencyConfig, Runtime, RuntimeConfig,
    ///     TenantId,
    /// };
    ///
    /// struct Nodes(Vec<u64>);
    /// impl Footprint for Nodes {
    ///     fn accounted_bytes(&self) -> u64 {
    ///         (self.0.capacity() * 8) as u64
    ///     }
    /// }
    ///
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let residency = ResidencyConfig::default()
    ///     .with_budgets(MemoryBudgets::new(1 << 20)?)
    ///     .with_graph_overhead(0);
    /// let runtime = Runtime::with_residency(RuntimeConfig::default(), residency, None);
    /// let graph = runtime.create(
    ///     &TenantId::new("acme")?,
    ///     AdmissionLimits::new(8, 0, 0)?,
    ///     Nodes(Vec::with_capacity(16)),
    /// )?;
    /// assert_eq!(graph.accounted_bytes(), Some(128));
    /// assert_eq!(runtime.memory_usage().unwrap().accounted_bytes, 128);
    /// # Ok(())
    /// # }
    /// ```
    pub fn with_residency(
        config: RuntimeConfig,
        residency: ResidencyConfig,
        loader: Option<Arc<dyn GraphLoader<S>>>,
    ) -> Self
    where
        S: Footprint,
    {
        let core = ResidencyCore::new(
            Arc::new(Ledger::new(residency)),
            loader,
            <S as Footprint>::accounted_bytes,
        );
        Self {
            inner: Arc::new(RegistryInner {
                state: RwLock::new(RegistryState {
                    graphs: HashMap::new(),
                    tenants: HashMap::new(),
                }),
                import: Arc::new(Semaphore::new(Self::IMPORT_PERMITS)),
                config,
                residency: Some(Arc::new(core)),
                fencing: OnceLock::new(),
            }),
        }
    }

    /// The residency settings, if the runtime has residency.
    pub fn residency_config(&self) -> Option<ResidencyConfig> {
        self.inner.residency.as_ref().map(|core| core.ledger.config)
    }

    /// The process's accounted memory, or `None` when no budgets are set.
    pub fn memory_usage(&self) -> Option<MemoryUsage> {
        self.inner.residency.as_ref()?.ledger.usage()
    }

    /// `tenant`'s accounted bytes, or `None` when no budgets are set. The
    /// default graph is not counted (it is exempt from tenant budgets).
    pub fn tenant_accounted_bytes(&self, tenant: &TenantId) -> Option<u64> {
        let core = self.inner.residency.as_ref()?;
        core.ledger.budgets()?;
        Some(core.ledger.lock().tenant_total(tenant))
    }

    /// Reserves `bytes` for work that will add memory before any state
    /// changes: a creation (`graph` is `None`), or an import or a restore
    /// into `graph` (ADR 0020 decisions 5 and 7). The graph, tenant and
    /// global budgets are checked and charged in one step. Never waits and
    /// never evicts: the caller refuses the request on error, and
    /// [`Self::evict_to_low_watermark`] frees room in the background. Drop
    /// the reservation once the work is done; the graph's real size is
    /// accounted from then on. Always succeeds, holding nothing, when no
    /// budgets are set.
    ///
    /// # Errors
    ///
    /// [`MemoryError::TooLarge`] if `bytes` alone exceed an applicable
    /// budget; [`MemoryError::Busy`] if only the global budget has no room
    /// (temporary saturation); [`MemoryError::BudgetExceeded`] if the graph
    /// or tenant budget has no room.
    pub fn try_reserve(
        &self,
        tenant: &TenantId,
        graph: Option<&GraphId>,
        bytes: u64,
    ) -> Result<Reservation, MemoryError> {
        let ledger = match &self.inner.residency {
            Some(core) => Arc::clone(&core.ledger),
            None => Arc::new(Ledger::new(ResidencyConfig::default())),
        };
        let exempt = tenant.is_local_default() && graph.is_some_and(GraphId::is_default);
        let account = Account {
            tenant: (!exempt).then(|| tenant.clone()),
            graph: graph.cloned(),
        };
        ledger
            .try_reserve(&account, bytes)
            .map_err(residency::memory_error)
    }

    /// Whether accounted bytes are above the high watermark, so that
    /// [`Self::evict_to_low_watermark`] has work to do.
    pub fn eviction_needed(&self) -> bool {
        self.inner.residency.as_ref().is_some_and(|core| {
            core.ledger.excess() > 0 || !core.ledger.tenants_over_budget().is_empty()
        })
    }

    /// Evicts inactive `bounded` graphs, least recently used first and
    /// outside their cooldown: any tenant's until global accounted bytes
    /// are at the low watermark, when they exceed the high one (ADR 0020
    /// decision 6); and, for each tenant over its own budget, that tenant's
    /// graphs until it is at the low watermark of its budget (ADR 0023
    /// decision 4). A graph over its own budget cannot be helped by
    /// eviction. Blocking: it publishes checkpoints or snapshots through
    /// the loader, so run it on a worker thread, for example when
    /// [`Self::eviction_needed`] turns true, which it does after a batch
    /// whose growth leaves a budget exceeded.
    ///
    /// When nothing can be evicted, accounted bytes stay above the budget
    /// and [`Self::eviction_needed`] stays true: growing writes keep being
    /// refused until graphs are deleted or the budget is raised.
    pub fn evict_to_low_watermark(&self) -> EvictionReport {
        let Some(core) = &self.inner.residency else {
            return EvictionReport::default();
        };
        let cells = self.inner.cells();
        let mut report = EvictionReport::default();
        for (tenant, need) in core.ledger.tenants_over_budget() {
            report += residency::evict(core, &cells, Some(&tenant), None, need, false);
        }
        let excess = core.ledger.excess();
        report += residency::evict(core, &cells, None, None, excess, false);
        report
    }

    /// The runtime's settings.
    pub fn config(&self) -> RuntimeConfig {
        self.inner.config
    }

    /// Enables ownership fencing of created graphs (ADR 0026 decision 4;
    /// see `fence.rs` for where the deadline is checked).
    ///
    /// Every graph registered afterwards, except the default graph, is
    /// served only while `fencing`'s provider reports this node as its
    /// owner with a lease deadline that has not passed. Call it once,
    /// before registering any other graph. Without this call nothing is
    /// fenced and every job behaves as before.
    ///
    /// # Errors
    ///
    /// [`FencingError::AlreadyEnabled`] on a second call;
    /// [`FencingError::GraphsRegistered`] if a graph other than the default
    /// graph is registered (it would stay unfenced). Nothing changes.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::sync::Arc;
    /// use knotrel_runtime::{
    ///     AdmissionLimits, AdmitError, Fencing, GraphId, Lane, Ownership, OwnershipProvider,
    ///     Refusal, Runtime, RuntimeConfig, TenantId,
    /// };
    ///
    /// /// A provider for which this node owns nothing.
    /// struct NoClaims;
    /// impl OwnershipProvider for NoClaims {
    ///     fn ownership(&self, _graph: &GraphId) -> Ownership {
    ///         Ownership::NotOwned
    ///     }
    /// }
    ///
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let runtime: Runtime<u64> = Runtime::new(RuntimeConfig::default());
    /// runtime.enable_fencing(Fencing::with_system_clock(Arc::new(NoClaims)))?;
    /// let graph = runtime.create(&TenantId::new("acme")?, AdmissionLimits::new(8, 0, 0)?, 0)?;
    /// assert!(graph.is_fenced());
    /// assert_eq!(
    ///     graph.admit(Lane::Shared).unwrap_err(),
    ///     AdmitError::Fenced(Refusal::NotOwned)
    /// );
    /// # Ok(())
    /// # }
    /// ```
    pub fn enable_fencing(&self, fencing: Fencing) -> Result<(), FencingError> {
        let registry = self.inner.state.write();
        if registry.graphs.keys().any(|id| !id.is_default()) {
            return Err(FencingError::GraphsRegistered);
        }
        self.inner
            .fencing
            .set(fencing)
            .map_err(|_| FencingError::AlreadyEnabled)?;
        drop(registry);
        Ok(())
    }

    /// Whether [`Self::enable_fencing`] was called.
    pub fn is_fencing_enabled(&self) -> bool {
        self.inner.fencing.get().is_some()
    }

    /// The registered graphs whose copy is quarantined
    /// ([`GraphHandle::quarantine`]), as `(tenant, graph)` pairs in no
    /// particular order, for reporting. Scans the registry: `O(n)` in the
    /// number of registered graphs, under the registry's read lock.
    pub fn quarantined(&self) -> Vec<(TenantId, GraphId)> {
        self.inner
            .state
            .read()
            .graphs
            .values()
            .filter(|cell| cell.is_quarantined())
            .map(|cell| (cell.tenant.clone(), cell.id.clone()))
            .collect()
    }

    /// Registered graphs, including loading graphs and graphs being deleted
    /// that are still pinned.
    pub fn graph_count(&self) -> usize {
        self.inner.state.read().graphs.len()
    }

    /// `tenant`'s usage against its quotas, or `None` for a tenant without
    /// registered graphs (the exempt default graph does not count).
    pub fn tenant_usage(&self, tenant: &TenantId) -> Option<TenantUsage> {
        self.inner
            .state
            .read()
            .tenants
            .get(tenant)
            .map(|account| account.usage())
    }

    /// Takes the process's import permit without waiting.
    ///
    /// # Errors
    ///
    /// [`ImportBusy`] while another import holds it.
    pub fn try_acquire_import(&self) -> Result<ImportPermit, ImportBusy> {
        Arc::clone(&self.inner.import)
            .try_acquire_owned()
            .map(|permit| ImportPermit { _permit: permit })
            .map_err(|_| ImportBusy)
    }

    /// Import permits currently held and the limit, as `(held, capacity)`.
    pub fn import_occupancy(&self) -> (usize, usize) {
        let available = self.inner.import.available_permits();
        (
            Self::IMPORT_PERMITS.saturating_sub(available),
            Self::IMPORT_PERMITS,
        )
    }

    /// Inserts a new cell under `id`, active if `state` is given, loading
    /// otherwise, and returns its first pin. Checks and counts the tenant's
    /// graph quota under the same lock. `Ok(None)` if `id` is taken.
    fn insert(
        &self,
        registry: &mut RegistryState<S>,
        id: GraphId,
        tenant: &TenantId,
        limits: AdmissionLimits,
        pending: &mut Pending<S>,
        placement: Placement,
    ) -> Result<Option<Pin<S>>, CreateError> {
        if registry.graphs.contains_key(&id) {
            return Ok(None);
        }
        // Only the default graph is exempt from quotas, so the single-graph
        // routes are never refused; every other graph, including those of
        // the local default tenant, counts. The same graph is the only one
        // never fenced: it never moves (ADR 0024 decision 2).
        let default_graph = tenant.is_local_default() && id.is_default();
        let fencing = if default_graph {
            None
        } else {
            self.inner.fencing.get().cloned()
        };
        let account = if default_graph {
            None
        } else {
            let quotas = self.inner.config.tenant_quotas;
            let account = registry
                .tenants
                .entry(tenant.clone())
                .or_insert_with(|| Arc::new(TenantAccount::new(quotas)));
            if !account.try_add_graph() {
                // An account created just now for a zero quota holds no graph.
                if account.usage().graphs == 0 {
                    registry.tenants.remove(tenant);
                }
                return Err(CreateError::TenantQuota);
            }
            Some(Arc::clone(account))
        };
        let cell = Arc::new(GraphCell::new(
            id.clone(),
            tenant.clone(),
            limits,
            Arc::downgrade(&self.inner),
            CellInit {
                state: None,
                residency: placement.residency,
                unloaded: placement.unloaded,
                residency_core: self.inner.residency.clone(),
                fencing,
            },
            account,
            pending.record.take().expect("present until inserted"),
        ));
        if let Some(state) = pending.state.take() {
            // Installed after construction so that its bytes are settled
            // with the cell's ledger account.
            let installed = cell.install(state);
            debug_assert!(installed, "a new cell is not deleting");
        }
        let pin = Pin::first(Arc::clone(&cell));
        registry.graphs.insert(id, cell);
        Ok(Some(pin))
    }

    /// Registers under a fresh identifier, retrying on the (not expected)
    /// collision of 122 random bits rather than reusing an identifier.
    fn register_fresh(
        &self,
        tenant: &TenantId,
        limits: AdmissionLimits,
        state: Option<S>,
        record: GraphRecord,
        residency: Residency,
    ) -> Result<Pin<S>, CreateError> {
        let mut pending = Pending {
            state,
            record: Some(record),
        };
        loop {
            let id = GraphId::generate().map_err(CreateError::Id)?;
            let mut registry = self.inner.state.write();
            if let Some(pin) = self.insert(
                &mut registry,
                id,
                tenant,
                limits,
                &mut pending,
                Placement::resident(residency),
            )? {
                return Ok(pin);
            }
        }
    }

    /// Registers a new graph of `tenant` in [`GraphStatus::Loading`](crate::GraphStatus::Loading)
    /// with a freshly generated identifier; install its state with
    /// [`LoadingGraph::finish`].
    ///
    /// # Errors
    ///
    /// [`CreateError::Id`] if no identifier could be generated;
    /// [`CreateError::TenantQuota`] if `tenant` already has its quota of
    /// graphs.
    pub fn create_loading(
        &self,
        tenant: &TenantId,
        limits: AdmissionLimits,
    ) -> Result<LoadingGraph<S>, CreateError> {
        let pin = self.register_fresh(
            tenant,
            limits,
            None,
            GraphRecord::new(unix_now()),
            Residency::Resident,
        )?;
        Ok(LoadingGraph { pin: Some(pin) })
    }

    /// Registers a new graph of `tenant` in [`GraphStatus::Loading`](crate::GraphStatus::Loading)
    /// with a freshly generated identifier, described by `record`, with
    /// `residency`. The creation path of a persisted graph: register it
    /// first (the tenant's quota is checked here), publish its catalog
    /// record under the new identifier
    /// ([`CatalogTxn::publish_creation`](crate::CatalogTxn::publish_creation)),
    /// then install its state with [`LoadingGraph::finish`], or drop the
    /// [`LoadingGraph`] if the publication failed.
    ///
    /// # Errors
    ///
    /// As [`Self::create_loading`].
    pub fn create_loading_with_record(
        &self,
        tenant: &TenantId,
        limits: AdmissionLimits,
        record: GraphRecord,
        residency: Residency,
    ) -> Result<LoadingGraph<S>, CreateError> {
        let pin = self.register_fresh(tenant, limits, None, record, residency)?;
        Ok(LoadingGraph { pin: Some(pin) })
    }

    /// Creates an active graph of `tenant` holding `state`.
    ///
    /// # Errors
    ///
    /// As [`Self::create_loading`].
    pub fn create(
        &self,
        tenant: &TenantId,
        limits: AdmissionLimits,
        state: S,
    ) -> Result<GraphHandle<S>, CreateError> {
        self.create_with_record(tenant, limits, GraphRecord::new(unix_now()), state)
    }

    /// Creates an active graph of `tenant` holding `state`, described by
    /// `record` (validated when it was built).
    ///
    /// # Errors
    ///
    /// As [`Self::create_loading`].
    pub fn create_with_record(
        &self,
        tenant: &TenantId,
        limits: AdmissionLimits,
        record: GraphRecord,
        state: S,
    ) -> Result<GraphHandle<S>, CreateError> {
        // Registered already active: there is no loading window.
        self.register_fresh(tenant, limits, Some(state), record, Residency::Resident)
            .map(GraphHandle::from_pin)
    }

    /// Creates an active [`Residency::Bounded`] graph of `tenant` holding
    /// `state`: it may be unloaded while inactive when budgets are set
    /// (ADR 0020 decision 3). Accept it only for a graph that can be
    /// recovered from disk; the runtime does not know authority or
    /// persistence. Without budgets it is never unloaded (decision 9). The
    /// state's bytes are accounted, but no reservation is taken: reserve
    /// the creation's peak with [`Self::try_reserve`] first.
    ///
    /// # Errors
    ///
    /// As [`Self::create_loading`].
    pub fn create_bounded(
        &self,
        tenant: &TenantId,
        limits: AdmissionLimits,
        record: GraphRecord,
        state: S,
    ) -> Result<GraphHandle<S>, CreateError> {
        self.register_fresh(tenant, limits, Some(state), record, Residency::Bounded)
            .map(GraphHandle::from_pin)
    }

    /// Registers an existing [`Residency::Bounded`] graph of `tenant` under
    /// its recorded identifier, without loading it: it is `Active` and
    /// [`ResidencyState::Unloaded`](crate::ResidencyState::Unloaded), and
    /// the first job that calls
    /// [`Job::ensure_resident`](crate::Job::ensure_resident) loads it
    /// through the runtime's [`GraphLoader`]. For graphs recovered from the
    /// catalog at startup. The tenant's graph quota applies.
    ///
    /// # Errors
    ///
    /// [`CreateError::NoLoader`] without a loader;
    /// [`CreateError::IdTaken`] if `id` is registered (the default graph's
    /// identifier included); [`CreateError::TenantQuota`].
    pub fn register_unloaded(
        &self,
        tenant: &TenantId,
        id: GraphId,
        limits: AdmissionLimits,
        record: GraphRecord,
    ) -> Result<(), CreateError> {
        if self
            .inner
            .residency
            .as_ref()
            .is_none_or(|core| core.loader.is_none())
        {
            return Err(CreateError::NoLoader);
        }
        if id.is_default() {
            return Err(CreateError::IdTaken);
        }
        let mut registry = self.inner.state.write();
        let pin = self
            .insert(
                &mut registry,
                id,
                tenant,
                limits,
                &mut Pending {
                    state: None,
                    record: Some(record),
                },
                Placement {
                    residency: Residency::Bounded,
                    unloaded: true,
                },
            )?
            .ok_or(CreateError::IdTaken)?;
        drop(registry);
        // The first pin is released at once: an unloaded graph is inactive.
        drop(pin);
        Ok(())
    }

    /// Registers a graph recovered from the persistent catalog at startup,
    /// under its recorded identifier, tenant, record and residency, in
    /// [`GraphStatus::Loading`](crate::GraphStatus::Loading): it is listed
    /// and found but refuses work. Build its state from `graph.dirs` (replay
    /// the log of a `knotrel/wal` graph, restore the newest snapshot of an
    /// `external/snapshot` graph, or start an `external` graph empty and
    /// uninitialized), then install it with [`LoadingGraph::finish`].
    /// Dropping the [`LoadingGraph`] instead abandons the graph in memory;
    /// its catalog entry is untouched.
    ///
    /// A [`Residency::Bounded`] graph may instead be registered unloaded
    /// with [`Self::register_unloaded`]. The tenant's graph quota applies:
    /// a catalog written with a larger quota can refuse a graph here.
    ///
    /// # Errors
    ///
    /// [`CreateError::IdTaken`] if `graph.id` is registered or is the
    /// default graph's identifier; [`CreateError::TenantQuota`].
    pub fn register_catalogued(
        &self,
        graph: &crate::CataloguedGraph,
        limits: AdmissionLimits,
    ) -> Result<LoadingGraph<S>, CreateError> {
        if graph.id.is_default() {
            return Err(CreateError::IdTaken);
        }
        let mut registry = self.inner.state.write();
        let pin = self
            .insert(
                &mut registry,
                graph.id.clone(),
                &graph.tenant,
                limits,
                &mut Pending {
                    state: None,
                    record: Some(graph.record.clone()),
                },
                Placement::resident(graph.residency),
            )?
            .ok_or(CreateError::IdTaken)?;
        Ok(LoadingGraph { pin: Some(pin) })
    }

    /// Creates the default graph: identifier [`GraphId::DEFAULT`], owned by
    /// [`TenantId::local_default`], undeletable. The single-graph routes keep
    /// the returned handle (a permanent pin) and use it directly, through the
    /// same admission and job path as any other graph.
    ///
    /// # Errors
    ///
    /// [`CreateError::DefaultExists`] if it already exists.
    pub fn create_default(
        &self,
        limits: AdmissionLimits,
        state: S,
    ) -> Result<GraphHandle<S>, CreateError> {
        let mut registry = self.inner.state.write();
        self.insert(
            &mut registry,
            GraphId::default_graph(),
            &TenantId::local_default(),
            limits,
            &mut Pending {
                state: Some(state),
                record: Some(GraphRecord::new(unix_now())),
            },
            Placement::resident(Residency::Resident),
        )?
        .map(GraphHandle::from_pin)
        .ok_or(CreateError::DefaultExists)
    }

    /// The default graph, if created.
    pub fn default_graph(&self) -> Option<GraphHandle<S>> {
        self.get(&TenantId::local_default(), &GraphId::default_graph())
            .ok()
    }

    /// Looks up and pins a graph of `tenant`.
    ///
    /// # Errors
    ///
    /// [`LookupError::NotFound`] if the graph does not exist, belongs to
    /// another tenant, or is being deleted.
    pub fn get(&self, tenant: &TenantId, id: &GraphId) -> Result<GraphHandle<S>, LookupError> {
        // The registry lock is released before pinning: a failed pin may
        // complete a removal, which takes the registry lock itself.
        let cell = self.inner.find(tenant, id).ok_or(LookupError::NotFound)?;
        Pin::acquire(cell)
            .map(GraphHandle::from_pin)
            .ok_or(LookupError::NotFound)
    }

    /// The identifiers of `tenant`'s graphs that are not being deleted,
    /// sorted by their text (identifiers carry no order of their own).
    pub fn list(&self, tenant: &TenantId) -> Vec<GraphId> {
        let mut ids: Vec<GraphId> = self
            .inner
            .state
            .read()
            .graphs
            .values()
            .filter(|cell| {
                cell.tenant == *tenant && cell.lifecycle.load(Ordering::SeqCst) != DELETING
            })
            .map(|cell| cell.id.clone())
            .collect();
        ids.sort_unstable_by(|a, b| a.as_str().cmp(b.as_str()));
        ids
    }

    /// One page of `tenant`'s graphs that are not being deleted, in
    /// ascending identifier text, starting after `after` (exclusive; it
    /// need not exist), with at most `limit` entries. The default graph is
    /// never listed: it is reached through [`Self::default_graph`].
    ///
    /// Each entry is read under the registry's read lock and the record's
    /// own lock, never the graph lock. O(n + k log k) for n registered
    /// graphs and k graphs of the tenant: the registry has no per-tenant
    /// index, which tenant quotas keep small.
    pub fn list_page(&self, tenant: &TenantId, after: Option<&GraphId>, limit: usize) -> GraphPage {
        let mut entries: Vec<GraphEntry> = self
            .inner
            .state
            .read()
            .graphs
            .values()
            .filter(|cell| {
                cell.tenant == *tenant
                    && !cell.id.is_default()
                    && cell.lifecycle.load(Ordering::SeqCst) != DELETING
                    && after.is_none_or(|after| cell.id.as_str() > after.as_str())
            })
            .map(|cell| GraphEntry {
                id: cell.id.clone(),
                status: cell.status(),
                record: cell.record.lock().clone(),
            })
            .collect();
        entries.sort_unstable_by(|a, b| a.id.as_str().cmp(b.id.as_str()));
        let more = entries.len() > limit;
        entries.truncate(limit);
        let next_after = if more {
            entries.last().map(|entry| entry.id.clone())
        } else {
            None
        };
        GraphPage {
            entries,
            next_after,
        }
    }

    /// Changes the descriptive record of a graph of `tenant` with `patch`.
    ///
    /// With `expected_revision`, the change applies only if the record is at
    /// that revision (a compare-and-set under the record's lock). A patch
    /// that changes nothing keeps the revision and succeeds. Returns the
    /// record after the change.
    ///
    /// # Errors
    ///
    /// [`UpdateError::NotFound`] as [`Self::get`];
    /// [`UpdateError::RevisionMismatch`] if `expected_revision` differs from
    /// the current revision (nothing changed); [`UpdateError::Invalid`] if
    /// the patch breaks a bound (nothing changed).
    pub fn update_record(
        &self,
        tenant: &TenantId,
        id: &GraphId,
        expected_revision: Option<u64>,
        patch: &RecordPatch,
    ) -> Result<GraphRecord, UpdateError> {
        let handle = self.get(tenant, id).map_err(|_| UpdateError::NotFound)?;
        let cell = handle.cell();
        let mut record = cell.record.lock();
        if let Some(expected) = expected_revision
            && expected != record.revision()
        {
            return Err(UpdateError::RevisionMismatch);
        }
        record.apply(patch).map_err(UpdateError::Invalid)?;
        Ok(record.clone())
    }

    /// Requests deletion of a graph of `tenant`.
    ///
    /// The graph enters [`GraphStatus::Deleting`](crate::GraphStatus::Deleting)
    /// at once: lookups no longer find it and admission on existing handles
    /// is refused. Admitted work finishes undisturbed; the graph is removed
    /// (state dropped, entry erased) when the last pin is released, which
    /// may be after the drain deadline. Wait for it with the returned
    /// [`Deletion`]. A second request while the graph is draining returns a
    /// deletion observing the same drain.
    ///
    /// # Errors
    ///
    /// [`DeleteError::NotFound`] if the graph does not exist (or no longer
    /// exists) for `tenant`; [`DeleteError::DefaultGraph`] for the default
    /// graph.
    pub fn delete(&self, tenant: &TenantId, id: &GraphId) -> Result<Deletion, DeleteError> {
        self.delete_checked(tenant, id, None)
    }

    /// Like [`Self::delete`], but only if the graph's record is at
    /// `expected_revision`. The revision is compared under the record's lock
    /// and deletion begins before it is released, so a concurrent
    /// [`Self::update_record`] cannot slip in between.
    ///
    /// # Errors
    ///
    /// As [`Self::delete`], and [`DeleteError::RevisionMismatch`] if the
    /// revision differs (the graph is left as it was).
    pub fn delete_at_revision(
        &self,
        tenant: &TenantId,
        id: &GraphId,
        expected_revision: u64,
    ) -> Result<Deletion, DeleteError> {
        self.delete_checked(tenant, id, Some(expected_revision))
    }

    fn delete_checked(
        &self,
        tenant: &TenantId,
        id: &GraphId,
        expected_revision: Option<u64>,
    ) -> Result<Deletion, DeleteError> {
        let cell = self.inner.find(tenant, id).ok_or(DeleteError::NotFound)?;
        if cell.tenant.is_local_default() && cell.id.is_default() {
            return Err(DeleteError::DefaultGraph);
        }
        let record = cell.record.lock();
        if expected_revision.is_some_and(|expected| expected != record.revision()) {
            return Err(DeleteError::RevisionMismatch);
        }
        // Lock order: the registry lock before record locks (listing).
        // `Deleting` is written under the record lock; removal, which takes
        // the registry lock, only after releasing it.
        let first = cell.mark_deleting();
        drop(record);
        cell.finalize_if_unpinned();
        Ok(Deletion::new(
            Arc::clone(&cell.drained),
            self.inner.config.deletion_drain_deadline(),
            !first,
        ))
    }
}

/// How [`Runtime::insert`] places a new graph.
#[derive(Clone, Copy)]
struct Placement {
    residency: Residency,
    /// Registered active with no state, loaded on demand.
    unloaded: bool,
}

impl Placement {
    fn resident(residency: Residency) -> Self {
        Self {
            residency,
            unloaded: false,
        }
    }
}

/// The state and record of a graph not yet inserted; taken by the insertion
/// that succeeds.
struct Pending<S> {
    state: Option<S>,
    record: Option<GraphRecord>,
}
