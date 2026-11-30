//! The registry of graphs and the process-wide import permit.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use parking_lot::RwLock;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::deletion::Deletion;
use crate::graph::{AdmissionLimits, DELETING, GraphCell, GraphHandle, Pin};
use crate::id::{GraphId, IdError, TenantId};
use crate::record::{GraphRecord, RecordError, RecordPatch};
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
}

impl std::fmt::Display for CreateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DefaultExists => f.write_str("the default graph already exists"),
            Self::Id(error) => write!(f, "cannot create graph: {error}"),
            Self::TenantQuota => f.write_str("tenant graph quota reached"),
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
}

impl<S> RegistryInner<S> {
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
            }),
        }
    }

    /// The runtime's settings.
    pub fn config(&self) -> RuntimeConfig {
        self.inner.config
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
        state: &mut Option<S>,
        record: &mut Option<GraphRecord>,
    ) -> Result<Option<Pin<S>>, CreateError> {
        if registry.graphs.contains_key(&id) {
            return Ok(None);
        }
        // Only the default graph is exempt from quotas, so the single-graph
        // routes are never refused; every other graph, including those of
        // the local default tenant, counts.
        let account = if tenant.is_local_default() && id.is_default() {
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
            state.take(),
            account,
            record.take().expect("present until inserted"),
        ));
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
        mut state: Option<S>,
        record: GraphRecord,
    ) -> Result<Pin<S>, CreateError> {
        let mut record = Some(record);
        loop {
            let id = GraphId::generate().map_err(CreateError::Id)?;
            let mut registry = self.inner.state.write();
            if let Some(pin) =
                self.insert(&mut registry, id, tenant, limits, &mut state, &mut record)?
            {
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
        let pin = self.register_fresh(tenant, limits, None, GraphRecord::new(unix_now()))?;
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
        self.register_fresh(tenant, limits, Some(state), record)
            .map(GraphHandle::from_pin)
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
            &mut Some(state),
            &mut Some(GraphRecord::new(unix_now())),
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
