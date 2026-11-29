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
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            deletion_drain_deadline: Self::DEFAULT_DELETION_DRAIN_DEADLINE,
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
}

impl std::fmt::Display for CreateError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::DefaultExists => f.write_str("the default graph already exists"),
            Self::Id(error) => write!(f, "cannot create graph: {error}"),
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
}

impl std::fmt::Display for DeleteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::NotFound => "graph not found",
            Self::DefaultGraph => "the default graph cannot be deleted",
        })
    }
}

impl std::error::Error for DeleteError {}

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

pub(crate) struct RegistryInner<S> {
    graphs: RwLock<HashMap<GraphId, Arc<GraphCell<S>>>>,
    import: Arc<Semaphore>,
    config: RuntimeConfig,
}

impl<S> RegistryInner<S> {
    /// Erases `cell`'s entry. Called once per cell (`finalize`), and an
    /// identifier is never reused, so the entry under `cell.id` is `cell`.
    pub(crate) fn remove(&self, cell: &Arc<GraphCell<S>>) {
        let removed = self.graphs.write().remove(&cell.id);
        debug_assert!(removed.is_some_and(|registered| Arc::ptr_eq(&registered, cell)));
    }

    /// The registered cell, if `tenant` owns it.
    fn find(&self, tenant: &TenantId, id: &GraphId) -> Option<Arc<GraphCell<S>>> {
        self.graphs
            .read()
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
                graphs: RwLock::new(HashMap::new()),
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
        self.inner.graphs.read().len()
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

    /// Inserts a new cell, active if `state` is given, loading otherwise,
    /// and returns its first pin; `None` if `id` is taken.
    fn register(
        &self,
        id: GraphId,
        tenant: TenantId,
        limits: AdmissionLimits,
        state: Option<S>,
    ) -> Option<Pin<S>> {
        let mut graphs = self.inner.graphs.write();
        if graphs.contains_key(&id) {
            return None;
        }
        let cell = Arc::new(GraphCell::new(
            id.clone(),
            tenant,
            limits,
            Arc::downgrade(&self.inner),
            state,
        ));
        let pin = Pin::first(Arc::clone(&cell));
        graphs.insert(id, cell);
        Some(pin)
    }

    /// Registers under a fresh identifier, retrying on the (not expected)
    /// collision of 122 random bits rather than reusing an identifier.
    fn register_fresh(
        &self,
        tenant: &TenantId,
        limits: AdmissionLimits,
        mut state: Option<S>,
    ) -> Result<Pin<S>, CreateError> {
        loop {
            let id = GraphId::generate().map_err(CreateError::Id)?;
            let mut graphs = self.inner.graphs.write();
            if graphs.contains_key(&id) {
                continue;
            }
            let cell = Arc::new(GraphCell::new(
                id.clone(),
                tenant.clone(),
                limits,
                Arc::downgrade(&self.inner),
                state.take(),
            ));
            let pin = Pin::first(Arc::clone(&cell));
            graphs.insert(id, cell);
            return Ok(pin);
        }
    }

    /// Registers a new graph of `tenant` in [`GraphStatus::Loading`](crate::GraphStatus::Loading)
    /// with a freshly generated identifier; install its state with
    /// [`LoadingGraph::finish`].
    ///
    /// # Errors
    ///
    /// [`CreateError::Id`] if no identifier could be generated.
    pub fn create_loading(
        &self,
        tenant: &TenantId,
        limits: AdmissionLimits,
    ) -> Result<LoadingGraph<S>, CreateError> {
        let pin = self.register_fresh(tenant, limits, None)?;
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
        // Registered already active: there is no loading window.
        self.register_fresh(tenant, limits, Some(state))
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
        self.register(
            GraphId::default_graph(),
            TenantId::local_default(),
            limits,
            Some(state),
        )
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
            .graphs
            .read()
            .values()
            .filter(|cell| {
                cell.tenant == *tenant && cell.lifecycle.load(Ordering::SeqCst) != DELETING
            })
            .map(|cell| cell.id.clone())
            .collect();
        ids.sort_unstable_by(|a, b| a.as_str().cmp(b.as_str()));
        ids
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
        let cell = self.inner.find(tenant, id).ok_or(DeleteError::NotFound)?;
        if cell.tenant.is_local_default() && cell.id.is_default() {
            return Err(DeleteError::DefaultGraph);
        }
        let first = cell.begin_deletion();
        Ok(Deletion::new(
            Arc::clone(&cell.drained),
            self.inner.config.deletion_drain_deadline(),
            !first,
        ))
    }
}
