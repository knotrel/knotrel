//! A deterministic in-memory control plane with a controllable clock.
//!
//! [`MemoryControlPlane`] holds the state of one simulated control plane.
//! Each simulated node talks to it through its own [`MemoryClient`], which
//! can be cut off ([`MemoryClient::set_reachable`]) or given faults
//! ([`MemoryClient::inject`]) without affecting the other nodes. Time moves
//! only when a test moves the [`ManualClock`]. The documentation of
//! [`MemoryControlPlane`] states its determinism, fidelity and complexity.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use crate::auth::{AuthGuard, AuthProbe, EtcdAuth, EtcdAuthMode, Phase};
use crate::error::{Conflict, ControlPlaneError};
use crate::ids::{
    ClusterNodeId, Epoch, EtcdClusterId, GraphId, LeaseId, LeaseTtl, Revision, TenantId,
};
use crate::model::{
    CatalogEntry, Change, Claim, ClaimRequest, CreateOutcome, CutoverPosition, Drain, GraphPage,
    LeaseGrant, MigrationRecord, MoveRequest, NewGraph, NewMigration, NewMoveRequest,
    NodeRegistration, PromotionRequest, ReplicaSetChange, Reservation, TransferRequest, Versioned,
    WatchEvent, WatchScope,
};
use crate::plane::{BoxFuture, ControlPlane, ControlPlaneResult, Watcher};
use crate::rules::{self, TenantState, View, Write};
use crate::token::TransferToken;

pub(crate) mod layout2;
#[cfg(test)]
mod tests;

use layout2::ops::{self as per_node, Adoption, Plane, Scope};

/// A clock that moves only when told to, shared by everything that clones
/// it.
///
/// It counts milliseconds from an arbitrary origin. The in-memory control
/// plane decides lease expiry with it, and simulated nodes can compute their
/// local lease deadlines from the same clock (or from clones advanced at
/// different rates, to simulate drift).
///
/// ```
/// use std::time::Duration;
/// use knotrel_cluster::ManualClock;
///
/// let clock = ManualClock::new();
/// let shared = clock.clone();
/// clock.advance(Duration::from_millis(1_500));
/// assert_eq!(shared.now_ms(), 1_500);
/// ```
#[derive(Clone, Debug, Default)]
pub struct ManualClock(Arc<AtomicU64>);

impl ManualClock {
    /// A clock at 0 ms.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The current time, in milliseconds since the clock's origin.
    #[must_use]
    pub fn now_ms(&self) -> u64 {
        self.0.load(Ordering::SeqCst)
    }

    /// Moves the clock forward by `by`, saturating at `u64::MAX` ms.
    pub fn advance(&self, by: Duration) {
        let by = u64::try_from(by.as_millis()).unwrap_or(u64::MAX);
        // `try_update` retries if another thread moved the clock meanwhile;
        // the closure never refuses, so the result is always `Ok`.
        let _ = self
            .0
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |current| {
                Some(current.saturating_add(by))
            });
    }
}

/// A fault that a [`MemoryClient`] applies to its next operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// The request is not delivered: the operation changes nothing and fails
    /// with [`ControlPlaneError::Unavailable`].
    Unavailable,
    /// The request is delivered and applied, but the answer is lost: the
    /// operation fails with [`ControlPlaneError::OutcomeUnknown`]. This is
    /// how a test makes a claim's transaction "fail" after the node recorded
    /// the epoch locally.
    LostAnswer,
}

/// The shared state of one simulated control plane.
///
/// Each simulated node talks to it through its own [`MemoryClient`], which
/// can be cut off ([`MemoryClient::set_reachable`]) or given faults
/// ([`MemoryClient::inject`]) without affecting the other nodes. Time moves
/// only when a test moves the [`ManualClock`].
///
/// # Determinism
///
/// Every operation runs to completion, under one lock, when the method is
/// *called*; the returned future is already complete. So the order of calls
/// is the order of transactions, and a test writes an interleaving (for
/// example a commit racing an abort) as a plain sequence of calls. Lease
/// expiry is evaluated against the clock at the start of every operation and
/// by [`MemoryControlPlane::advance`]. Lease identifiers are allocated in
/// sequence from 1.
///
/// # Fidelity
///
/// The model follows etcd's semantics as far as the [`ControlPlane`]
/// contract depends on them: one global revision that grows by one per
/// successful write transaction, per-value modification revisions, leases
/// whose expiry removes every bound value in one revision, renewals that do
/// not change the revision, and watches that start after a revision and fail
/// once it is compacted.
///
/// # Complexity
///
/// Point operations are `O(log n)` in the number of graphs, nodes or leases,
/// except the creation-window check, which is `O(k)` in the tenant's
/// creation entries (at most 256 live ones, as in 1.4), and lease expiry,
/// which scans the claims and registrations of each expired lease (`O(n)`).
/// The event log grows with every write until [`MemoryControlPlane::compact`]
/// is called. This is test infrastructure, not tuned for large catalogs.
///
/// # Example
///
/// ```
/// use knotrel_cluster::{ControlPlane, LeaseTtl, MemoryControlPlane};
/// # fn ready<T>(future: impl std::future::Future<Output = T>) -> T {
/// #     let mut future = std::pin::pin!(future);
/// #     match future.as_mut().poll(&mut std::task::Context::from_waker(std::task::Waker::noop())) {
/// #         std::task::Poll::Ready(value) => value,
/// #         std::task::Poll::Pending => unreachable!("in-memory operations complete at once"),
/// #     }
/// # }
///
/// let plane = MemoryControlPlane::new();
/// let node = plane.connect();
/// let grant = ready(node.grant_lease(LeaseTtl::from_secs(10)?))?;
/// plane.advance(std::time::Duration::from_secs(10));
/// // The lease expired by the control plane's clock.
/// assert!(ready(node.keep_alive(grant.lease)).is_err());
/// # Ok::<(), knotrel_cluster::ControlPlaneError>(())
/// ```
#[derive(Clone, Debug)]
pub struct MemoryControlPlane {
    shared: Arc<Shared>,
}

#[derive(Debug)]
struct Shared {
    clock: ManualClock,
    cluster: EtcdClusterId,
    state: Mutex<State>,
}

/// The identifier of the next in-memory control plane: each plane is
/// another cluster, as a rebuilt etcd is.
static NEXT_CLUSTER: AtomicU64 = AtomicU64::new(1);

impl Default for MemoryControlPlane {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryControlPlane {
    /// An empty control plane with its own clock at 0 ms.
    #[must_use]
    pub fn new() -> Self {
        Self::with_clock(ManualClock::new())
    }

    /// An empty control plane that decides lease expiry with `clock`.
    ///
    /// When the environment variable `KNOTREL_TEST_CONTROL_PLANE_LAYOUT`
    /// is `2`, the plane stores its state in layout 2 (per-node write
    /// isolation with signed handover receipts, ADRs 0037 and 0045, the
    /// model of the #409 gate) and serves the logical control plane a
    /// layout-2 reader derives. Callers see the same contract; the test
    /// suites run once per layout. Any other value, or none, keeps the
    /// shared layout.
    #[must_use]
    pub fn with_clock(clock: ManualClock) -> Self {
        let per_node = std::env::var("KNOTREL_TEST_CONTROL_PLANE_LAYOUT").is_ok_and(|v| v == "2");
        Self::with_layout(clock, per_node)
    }

    /// An empty control plane on layout 2, which replicated graphs need.
    #[must_use]
    pub fn with_layout2() -> Self {
        Self::with_layout(ManualClock::new(), true)
    }

    /// An empty control plane on the shared layout or, with `per_node`, on
    /// layout 2.
    fn with_layout(clock: ManualClock, per_node: bool) -> Self {
        let cluster = EtcdClusterId::new(NEXT_CLUSTER.fetch_add(1, Ordering::Relaxed))
            .expect("the counter starts at 1");
        let state = State {
            per_node: per_node.then(|| Box::new(Plane::new(cluster.get()))),
            ..State::default()
        };
        Self {
            shared: Arc::new(Shared {
                clock,
                cluster,
                state: Mutex::new(state),
            }),
        }
    }

    /// An empty control plane on layout 2, whatever the environment says.
    #[cfg(test)]
    pub(crate) fn per_node(clock: ManualClock) -> Self {
        Self::with_layout(clock, true)
    }

    /// The control plane's clock.
    #[must_use]
    pub fn clock(&self) -> ManualClock {
        self.shared.clock.clone()
    }

    /// A new connection, as one simulated node would hold. It starts
    /// reachable and without faults, and uses no authentication.
    #[must_use]
    pub fn connect(&self) -> MemoryClient {
        self.connect_with_auth(&EtcdAuth::none())
    }

    /// A new connection that authenticates as `auth` says (its mode, and
    /// whether a transition node already authenticated once; the password
    /// is not used), simulating etcd's authentication
    /// ([ADR 0035](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0035-per-node-etcd-authentication.md)):
    ///
    /// - while authentication is on ([`Self::set_auth_enabled`]), a
    ///   connection without authentication is refused;
    /// - [`ControlPlane::probe_auth`] observes it like the etcd probe, and
    ///   the rollback record set by [`Self::set_rollback_record`];
    /// - after a probe answers [`AuthProbe::Disabled`], every other
    ///   operation on this connection fails with
    ///   [`ControlPlaneError::Unavailable`] and changes nothing, and open
    ///   watches fail the same way, until a probe finds authentication on.
    ///
    /// ```
    /// use knotrel_cluster::{
    ///     AuthProbe, ControlPlane, EtcdAuth, LeaseTtl, MemoryControlPlane,
    /// };
    /// # fn ready<T>(future: impl std::future::Future<Output = T>) -> T {
    /// #     let mut future = std::pin::pin!(future);
    /// #     match future.as_mut().poll(&mut std::task::Context::from_waker(std::task::Waker::noop())) {
    /// #         std::task::Poll::Ready(value) => value,
    /// #         std::task::Poll::Pending => unreachable!("in-memory operations complete at once"),
    /// #     }
    /// # }
    ///
    /// let plane = MemoryControlPlane::new();
    /// plane.set_auth_enabled(true);
    /// let node = plane.connect_with_auth(&EtcdAuth::password("n1", "/unused"));
    /// assert_eq!(ready(node.probe_auth())?, AuthProbe::Enabled { rollback: false });
    /// // Turned off without a rollback record: the node writes nothing.
    /// plane.set_auth_enabled(false);
    /// assert_eq!(ready(node.probe_auth())?, AuthProbe::Disabled);
    /// assert!(ready(node.grant_lease(LeaseTtl::from_secs(10)?)).is_err());
    /// # Ok::<(), knotrel_cluster::ControlPlaneError>(())
    /// ```
    #[must_use]
    pub fn connect_with_auth(&self, auth: &EtcdAuth) -> MemoryClient {
        MemoryClient {
            shared: Arc::clone(&self.shared),
            link: Arc::new(Link {
                reachable: AtomicBool::new(true),
                faults: Mutex::new(VecDeque::new()),
                auth: Mutex::new(AuthGuard::new(auth.mode(), auth.seen_enabled())),
            }),
        }
    }

    /// Turns the simulated etcd authentication on or off (`etcdctl auth
    /// enable` and `auth disable`). Off by default.
    pub fn set_auth_enabled(&self, enabled: bool) {
        lock(&self.shared.state).auth_enabled = enabled;
    }

    /// Writes (`true`) or deletes (`false`) the rollback record, as root
    /// would (`<prefix>admin/etcd-auth` = `rollback`).
    pub fn set_rollback_record(&self, rollback: bool) {
        lock(&self.shared.state).rollback_record = rollback;
    }

    /// Moves the clock forward by `by`, then expires the leases that are due,
    /// and returns how many expired.
    pub fn advance(&self, by: Duration) -> usize {
        self.shared.clock.advance(by);
        self.expire_leases()
    }

    /// Expires the leases due at the clock's current time, each removing its
    /// registrations and claims in one revision, and returns how many
    /// expired.
    pub fn expire_leases(&self) -> usize {
        let now = self.shared.clock.now_ms();
        let mut state = lock(&self.shared.state);
        let expired = state.expire(now);
        state.wake();
        expired
    }

    /// Discards watch history up to and including `through` (clamped to the
    /// current revision). A watch that would need it fails with
    /// [`ControlPlaneError::Compacted`].
    pub fn compact(&self, through: Revision) {
        let mut state = lock(&self.shared.state);
        let through = through.get().min(state.revision);
        if through > state.compacted {
            state.compacted = through;
            state
                .events
                .retain(|(_, event)| event.revision.get() > through);
            state.wake();
        }
    }
}

#[derive(Debug)]
struct Link {
    reachable: AtomicBool,
    faults: Mutex<VecDeque<Fault>>,
    auth: Mutex<AuthGuard>,
}

/// The refusal of a fenced connection.
const FENCED: &str = "etcd authentication was turned off without a rollback record";

/// One node's connection to a [`MemoryControlPlane`]; it implements
/// [`ControlPlane`].
///
/// Clones share the connection, its reachability and its faults.
#[derive(Clone, Debug)]
pub struct MemoryClient {
    shared: Arc<Shared>,
    link: Arc<Link>,
}

impl MemoryClient {
    /// Cuts this connection off (`false`) or restores it (`true`). While cut
    /// off, every operation fails with [`ControlPlaneError::Unavailable`]
    /// and changes nothing, and open watches fail the same way. Time keeps
    /// moving, so the node's lease can expire meanwhile.
    pub fn set_reachable(&self, reachable: bool) {
        self.link.reachable.store(reachable, Ordering::SeqCst);
        if !reachable {
            lock(&self.shared.state).wake();
        }
    }

    /// Queues `fault` for the next operation on this connection (reads
    /// included). Faults apply in the order they were queued, one per
    /// operation.
    pub fn inject(&self, fault: Fault) {
        lock(&self.link.faults).push_back(fault);
    }

    /// The number of faults still queued.
    #[must_use]
    pub fn pending_faults(&self) -> usize {
        lock(&self.link.faults).len()
    }

    /// Runs `operation` as one transaction, applying this connection's
    /// reachability and the next queued fault.
    fn run<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut State, u64) -> ControlPlaneResult<T>,
    ) -> BoxFuture<'static, ControlPlaneResult<T>> {
        let result = self.execute(operation);
        Box::pin(std::future::ready(result))
    }

    fn execute<T>(
        &self,
        operation: impl FnOnce(&mut State, u64) -> ControlPlaneResult<T>,
    ) -> ControlPlaneResult<T> {
        if !self.link.reachable.load(Ordering::SeqCst) {
            return Err(ControlPlaneError::Unavailable(
                "connection cut off".to_owned(),
            ));
        }
        let fault = lock(&self.link.faults).pop_front();
        if fault == Some(Fault::Unavailable) {
            return Err(ControlPlaneError::Unavailable("injected fault".to_owned()));
        }
        let now = self.shared.clock.now_ms();
        let result = {
            let mut state = lock(&self.shared.state);
            self.admit(&state)?;
            state.expire(now);
            let result = operation(&mut state, now);
            state.wake();
            result
        };
        match fault {
            Some(Fault::LostAnswer) => Err(ControlPlaneError::OutcomeUnknown(
                "injected fault: answer lost".to_owned(),
            )),
            _ => result,
        }
    }
}

impl MemoryClient {
    /// Applies the simulated authentication to an operation, as etcd and
    /// the etcd client would: a fenced connection sends nothing; with
    /// authentication on, a connection without it is refused, and one
    /// that worked without a token authenticates first; with it off, a
    /// connection that never authenticated learns it from its
    /// authentication ("authentication is not enabled"). A token is never
    /// checked once issued: etcd ignores tokens when authentication is off.
    fn admit(&self, state: &State) -> ControlPlaneResult<()> {
        let mut guard = lock(&self.link.auth);
        if guard.fenced() {
            return Err(ControlPlaneError::Unavailable(FENCED.to_owned()));
        }
        if guard.mode() == EtcdAuthMode::None {
            return if state.auth_enabled {
                Err(ControlPlaneError::Unavailable(
                    "etcdserver: user name is empty".to_owned(),
                ))
            } else {
                Ok(())
            };
        }
        match (state.auth_enabled, guard.phase()) {
            (true, Phase::On) | (false, Phase::On | Phase::Migrating | Phase::RolledBack) => {}
            (true, _) => {
                guard.observe_enabled(None);
            }
            (false, _) => {
                guard.observe_disabled();
                if guard.fenced() {
                    return Err(ControlPlaneError::Unavailable(FENCED.to_owned()));
                }
            }
        }
        Ok(())
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Debug)]
struct LeaseEntry {
    ttl: LeaseTtl,
    expires_at_ms: u64,
}

#[derive(Debug)]
struct MigrationSlot {
    record: Versioned<MigrationRecord>,
    token: TransferToken,
}

/// The store. Invariants, kept by every transaction below:
/// - every claim and registration names a lease in `leases`;
/// - a claim's graph is in `graphs`, and the catalog epoch equals the epoch
///   of the newest claim (a claim's epoch equals the catalog epoch while it
///   exists, because only a claim changes the epoch and a claim requires
///   none to remain);
/// - `tenants[t].graphs` is the number of entries of tenant `t`;
/// - every reservation names a `Loading` entry or the graph of a pending
///   move request to its node, and no list is empty;
/// - `events` is in revision order, and holds every event after
///   `compacted`.
#[derive(Debug, Default)]
struct State {
    revision: u64,
    compacted: u64,
    next_lease: u64,
    next_event: u64,
    leases: BTreeMap<LeaseId, LeaseEntry>,
    nodes: BTreeMap<ClusterNodeId, Versioned<NodeRegistration>>,
    /// The revision that created each registration in `nodes`, as etcd's
    /// `create_revision` ([`ControlPlane::nodes_with_creation`]).
    node_created: BTreeMap<ClusterNodeId, Revision>,
    graphs: BTreeMap<GraphId, Versioned<CatalogEntry>>,
    tenants: HashMap<TenantId, TenantState>,
    reservations: BTreeMap<ClusterNodeId, Vec<Reservation>>,
    claims: BTreeMap<GraphId, Versioned<Claim>>,
    migrations: BTreeMap<GraphId, MigrationSlot>,
    moves: BTreeMap<GraphId, Versioned<MoveRequest>>,
    drains: BTreeMap<ClusterNodeId, Versioned<Drain>>,
    /// Watch history: (sequence number, event).
    events: Vec<(u64, WatchEvent)>,
    wakers: Vec<Waker>,
    /// Simulated etcd authentication ([`MemoryControlPlane::set_auth_enabled`]).
    auth_enabled: bool,
    /// Whether root wrote the rollback record.
    rollback_record: bool,
    /// The layout-2 store, when the plane runs on layout 2; the fields
    /// above then mirror the logical state its reader derives.
    per_node: Option<Box<Plane>>,
}

/// Who writes a transition on layout 2 (ADR 0037 decision 3).
enum Who {
    /// This node.
    Node(ClusterNodeId),
    /// The node of the graph's current record.
    Holder(GraphId),
    /// The destination of the graph's move request.
    MoveDestination(GraphId),
    /// The source of the graph's migration.
    MigrationSource(GraphId),
    /// This node, adopting with an operator record.
    Adopter(ClusterNodeId),
    /// This node, promoted by an operator record.
    Promoted {
        node: ClusterNodeId,
        accept_data_loss: bool,
    },
}

/// The view a rule reads: the shared state or a layout-2 logical view.
enum AnyView<'s, 'r, 'a> {
    Shared(&'s State),
    PerNode(&'s layout2::reader::LogicalView<'r, 'a>),
}

macro_rules! delegate {
    ($self:ident, $view:ident => $call:expr) => {
        match $self {
            AnyView::Shared($view) => $call,
            AnyView::PerNode($view) => $call,
        }
    };
}

impl View for AnyView<'_, '_, '_> {
    fn entry(&self, graph: &GraphId) -> Option<&Versioned<CatalogEntry>> {
        delegate!(self, view => view.entry(graph))
    }

    fn claim(&self, graph: &GraphId) -> Option<&Versioned<Claim>> {
        delegate!(self, view => view.claim(graph))
    }

    fn migration(&self, graph: &GraphId) -> Option<&Versioned<MigrationRecord>> {
        delegate!(self, view => view.migration(graph))
    }

    fn token(&self, graph: &GraphId) -> Option<&TransferToken> {
        delegate!(self, view => view.token(graph))
    }

    fn node(&self, node: &ClusterNodeId) -> Option<&Versioned<NodeRegistration>> {
        delegate!(self, view => View::node(*view, node))
    }

    fn tenant(&self, tenant: &TenantId) -> Option<&TenantState> {
        delegate!(self, view => view.tenant(tenant))
    }

    fn reservations(&self, node: &ClusterNodeId) -> &[Reservation] {
        delegate!(self, view => View::reservations(*view, node))
    }

    fn move_request(&self, graph: &GraphId) -> Option<&Versioned<MoveRequest>> {
        delegate!(self, view => view.move_request(graph))
    }

    fn drain(&self, node: &ClusterNodeId) -> Option<&Versioned<Drain>> {
        delegate!(self, view => view.drain(node))
    }

    fn lease_alive(&self, lease: LeaseId) -> bool {
        delegate!(self, view => view.lease_alive(lease))
    }
}

impl State {
    fn bump(&mut self) -> Revision {
        self.revision += 1;
        Revision::new(self.revision)
    }

    fn emit(&mut self, revision: Revision, change: Change) {
        self.next_event += 1;
        self.events
            .push((self.next_event, WatchEvent { revision, change }));
    }

    fn wake(&mut self) {
        for waker in self.wakers.drain(..) {
            waker.wake();
        }
    }

    /// Expires every lease due at `now`, in lease order, one revision each.
    fn expire(&mut self, now: u64) -> usize {
        if let Some(plane) = self.per_node.as_mut() {
            let mut count = 0;
            for (lease, entry) in &self.leases {
                if now >= entry.expires_at_ms && plane.kv.lease_alive(*lease) {
                    count += 1;
                }
            }
            plane.kv.expire(now);
            self.leases.retain(|_, entry| now < entry.expires_at_ms);
            self.sync();
            return count;
        }
        let due: Vec<LeaseId> = self
            .leases
            .iter()
            .filter(|(_, entry)| now >= entry.expires_at_ms)
            .map(|(lease, _)| *lease)
            .collect();
        for lease in &due {
            self.end_lease(*lease);
        }
        due.len()
    }

    /// Removes `lease` and every registration and claim bound to it. Uses a
    /// new revision only if something bound to it is removed.
    fn end_lease(&mut self, lease: LeaseId) {
        if let Some(plane) = self.per_node.as_mut() {
            // The in-memory contract revokes without authorization, as root.
            plane.kv.end_lease(lease);
            self.leases.remove(&lease);
            self.sync();
            return;
        }
        if self.leases.remove(&lease).is_none() {
            return;
        }
        let claims: Vec<GraphId> = self
            .claims
            .iter()
            .filter(|(_, claim)| claim.value.lease == lease)
            .map(|(graph, _)| graph.clone())
            .collect();
        let nodes: Vec<ClusterNodeId> = self
            .nodes
            .iter()
            .filter(|(_, registration)| registration.value.lease == lease)
            .map(|(node, _)| node.clone())
            .collect();
        if claims.is_empty() && nodes.is_empty() {
            return;
        }
        let revision = self.bump();
        for graph in claims {
            self.claims.remove(&graph);
            self.emit(revision, Change::ClaimRemoved(graph));
        }
        for node in nodes {
            self.nodes.remove(&node);
            self.node_created.remove(&node);
            self.emit(revision, Change::NodeRemoved(node));
        }
    }

    // ----- Leases and membership ----------------------------------------

    fn grant_lease(&mut self, ttl: LeaseTtl, now: u64) -> LeaseGrant {
        self.next_lease += 1;
        let lease = LeaseId::new(self.next_lease);
        if let Some(plane) = self.per_node.as_mut() {
            let granted = plane.kv.grant(ttl.as_secs().saturating_mul(1000), now);
            debug_assert_eq!(granted, lease, "both layouts number leases alike");
        }
        self.leases.insert(
            lease,
            LeaseEntry {
                ttl,
                expires_at_ms: now.saturating_add(ttl.as_secs().saturating_mul(1000)),
            },
        );
        LeaseGrant { lease, ttl }
    }

    fn keep_alive(&mut self, lease: LeaseId, now: u64) -> ControlPlaneResult<LeaseTtl> {
        let Some(entry) = self.leases.get_mut(&lease) else {
            return Err(ControlPlaneError::Conflict(Conflict::LeaseNotFound {
                lease,
            }));
        };
        entry.expires_at_ms = now.saturating_add(entry.ttl.as_secs().saturating_mul(1000));
        if let Some(plane) = self.per_node.as_mut() {
            plane.kv.keep_alive(lease, now);
        }
        Ok(entry.ttl)
    }

    /// One page of the entries of `tenant`, or of every tenant.
    fn list_graphs(
        &self,
        tenant: Option<&TenantId>,
        after: Option<&GraphId>,
        limit: usize,
    ) -> GraphPage {
        let limit = limit.clamp(1, 1000);
        let mut entries: Vec<Versioned<CatalogEntry>> = self
            .graphs
            .iter()
            .filter(|(graph, _)| after.is_none_or(|after| *graph > after))
            .filter(|(_, entry)| tenant.is_none_or(|tenant| entry.value.tenant == *tenant))
            .take(limit + 1)
            .map(|(_, entry)| entry.clone())
            .collect();
        let next_after = if entries.len() > limit {
            entries.truncate(limit);
            entries.last().map(|entry| entry.value.graph.clone())
        } else {
            None
        };
        GraphPage {
            entries,
            next_after,
        }
    }

    /// Runs `rule` against the store and applies its plan at a new revision.
    fn transact<T: Send + 'static>(
        &mut self,
        who: Who,
        graphs: &[GraphId],
        rule: impl FnOnce(&AnyView<'_, '_, '_>) -> ControlPlaneResult<rules::Plan<T>>,
    ) -> ControlPlaneResult<T> {
        if self.per_node.is_some() {
            return self.transact_per_node(who, graphs, rule);
        }
        let plan = rule(&AnyView::Shared(self))?;
        if plan.writes.is_empty() {
            return Ok(plan.finish(Revision::new(self.revision)));
        }
        let revision = self.bump();
        for write in plan.writes.clone() {
            self.apply(revision, write);
        }
        Ok(plan.finish(revision))
    }

    /// [`Self::transact`] on layout 2: the rule reads a layout-2 logical
    /// view, and its plan is applied as transactions by the designated
    /// writer; then the mirrored logical state and its events follow.
    fn transact_per_node<T: Send + 'static>(
        &mut self,
        who: Who,
        graphs: &[GraphId],
        rule: impl FnOnce(&AnyView<'_, '_, '_>) -> ControlPlaneResult<rules::Plan<T>>,
    ) -> ControlPlaneResult<T> {
        let mut scope = Scope {
            graphs: graphs.to_vec(),
            tenants: self.tenants.keys().cloned().collect(),
            nodes: self.nodes.keys().cloned().collect(),
        };
        for t in self.tenants.values() {
            scope
                .graphs
                .extend(t.creations.iter().map(|entry| entry.graph.clone()));
        }
        let plane = self.per_node.as_mut().expect("on layout 2");
        let (writer, adoption) = {
            let reader = plane.reader();
            match who {
                Who::Node(node) => (Some(node), Adoption::No),
                Who::Adopter(node) => (Some(node), Adoption::Combined),
                Who::Promoted {
                    node,
                    accept_data_loss,
                } => (Some(node), Adoption::Promoted { accept_data_loss }),
                Who::Holder(graph) => (
                    reader
                        .current(&graph)
                        .holder()
                        .map(|(node, _)| node.clone()),
                    Adoption::No,
                ),
                Who::MoveDestination(graph) => (
                    reader
                        .move_request(&graph)
                        .map(|shown| shown.request.value.destination),
                    Adoption::No,
                ),
                Who::MigrationSource(graph) => (
                    reader.migration(&graph).map(|shown| shown.source),
                    Adoption::No,
                ),
            }
        };
        let Some(writer) = writer else {
            // Nobody may write: the rule must find nothing to do.
            let reader = plane.reader();
            let view = layout2::reader::LogicalView::new(
                &reader,
                &scope.graphs,
                &scope.tenants,
                &scope.nodes,
            );
            let plan = rule(&AnyView::PerNode(&view))?;
            if !plan.writes.is_empty() {
                return Err(ControlPlaneError::Invalid(
                    "layout 2 role gap: a write without a designated writer".to_owned(),
                ));
            }
            return Ok(plan.finish(Revision::new(plane.kv.revision())));
        };
        plane.provision(&writer);
        let prepared = per_node::prepare(plane, &writer, adoption, &scope, |view| {
            rule(&AnyView::PerNode(view))
        });
        let result = prepared.and_then(|prepared| per_node::submit(plane, prepared));
        self.sync();
        result.map(|(_, value)| value)
    }

    /// Replica sets exist only on layout 2 (ADR 0056 decision 8).
    fn needs_layout2(&self) -> ControlPlaneResult<()> {
        match self.per_node {
            Some(_) => Ok(()),
            None => Err(ControlPlaneError::Conflict(
                Conflict::ReplicationUnsupported,
            )),
        }
    }

    /// The claim a claim transaction just wrote: on layout 2 its epoch may
    /// exceed the rule's (ADR 0045 decision 5).
    fn claimed(&self, graph: &GraphId) -> ControlPlaneResult<Versioned<Claim>> {
        self.claims
            .get(graph)
            .cloned()
            .ok_or(ControlPlaneError::Conflict(Conflict::ClaimNotHeld))
    }

    /// Mirrors the logical state of layout 2 into the shared fields, and
    /// emits the changes as events at the current revision. Graph changes
    /// come first, then claims, migrations and registrations, the order in
    /// which the shared layout's rules write them. Called on layout 2 only.
    fn sync(&mut self) {
        let plane = self.per_node.as_ref().expect("on layout 2");
        let revision = plane.kv.revision();
        if revision == self.revision {
            return;
        }
        self.revision = revision;
        let logical = layout2::materialize(plane);
        // A registration's creation revision is its key's, as in etcd.
        let node_created: BTreeMap<ClusterNodeId, Revision> = logical
            .nodes
            .keys()
            .filter_map(|x| {
                plane
                    .kv
                    .get(&layout2::values::node_key(x))
                    .map(|entry| (x.clone(), Revision::new(entry.create_rev)))
            })
            .collect();
        let revision = Revision::new(revision);
        let mut changes = Vec::new();
        diff(
            &self.graphs,
            &logical.graphs,
            &mut changes,
            Change::Graph,
            Change::GraphRemoved,
        );
        diff(
            &self.claims,
            &logical.claims,
            &mut changes,
            Change::Claim,
            Change::ClaimRemoved,
        );
        let old_migrations: BTreeMap<GraphId, Versioned<MigrationRecord>> = self
            .migrations
            .iter()
            .map(|(graph, slot)| (graph.clone(), slot.record.clone()))
            .collect();
        let new_migrations: BTreeMap<GraphId, Versioned<MigrationRecord>> = logical
            .migrations
            .iter()
            .map(|(graph, (record, _))| (graph.clone(), record.clone()))
            .collect();
        diff(
            &old_migrations,
            &new_migrations,
            &mut changes,
            Change::Migration,
            Change::MigrationRemoved,
        );
        diff(
            &self.nodes,
            &logical.nodes,
            &mut changes,
            Change::Node,
            Change::NodeRemoved,
        );
        for change in changes {
            self.emit(revision, change);
        }
        self.graphs = logical.graphs;
        self.claims = logical.claims;
        self.migrations = logical
            .migrations
            .into_iter()
            .map(|(graph, (record, token))| (graph, MigrationSlot { record, token }))
            .collect();
        self.nodes = logical.nodes;
        self.node_created = node_created;
        self.drains = logical.drains;
        self.moves = logical.moves;
        self.tenants = logical.tenants;
        self.reservations = logical.reservations;
    }

    fn apply(&mut self, revision: Revision, write: Write) {
        match write {
            Write::PutEntry(entry) => {
                let versioned = Versioned {
                    value: entry,
                    revision,
                };
                self.graphs
                    .insert(versioned.value.graph.clone(), versioned.clone());
                self.emit(revision, Change::Graph(versioned));
            }
            Write::DeleteEntry(graph) => {
                self.graphs.remove(&graph);
                self.emit(revision, Change::GraphRemoved(graph));
            }
            Write::PutClaim(claim) => {
                let versioned = Versioned {
                    value: claim,
                    revision,
                };
                self.claims
                    .insert(versioned.value.graph.clone(), versioned.clone());
                self.emit(revision, Change::Claim(versioned));
            }
            Write::DeleteClaim(graph) => {
                self.claims.remove(&graph);
                self.emit(revision, Change::ClaimRemoved(graph));
            }
            Write::PutMigration(record, token) => {
                let versioned = Versioned {
                    value: record,
                    revision,
                };
                let graph = versioned.value.graph.clone();
                // A new record comes with its token; a changed one keeps it.
                match token {
                    Some(token) => {
                        let record = versioned.clone();
                        self.migrations
                            .insert(graph, MigrationSlot { record, token });
                    }
                    None => {
                        self.migrations
                            .get_mut(&graph)
                            .expect("a changed migration record exists")
                            .record = versioned.clone();
                    }
                }
                self.emit(revision, Change::Migration(versioned));
            }
            Write::DeleteMigration(graph) => {
                self.migrations.remove(&graph);
                self.emit(revision, Change::MigrationRemoved(graph));
            }
            Write::PutTenant(tenant, state) => {
                self.tenants.insert(tenant, state);
            }
            Write::PutReservations(node, reservations) => {
                if reservations.is_empty() {
                    self.reservations.remove(&node);
                } else {
                    self.reservations.insert(node, reservations);
                }
            }
            Write::PutMove(request) => {
                let versioned = Versioned {
                    value: request,
                    revision,
                };
                self.moves.insert(versioned.value.graph.clone(), versioned);
            }
            Write::DeleteMove(graph) => {
                self.moves.remove(&graph);
            }
            Write::PutDrain(drain) => {
                let versioned = Versioned {
                    value: drain,
                    revision,
                };
                self.drains.insert(versioned.value.node.clone(), versioned);
            }
            Write::DeleteDrain(node) => {
                self.drains.remove(&node);
            }
            Write::PutNode(registration) => {
                let versioned = Versioned {
                    value: registration,
                    revision,
                };
                self.nodes
                    .insert(versioned.value.node.clone(), versioned.clone());
                // An update keeps the creation revision, as in etcd.
                self.node_created
                    .entry(versioned.value.node.clone())
                    .or_insert(revision);
                self.emit(revision, Change::Node(versioned));
            }
        }
    }
}

/// Appends the changes from `old` to `new`: a put for every new or
/// changed value, a removal for every value gone.
pub(crate) fn diff<K: Ord + Clone, V: PartialEq + Clone>(
    old: &BTreeMap<K, V>,
    new: &BTreeMap<K, V>,
    changes: &mut Vec<Change>,
    put: impl Fn(V) -> Change,
    removed: impl Fn(K) -> Change,
) {
    for (key, value) in new {
        if old.get(key) != Some(value) {
            changes.push(put(value.clone()));
        }
    }
    for key in old.keys() {
        if !new.contains_key(key) {
            changes.push(removed(key.clone()));
        }
    }
}

impl View for State {
    fn entry(&self, graph: &GraphId) -> Option<&Versioned<CatalogEntry>> {
        self.graphs.get(graph)
    }

    fn claim(&self, graph: &GraphId) -> Option<&Versioned<Claim>> {
        self.claims.get(graph)
    }

    fn migration(&self, graph: &GraphId) -> Option<&Versioned<MigrationRecord>> {
        self.migrations.get(graph).map(|slot| &slot.record)
    }

    fn token(&self, graph: &GraphId) -> Option<&TransferToken> {
        self.migrations.get(graph).map(|slot| &slot.token)
    }

    fn node(&self, node: &ClusterNodeId) -> Option<&Versioned<NodeRegistration>> {
        self.nodes.get(node)
    }

    fn tenant(&self, tenant: &TenantId) -> Option<&TenantState> {
        self.tenants.get(tenant)
    }

    fn reservations(&self, node: &ClusterNodeId) -> &[Reservation] {
        self.reservations.get(node).map_or(&[], Vec::as_slice)
    }

    fn move_request(&self, graph: &GraphId) -> Option<&Versioned<MoveRequest>> {
        self.moves.get(graph)
    }

    fn drain(&self, node: &ClusterNodeId) -> Option<&Versioned<Drain>> {
        self.drains.get(node)
    }

    fn lease_alive(&self, lease: LeaseId) -> bool {
        self.leases.contains_key(&lease)
    }
}

impl ControlPlane for MemoryClient {
    fn current_revision(&self) -> BoxFuture<'_, ControlPlaneResult<Revision>> {
        self.run(|state, _| Ok(Revision::new(state.revision)))
    }

    fn cluster_id(&self) -> BoxFuture<'_, ControlPlaneResult<EtcdClusterId>> {
        let cluster = self.shared.cluster;
        self.run(move |_, _| Ok(cluster))
    }

    /// The probe passes the fence. Reachability and an
    /// [`Fault::Unavailable`] apply to it like to any operation.
    fn probe_auth(&self) -> BoxFuture<'_, ControlPlaneResult<AuthProbe>> {
        let result = (|| {
            let none = lock(&self.link.auth).mode() == EtcdAuthMode::None;
            if none && !self.link.reachable.load(Ordering::SeqCst) {
                // As the real client: a node without authentication probes
                // with one request, which gets no answer.
                return Err(ControlPlaneError::Unavailable(
                    "connection cut off".to_owned(),
                ));
            }
            if none {
                return if lock(&self.shared.state).auth_enabled {
                    Err(ControlPlaneError::Invalid(
                        "etcd has authentication on and answers a request without credentials \
                         with \"user name is empty\""
                            .to_owned(),
                    ))
                } else {
                    Ok(AuthProbe::NotUsed)
                };
            }
            if !self.link.reachable.load(Ordering::SeqCst) {
                return Err(ControlPlaneError::Unavailable(
                    "connection cut off".to_owned(),
                ));
            }
            if lock(&self.link.faults).front() == Some(&Fault::Unavailable) {
                lock(&self.link.faults).pop_front();
                return Err(ControlPlaneError::Unavailable("injected fault".to_owned()));
            }
            let mut state = lock(&self.shared.state);
            let mut guard = lock(&self.link.auth);
            let outcome = if state.auth_enabled {
                guard.observe_enabled(Some(state.rollback_record))
            } else {
                guard.observe_disabled()
            };
            // Open watches of a fenced connection fail at once.
            state.wake();
            Ok(outcome)
        })();
        Box::pin(std::future::ready(result))
    }

    fn grant_lease(&self, ttl: LeaseTtl) -> BoxFuture<'_, ControlPlaneResult<LeaseGrant>> {
        self.run(move |state, now| Ok(state.grant_lease(ttl, now)))
    }

    fn keep_alive(&self, lease: LeaseId) -> BoxFuture<'_, ControlPlaneResult<LeaseTtl>> {
        self.run(move |state, now| state.keep_alive(lease, now))
    }

    fn revoke_lease(&self, lease: LeaseId) -> BoxFuture<'_, ControlPlaneResult<()>> {
        self.run(move |state, _| {
            state.end_lease(lease);
            Ok(())
        })
    }

    fn register_node(
        &self,
        registration: NodeRegistration,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<NodeRegistration>>> {
        self.run(move |state, _| {
            let who = Who::Node(registration.node.clone());
            state.transact(who, &[], |view| rules::register_node(view, registration))
        })
    }

    fn node(
        &self,
        node: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<NodeRegistration>>>> {
        self.run(move |state, _| Ok(state.nodes.get(&node).cloned()))
    }

    fn nodes(&self) -> BoxFuture<'_, ControlPlaneResult<Vec<Versioned<NodeRegistration>>>> {
        self.run(|state, _| Ok(state.nodes.values().cloned().collect()))
    }

    fn nodes_with_creation(
        &self,
    ) -> BoxFuture<'_, ControlPlaneResult<Vec<crate::plane::CreatedRegistration>>> {
        self.run(|state, _| {
            Ok(state
                .nodes
                .values()
                .map(|registration| {
                    let created = state.node_created.get(&registration.value.node).copied();
                    (registration.clone(), created)
                })
                .collect())
        })
    }

    fn create_graph(&self, request: NewGraph) -> BoxFuture<'_, ControlPlaneResult<CreateOutcome>> {
        self.run(move |state, _| {
            if request.replica_set.is_some() {
                state.needs_layout2()?;
            }
            let who = Who::Node(request.owner.clone());
            let graphs = [request.graph.clone()];
            state.transact(who, &graphs, |view| rules::create_graph(view, request))
        })
    }

    fn activate_graph(
        &self,
        graph: GraphId,
        owner: ClusterNodeId,
        epoch: Epoch,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<CatalogEntry>>> {
        self.run(move |state, _| {
            state.transact(
                Who::Node(owner.clone()),
                std::slice::from_ref(&graph),
                |view| rules::activate_graph(view, &graph, &owner, epoch),
            )
        })
    }

    fn update_record(
        &self,
        graph: GraphId,
        expected: Revision,
        record: String,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<CatalogEntry>>> {
        self.run(move |state, _| {
            state.transact(
                Who::Holder(graph.clone()),
                std::slice::from_ref(&graph),
                |view| rules::update_record(view, &graph, expected, record),
            )
        })
    }

    fn mark_deleting(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<CatalogEntry>>> {
        self.run(move |state, _| {
            state.transact(
                Who::Holder(graph.clone()),
                std::slice::from_ref(&graph),
                |view| rules::mark_deleting(view, &graph, expected),
            )
        })
    }

    fn remove_graph(
        &self,
        graph: GraphId,
        expected: Revision,
        by: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<()>> {
        self.run(move |state, _| {
            state.transact(
                Who::Holder(graph.clone()),
                std::slice::from_ref(&graph),
                |view| rules::remove_graph(view, &graph, expected, &by),
            )
        })
    }

    fn graph(
        &self,
        graph: GraphId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<CatalogEntry>>>> {
        self.run(move |state, _| Ok(state.graphs.get(&graph).cloned()))
    }

    fn list_graphs(
        &self,
        tenant: TenantId,
        after: Option<GraphId>,
        limit: usize,
    ) -> BoxFuture<'_, ControlPlaneResult<GraphPage>> {
        self.run(move |state, _| Ok(state.list_graphs(Some(&tenant), after.as_ref(), limit)))
    }

    fn all_graphs(
        &self,
        after: Option<GraphId>,
        limit: usize,
    ) -> BoxFuture<'_, ControlPlaneResult<GraphPage>> {
        self.run(move |state, _| Ok(state.list_graphs(None, after.as_ref(), limit)))
    }

    fn reservations(
        &self,
        node: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<Vec<Reservation>>> {
        self.run(move |state, _| Ok(View::reservations(state, &node).to_vec()))
    }

    fn mark_drain(&self, drain: Drain) -> BoxFuture<'_, ControlPlaneResult<Versioned<Drain>>> {
        self.run(move |state, _| {
            let who = Who::Node(drain.node.clone());
            state.transact(who, &[], |view| rules::mark_drain(view, drain))
        })
    }

    fn drain(
        &self,
        node: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<Drain>>>> {
        self.run(move |state, _| Ok(state.drains.get(&node).cloned()))
    }

    fn drains(&self) -> BoxFuture<'_, ControlPlaneResult<Vec<Versioned<Drain>>>> {
        self.run(|state, _| Ok(state.drains.values().cloned().collect()))
    }

    fn clear_drain(&self, node: ClusterNodeId) -> BoxFuture<'_, ControlPlaneResult<()>> {
        self.run(move |state, _| {
            state.transact(Who::Node(node.clone()), &[], |view| {
                rules::clear_drain(view, &node)
            })
        })
    }

    fn request_move(
        &self,
        request: NewMoveRequest,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MoveRequest>>> {
        self.run(move |state, _| {
            let graphs = [request.graph.clone()];
            let who = Who::Holder(request.graph.clone());
            state.transact(who, &graphs, |view| rules::request_move(view, request))
        })
    }

    fn move_request(
        &self,
        graph: GraphId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<MoveRequest>>>> {
        self.run(move |state, _| Ok(state.moves.get(&graph).cloned()))
    }

    fn move_requests(
        &self,
        destination: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<Vec<Versioned<MoveRequest>>>> {
        self.run(move |state, _| {
            Ok(state
                .moves
                .values()
                .filter(|request| request.value.destination == destination)
                .cloned()
                .collect())
        })
    }

    fn fail_move(
        &self,
        graph: GraphId,
        expected: Revision,
        reason: String,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MoveRequest>>> {
        self.run(move |state, _| {
            state.transact(
                Who::MoveDestination(graph.clone()),
                std::slice::from_ref(&graph),
                |view| rules::fail_move(view, &graph, expected, reason),
            )
        })
    }

    fn remove_move(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<()>> {
        self.run(move |state, _| {
            let who = Who::MoveDestination(graph.clone());
            state.transact(who, std::slice::from_ref(&graph), |view| {
                rules::remove_move(view, &graph, expected)
            })
        })
    }

    fn claim(&self, request: ClaimRequest) -> BoxFuture<'_, ControlPlaneResult<Versioned<Claim>>> {
        self.run(move |state, _| {
            let who = Who::Node(request.node.clone());
            let graph = request.graph.clone();
            state.transact(who, std::slice::from_ref(&graph), |view| {
                rules::claim(view, request, None)
            })?;
            state.claimed(&graph)
        })
    }

    fn adopt(
        &self,
        request: ClaimRequest,
        previous_owner: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<Claim>>> {
        self.run(move |state, _| {
            let who = Who::Adopter(request.node.clone());
            let graph = request.graph.clone();
            state.transact(who, std::slice::from_ref(&graph), |view| {
                rules::claim(view, request, Some(&previous_owner))
            })?;
            state.claimed(&graph)
        })
    }

    fn set_replicas(
        &self,
        change: ReplicaSetChange,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<CatalogEntry>>> {
        self.run(move |state, _| {
            state.needs_layout2()?;
            let who = Who::Node(change.leader.clone());
            let graph = change.graph.clone();
            state.transact(who, std::slice::from_ref(&graph), |view| {
                rules::set_replicas(view, change)
            })
        })
    }

    fn promote(
        &self,
        request: PromotionRequest,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<Claim>>> {
        self.run(move |state, _| {
            state.needs_layout2()?;
            let who = Who::Promoted {
                node: request.claim.node.clone(),
                accept_data_loss: request.accept_data_loss,
            };
            let graph = request.claim.graph.clone();
            state.transact(who, std::slice::from_ref(&graph), |view| {
                rules::promote(view, request)
            })?;
            state.claimed(&graph)
        })
    }

    fn release(
        &self,
        graph: GraphId,
        owner: ClusterNodeId,
        epoch: Epoch,
    ) -> BoxFuture<'_, ControlPlaneResult<()>> {
        self.run(move |state, _| {
            state.transact(
                Who::Node(owner.clone()),
                std::slice::from_ref(&graph),
                |view| rules::release(view, &graph, &owner, epoch),
            )
        })
    }

    fn claim_of(
        &self,
        graph: GraphId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<Claim>>>> {
        self.run(move |state, _| Ok(state.claims.get(&graph).cloned()))
    }

    fn begin_migration(
        &self,
        request: NewMigration,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>> {
        self.run(move |state, _| {
            let who = Who::Node(request.source.clone());
            let graphs = [request.graph.clone()];
            state.transact(who, &graphs, |view| rules::begin_migration(view, request))
        })
    }

    fn enter_cutover(
        &self,
        graph: GraphId,
        expected: Revision,
        position: CutoverPosition,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>> {
        self.run(move |state, _| {
            state.transact(
                Who::MigrationSource(graph.clone()),
                std::slice::from_ref(&graph),
                |view| rules::enter_cutover(view, &graph, expected, position),
            )
        })
    }

    fn commit_migration(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>> {
        self.run(move |state, _| {
            state.transact(
                Who::MigrationSource(graph.clone()),
                std::slice::from_ref(&graph),
                |view| rules::commit_migration(view, &graph, expected),
            )
        })
    }

    fn abort_migration(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>> {
        self.run(move |state, _| {
            state.transact(
                Who::MigrationSource(graph.clone()),
                std::slice::from_ref(&graph),
                |view| rules::abort_migration(view, &graph, expected),
            )
        })
    }

    fn clear_migration(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<()>> {
        self.run(move |state, _| {
            state.transact(
                Who::MigrationSource(graph.clone()),
                std::slice::from_ref(&graph),
                |view| rules::clear_migration(view, &graph, expected),
            )
        })
    }

    fn migration(
        &self,
        graph: GraphId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<MigrationRecord>>>> {
        self.run(move |state, _| Ok(state.migrations.get(&graph).map(|slot| slot.record.clone())))
    }

    fn verify_transfer(
        &self,
        request: TransferRequest,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>> {
        self.run(move |state, _| rules::verify_transfer(&*state, &request))
    }

    fn watch(
        &self,
        scope: WatchScope,
        after: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<Box<dyn Watcher>>> {
        let client = self.clone();
        self.run(move |state, _| {
            if after.get() < state.compacted {
                return Err(ControlPlaneError::Compacted {
                    compact_revision: Revision::new(state.compacted),
                });
            }
            // Start after the last event at or before `after`.
            let cursor = state
                .events
                .iter()
                .take_while(|(_, event)| event.revision <= after)
                .last()
                .map_or_else(
                    || first_sequence(state).saturating_sub(1),
                    |(sequence, _)| *sequence,
                );
            let watcher: Box<dyn Watcher> = Box::new(MemoryWatcher {
                client,
                scope,
                cursor,
            });
            Ok(watcher)
        })
    }
}

/// The sequence number of the oldest retained event, or of the next event
/// if none is retained.
fn first_sequence(state: &State) -> u64 {
    state
        .events
        .first()
        .map_or(state.next_event + 1, |(sequence, _)| *sequence)
}

/// A watch on a [`MemoryControlPlane`].
///
/// Events carry contiguous sequence numbers, so the watch has missed
/// compacted events exactly when the oldest retained event comes after the
/// one following its cursor.
#[derive(Debug)]
struct MemoryWatcher {
    client: MemoryClient,
    scope: WatchScope,
    /// The sequence number of the last event delivered or skipped.
    cursor: u64,
}

impl MemoryWatcher {
    fn poll_event(&mut self, cx: &mut Context<'_>) -> Poll<ControlPlaneResult<WatchEvent>> {
        if !self.client.link.reachable.load(Ordering::SeqCst) {
            return Poll::Ready(Err(ControlPlaneError::Unavailable(
                "connection cut off".to_owned(),
            )));
        }
        if lock(&self.client.link.auth).fenced() {
            return Poll::Ready(Err(ControlPlaneError::Unavailable(FENCED.to_owned())));
        }
        let mut state = lock(&self.client.shared.state);
        if first_sequence(&state) > self.cursor + 1 {
            return Poll::Ready(Err(ControlPlaneError::Compacted {
                compact_revision: Revision::new(state.compacted),
            }));
        }
        // Sequence numbers are contiguous: resume after the cursor without
        // scanning the events already delivered or skipped.
        let start = usize::try_from(self.cursor + 1 - first_sequence(&state)).unwrap_or(usize::MAX);
        for (sequence, event) in state.events.get(start..).unwrap_or_default() {
            self.cursor = *sequence;
            if self.scope.matches(&event.change) {
                return Poll::Ready(Ok(event.clone()));
            }
        }
        state.wakers.push(cx.waker().clone());
        Poll::Pending
    }
}

/// The future of [`MemoryWatcher::next`].
struct NextEvent<'a>(&'a mut MemoryWatcher);

impl Future for NextEvent<'_> {
    type Output = ControlPlaneResult<WatchEvent>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.0.poll_event(cx)
    }
}

impl Watcher for MemoryWatcher {
    fn next(&mut self) -> BoxFuture<'_, ControlPlaneResult<WatchEvent>> {
        Box::pin(NextEvent(self))
    }
}
