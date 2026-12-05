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

use crate::error::{Conflict, ControlPlaneError};
use crate::ids::{ClusterNodeId, Epoch, GraphId, LeaseId, LeaseTtl, Revision, TenantId};
use crate::model::{
    CatalogEntry, Change, Claim, ClaimRequest, CreateOutcome, CreationEntry, CutoverPosition,
    GraphPage, GraphState, LeaseGrant, MAX_CREATION_ENTRIES_PER_TENANT, MAX_RECORD_BYTES,
    MigrationRecord, MigrationState, NewGraph, NewMigration, NodeRegistration, TransferRequest,
    Versioned, WatchEvent, WatchScope,
};
use crate::plane::{BoxFuture, ControlPlane, ControlPlaneResult, Watcher};
use crate::token::TransferToken;

#[cfg(test)]
mod tests;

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
        let mut current = self.0.load(Ordering::SeqCst);
        loop {
            let next = current.saturating_add(by);
            match self
                .0
                .compare_exchange(current, next, Ordering::SeqCst, Ordering::SeqCst)
            {
                Ok(_) => return,
                Err(actual) => current = actual,
            }
        }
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
    state: Mutex<State>,
}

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
    #[must_use]
    pub fn with_clock(clock: ManualClock) -> Self {
        Self {
            shared: Arc::new(Shared {
                clock,
                state: Mutex::new(State::default()),
            }),
        }
    }

    /// The control plane's clock.
    #[must_use]
    pub fn clock(&self) -> ManualClock {
        self.shared.clock.clone()
    }

    /// A new connection, as one simulated node would hold. It starts
    /// reachable and without faults.
    #[must_use]
    pub fn connect(&self) -> MemoryClient {
        MemoryClient {
            shared: Arc::clone(&self.shared),
            link: Arc::new(Link {
                reachable: AtomicBool::new(true),
                faults: Mutex::new(VecDeque::new()),
            }),
        }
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
}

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

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[derive(Debug)]
struct LeaseEntry {
    ttl: LeaseTtl,
    expires_at_ms: u64,
}

#[derive(Debug, Default)]
struct TenantState {
    graphs: u64,
    creations: Vec<CreationEntry>,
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
    graphs: BTreeMap<GraphId, Versioned<CatalogEntry>>,
    tenants: HashMap<TenantId, TenantState>,
    claims: BTreeMap<GraphId, Versioned<Claim>>,
    migrations: BTreeMap<GraphId, MigrationSlot>,
    /// Watch history: (sequence number, event).
    events: Vec<(u64, WatchEvent)>,
    wakers: Vec<Waker>,
}

fn conflict<T>(conflict: Conflict) -> ControlPlaneResult<T> {
    Err(ControlPlaneError::Conflict(conflict))
}

fn check_revision(current: Revision, expected: Revision) -> ControlPlaneResult<()> {
    if current == expected {
        Ok(())
    } else {
        conflict(Conflict::RevisionMismatch {
            current: Some(current),
        })
    }
}

fn check_record(record: &str) -> ControlPlaneResult<()> {
    if record.len() > MAX_RECORD_BYTES {
        return Err(ControlPlaneError::Invalid(
            "graph record is too long".to_owned(),
        ));
    }
    Ok(())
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
            self.emit(revision, Change::NodeRemoved(node));
        }
    }

    fn entry(&self, graph: &GraphId) -> ControlPlaneResult<&Versioned<CatalogEntry>> {
        self.graphs
            .get(graph)
            .ok_or(ControlPlaneError::Conflict(Conflict::GraphNotFound))
    }

    fn open_migration(&self, graph: &GraphId) -> Option<&Versioned<MigrationRecord>> {
        self.migrations
            .get(graph)
            .map(|slot| &slot.record)
            .filter(|record| !record.value.state.is_terminal())
    }

    fn put_entry(&mut self, revision: Revision, entry: CatalogEntry) -> Versioned<CatalogEntry> {
        let versioned = Versioned {
            value: entry,
            revision,
        };
        self.graphs
            .insert(versioned.value.graph.clone(), versioned.clone());
        self.emit(revision, Change::Graph(versioned.clone()));
        versioned
    }

    fn put_migration(
        &mut self,
        revision: Revision,
        record: MigrationRecord,
    ) -> Versioned<MigrationRecord> {
        let versioned = Versioned {
            value: record,
            revision,
        };
        // Every caller changes a record it has just read.
        self.migrations
            .get_mut(&versioned.value.graph)
            .expect("the migration record exists")
            .record = versioned.clone();
        self.emit(revision, Change::Migration(versioned.clone()));
        versioned
    }

    // ----- Leases and membership ----------------------------------------

    fn grant_lease(&mut self, ttl: LeaseTtl, now: u64) -> LeaseGrant {
        self.next_lease += 1;
        let lease = LeaseId::new(self.next_lease);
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
            return conflict(Conflict::LeaseNotFound { lease });
        };
        entry.expires_at_ms = now.saturating_add(entry.ttl.as_secs().saturating_mul(1000));
        Ok(entry.ttl)
    }

    fn register_node(
        &mut self,
        registration: NodeRegistration,
    ) -> ControlPlaneResult<Versioned<NodeRegistration>> {
        registration.validate()?;
        if !self.leases.contains_key(&registration.lease) {
            return conflict(Conflict::LeaseNotFound {
                lease: registration.lease,
            });
        }
        if let Some(existing) = self.nodes.get(&registration.node)
            && existing.value.lease != registration.lease
        {
            return conflict(Conflict::NodeRegistered {
                lease: existing.value.lease,
            });
        }
        let revision = self.bump();
        let versioned = Versioned {
            value: registration,
            revision,
        };
        self.nodes
            .insert(versioned.value.node.clone(), versioned.clone());
        self.emit(revision, Change::Node(versioned.clone()));
        Ok(versioned)
    }

    // ----- Catalog -------------------------------------------------------

    fn create_graph(&mut self, request: NewGraph) -> ControlPlaneResult<CreateOutcome> {
        check_record(&request.record)?;
        let now = request.now_ms;
        let tenant = self.tenants.entry(request.tenant.clone()).or_default();
        if let Some(creation) = &request.creation {
            let existing = tenant
                .creations
                .iter()
                .find(|entry| entry.key == creation.key && entry.is_live(now));
            if let Some(existing) = existing {
                let graph = existing.graph.clone();
                if existing.digest != creation.digest {
                    return conflict(Conflict::CreationKeyReused { graph });
                }
                return Ok(match self.graphs.get(&graph) {
                    Some(entry) if entry.value.state != GraphState::Deleting => {
                        CreateOutcome::Replay(entry.clone())
                    }
                    _ => CreateOutcome::Deleted { graph },
                });
            }
            let live = tenant
                .creations
                .iter()
                .filter(|entry| entry.is_live(now))
                .count();
            if live >= MAX_CREATION_ENTRIES_PER_TENANT {
                return conflict(Conflict::CreationWindowFull);
            }
        }
        if self.graphs.contains_key(&request.graph) {
            return conflict(Conflict::GraphExists);
        }
        if let Some(limit) = request.tenant_max_graphs
            && tenant.graphs >= limit
        {
            return conflict(Conflict::TenantQuotaExceeded { limit });
        }
        tenant.graphs += 1;
        tenant.creations.retain(|entry| entry.is_live(now));
        if let Some(creation) = request.creation {
            tenant.creations.push(CreationEntry {
                tenant: request.tenant.clone(),
                key: creation.key,
                digest: creation.digest,
                graph: request.graph.clone(),
                created_at_ms: now,
            });
        }
        let revision = self.bump();
        let entry = self.put_entry(
            revision,
            CatalogEntry {
                graph: request.graph,
                tenant: request.tenant,
                record: request.record,
                owner: request.owner,
                epoch: Epoch::ZERO,
                state: GraphState::Loading,
                created_at_ms: now,
            },
        );
        Ok(CreateOutcome::Created(entry))
    }

    fn activate_graph(
        &mut self,
        graph: &GraphId,
        owner: &ClusterNodeId,
        epoch: Epoch,
    ) -> ControlPlaneResult<Versioned<CatalogEntry>> {
        let entry = self.entry(graph)?;
        if entry.value.state != GraphState::Loading {
            return conflict(Conflict::GraphState {
                state: entry.value.state,
            });
        }
        if entry.value.owner != *owner {
            return conflict(Conflict::NotOwner {
                owner: entry.value.owner.clone(),
            });
        }
        if entry.value.epoch != epoch {
            return conflict(Conflict::EpochMismatch {
                current: entry.value.epoch,
            });
        }
        if !self
            .claims
            .get(graph)
            .is_some_and(|claim| claim.value.owner == *owner && claim.value.epoch == epoch)
        {
            return conflict(Conflict::ClaimNotHeld);
        }
        let mut value = entry.value.clone();
        value.state = GraphState::Active;
        let revision = self.bump();
        Ok(self.put_entry(revision, value))
    }

    fn update_record(
        &mut self,
        graph: &GraphId,
        expected: Revision,
        record: String,
    ) -> ControlPlaneResult<Versioned<CatalogEntry>> {
        check_record(&record)?;
        let entry = self.entry(graph)?;
        check_revision(entry.revision, expected)?;
        if entry.value.state == GraphState::Deleting {
            return conflict(Conflict::GraphState {
                state: GraphState::Deleting,
            });
        }
        let mut value = entry.value.clone();
        value.record = record;
        let revision = self.bump();
        Ok(self.put_entry(revision, value))
    }

    fn mark_deleting(
        &mut self,
        graph: &GraphId,
        expected: Revision,
    ) -> ControlPlaneResult<Versioned<CatalogEntry>> {
        let entry = self.entry(graph)?;
        if entry.value.state == GraphState::Deleting {
            return Ok(entry.clone());
        }
        check_revision(entry.revision, expected)?;
        if self.open_migration(graph).is_some() {
            return conflict(Conflict::MigrationOpen);
        }
        let mut value = entry.value.clone();
        value.state = GraphState::Deleting;
        let revision = self.bump();
        Ok(self.put_entry(revision, value))
    }

    fn remove_graph(
        &mut self,
        graph: &GraphId,
        expected: Revision,
        by: &ClusterNodeId,
    ) -> ControlPlaneResult<()> {
        let entry = self.entry(graph)?;
        check_revision(entry.revision, expected)?;
        if entry.value.state != GraphState::Deleting {
            return conflict(Conflict::GraphState {
                state: entry.value.state,
            });
        }
        if let Some(claim) = self.claims.get(graph)
            && claim.value.owner != *by
        {
            return conflict(Conflict::ClaimHeld {
                owner: claim.value.owner.clone(),
                epoch: claim.value.epoch,
            });
        }
        let tenant = entry.value.tenant.clone();
        let revision = self.bump();
        if self.claims.remove(graph).is_some() {
            self.emit(revision, Change::ClaimRemoved(graph.clone()));
        }
        if self.migrations.remove(graph).is_some() {
            self.emit(revision, Change::MigrationRemoved(graph.clone()));
        }
        self.graphs.remove(graph);
        let state = self.tenants.entry(tenant).or_default();
        state.graphs = state.graphs.saturating_sub(1);
        self.emit(revision, Change::GraphRemoved(graph.clone()));
        Ok(())
    }

    fn list_graphs(&self, tenant: &TenantId, after: Option<&GraphId>, limit: usize) -> GraphPage {
        let limit = limit.clamp(1, 1000);
        let mut entries: Vec<Versioned<CatalogEntry>> = self
            .graphs
            .iter()
            .filter(|(graph, _)| after.is_none_or(|after| *graph > after))
            .filter(|(_, entry)| entry.value.tenant == *tenant)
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

    // ----- Ownership claims ----------------------------------------------

    /// [`ControlPlane::claim`], or [`ControlPlane::adopt`] when
    /// `previous_owner` is given.
    fn claim(
        &mut self,
        request: ClaimRequest,
        previous_owner: Option<&ClusterNodeId>,
    ) -> ControlPlaneResult<Versioned<Claim>> {
        let entry = self.entry(&request.graph)?;
        if entry.value.state == GraphState::Deleting {
            return conflict(Conflict::GraphState {
                state: GraphState::Deleting,
            });
        }
        let expected_owner = previous_owner.unwrap_or(&request.node);
        if entry.value.owner != *expected_owner {
            return conflict(Conflict::NotOwner {
                owner: entry.value.owner.clone(),
            });
        }
        if entry.value.epoch != request.expected_epoch {
            return conflict(Conflict::EpochMismatch {
                current: entry.value.epoch,
            });
        }
        if let Some(claim) = self.claims.get(&request.graph) {
            return conflict(Conflict::ClaimHeld {
                owner: claim.value.owner.clone(),
                epoch: claim.value.epoch,
            });
        }
        if self
            .open_migration(&request.graph)
            .is_some_and(|record| matches!(record.value.state, MigrationState::Cutover { .. }))
        {
            return conflict(Conflict::MigrationInCutover);
        }
        if !self.leases.contains_key(&request.lease) {
            return conflict(Conflict::LeaseNotFound {
                lease: request.lease,
            });
        }
        if !self
            .nodes
            .get(&request.node)
            .is_some_and(|registration| registration.value.lease == request.lease)
        {
            return conflict(Conflict::NodeNotRegistered);
        }
        let Some(epoch) = entry.value.epoch.next() else {
            return conflict(Conflict::EpochExhausted);
        };
        let mut value = entry.value.clone();
        value.owner = request.node.clone();
        value.epoch = epoch;
        let revision = self.bump();
        self.put_entry(revision, value);
        let claim = Versioned {
            value: Claim {
                graph: request.graph.clone(),
                owner: request.node,
                epoch,
                lease: request.lease,
            },
            revision,
        };
        self.claims.insert(request.graph, claim.clone());
        self.emit(revision, Change::Claim(claim.clone()));
        Ok(claim)
    }

    fn release(
        &mut self,
        graph: &GraphId,
        owner: &ClusterNodeId,
        epoch: Epoch,
    ) -> ControlPlaneResult<()> {
        if !self
            .claims
            .get(graph)
            .is_some_and(|claim| claim.value.owner == *owner && claim.value.epoch == epoch)
        {
            return conflict(Conflict::ClaimNotHeld);
        }
        let revision = self.bump();
        self.claims.remove(graph);
        self.emit(revision, Change::ClaimRemoved(graph.clone()));
        Ok(())
    }

    // ----- Migrations ------------------------------------------------------

    fn migration_record(&self, graph: &GraphId) -> ControlPlaneResult<&Versioned<MigrationRecord>> {
        self.migrations
            .get(graph)
            .map(|slot| &slot.record)
            .ok_or(ControlPlaneError::Conflict(Conflict::MigrationNotFound))
    }

    /// The catalog still names the record's source at the record's epoch.
    /// Every change of owner takes a new epoch, so a changed owner always
    /// shows as a changed epoch.
    fn check_source_current(&self, record: &MigrationRecord) -> ControlPlaneResult<()> {
        let entry = self.entry(&record.graph)?;
        if entry.value.epoch != record.epoch || entry.value.owner != record.source {
            return conflict(Conflict::EpochMismatch {
                current: entry.value.epoch,
            });
        }
        Ok(())
    }

    fn begin_migration(
        &mut self,
        request: NewMigration,
    ) -> ControlPlaneResult<Versioned<MigrationRecord>> {
        if request.source == request.destination {
            return Err(ControlPlaneError::Invalid(
                "a migration needs two different nodes".to_owned(),
            ));
        }
        let entry = self.entry(&request.graph)?;
        if entry.value.state != GraphState::Active {
            return conflict(Conflict::GraphState {
                state: entry.value.state,
            });
        }
        if entry.value.owner != request.source {
            return conflict(Conflict::NotOwner {
                owner: entry.value.owner.clone(),
            });
        }
        let epoch = entry.value.epoch;
        if !self
            .claims
            .get(&request.graph)
            .is_some_and(|claim| claim.value.owner == request.source && claim.value.epoch == epoch)
        {
            return conflict(Conflict::ClaimNotHeld);
        }
        if self.open_migration(&request.graph).is_some() {
            return conflict(Conflict::MigrationOpen);
        }
        let revision = self.bump();
        let record = Versioned {
            value: MigrationRecord {
                graph: request.graph.clone(),
                source: request.source,
                destination: request.destination,
                epoch,
                state: MigrationState::Copying,
            },
            revision,
        };
        self.migrations.insert(
            request.graph,
            MigrationSlot {
                record: record.clone(),
                token: request.token,
            },
        );
        self.emit(revision, Change::Migration(record.clone()));
        Ok(record)
    }

    fn enter_cutover(
        &mut self,
        graph: &GraphId,
        expected: Revision,
        position: CutoverPosition,
    ) -> ControlPlaneResult<Versioned<MigrationRecord>> {
        let record = self.migration_record(graph)?;
        check_revision(record.revision, expected)?;
        if record.value.state != MigrationState::Copying {
            return conflict(Conflict::MigrationState {
                state: record.value.state,
            });
        }
        let mut value = record.value.clone();
        self.check_source_current(&value)?;
        if !self.claims.get(graph).is_some_and(|claim| {
            claim.value.owner == value.source && claim.value.epoch == value.epoch
        }) {
            return conflict(Conflict::ClaimNotHeld);
        }
        value.state = MigrationState::Cutover { position };
        let revision = self.bump();
        Ok(self.put_migration(revision, value))
    }

    fn commit_migration(
        &mut self,
        graph: &GraphId,
        expected: Revision,
    ) -> ControlPlaneResult<Versioned<MigrationRecord>> {
        let record = self.migration_record(graph)?;
        match record.value.state {
            MigrationState::Committed { .. } => return Ok(record.clone()),
            MigrationState::Aborted => return conflict(Conflict::MigrationAborted),
            MigrationState::Copying | MigrationState::Cutover { .. } => {}
        }
        check_revision(record.revision, expected)?;
        let MigrationState::Cutover { position } = record.value.state else {
            return conflict(Conflict::MigrationState {
                state: record.value.state,
            });
        };
        let mut value = record.value.clone();
        self.check_source_current(&value)?;
        let mut entry = self.entry(graph)?.value.clone();
        entry.owner = value.destination.clone();
        value.state = MigrationState::Committed { position };
        let revision = self.bump();
        self.put_entry(revision, entry);
        Ok(self.put_migration(revision, value))
    }

    fn abort_migration(
        &mut self,
        graph: &GraphId,
        expected: Revision,
    ) -> ControlPlaneResult<Versioned<MigrationRecord>> {
        let record = self.migration_record(graph)?;
        match record.value.state {
            MigrationState::Aborted => return Ok(record.clone()),
            MigrationState::Committed { .. } => return conflict(Conflict::MigrationCommitted),
            MigrationState::Copying | MigrationState::Cutover { .. } => {}
        }
        check_revision(record.revision, expected)?;
        let mut value = record.value.clone();
        value.state = MigrationState::Aborted;
        let revision = self.bump();
        Ok(self.put_migration(revision, value))
    }

    fn clear_migration(&mut self, graph: &GraphId, expected: Revision) -> ControlPlaneResult<()> {
        let record = self.migration_record(graph)?;
        check_revision(record.revision, expected)?;
        if !record.value.state.is_terminal() {
            return conflict(Conflict::MigrationOpen);
        }
        let revision = self.bump();
        self.migrations.remove(graph);
        self.emit(revision, Change::MigrationRemoved(graph.clone()));
        Ok(())
    }

    fn verify_transfer(
        &self,
        request: &TransferRequest,
    ) -> ControlPlaneResult<Versioned<MigrationRecord>> {
        let accepted = self.migrations.get(&request.graph).filter(|slot| {
            let record = &slot.record.value;
            // Evaluate the token check whatever the other fields say.
            let token = slot.token.matches(&request.token);
            token
                && !record.state.is_terminal()
                && record.epoch == request.epoch
                && record.destination == request.destination
        });
        match accepted {
            Some(slot) => Ok(slot.record.clone()),
            None => conflict(Conflict::TransferRefused),
        }
    }
}

impl ControlPlane for MemoryClient {
    fn current_revision(&self) -> BoxFuture<'_, ControlPlaneResult<Revision>> {
        self.run(|state, _| Ok(Revision::new(state.revision)))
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
        self.run(move |state, _| state.register_node(registration))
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

    fn create_graph(&self, request: NewGraph) -> BoxFuture<'_, ControlPlaneResult<CreateOutcome>> {
        self.run(move |state, _| state.create_graph(request))
    }

    fn activate_graph(
        &self,
        graph: GraphId,
        owner: ClusterNodeId,
        epoch: Epoch,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<CatalogEntry>>> {
        self.run(move |state, _| state.activate_graph(&graph, &owner, epoch))
    }

    fn update_record(
        &self,
        graph: GraphId,
        expected: Revision,
        record: String,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<CatalogEntry>>> {
        self.run(move |state, _| state.update_record(&graph, expected, record))
    }

    fn mark_deleting(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<CatalogEntry>>> {
        self.run(move |state, _| state.mark_deleting(&graph, expected))
    }

    fn remove_graph(
        &self,
        graph: GraphId,
        expected: Revision,
        by: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<()>> {
        self.run(move |state, _| state.remove_graph(&graph, expected, &by))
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
        self.run(move |state, _| Ok(state.list_graphs(&tenant, after.as_ref(), limit)))
    }

    fn claim(&self, request: ClaimRequest) -> BoxFuture<'_, ControlPlaneResult<Versioned<Claim>>> {
        self.run(move |state, _| state.claim(request, None))
    }

    fn adopt(
        &self,
        request: ClaimRequest,
        previous_owner: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<Claim>>> {
        self.run(move |state, _| state.claim(request, Some(&previous_owner)))
    }

    fn release(
        &self,
        graph: GraphId,
        owner: ClusterNodeId,
        epoch: Epoch,
    ) -> BoxFuture<'_, ControlPlaneResult<()>> {
        self.run(move |state, _| state.release(&graph, &owner, epoch))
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
        self.run(move |state, _| state.begin_migration(request))
    }

    fn enter_cutover(
        &self,
        graph: GraphId,
        expected: Revision,
        position: CutoverPosition,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>> {
        self.run(move |state, _| state.enter_cutover(&graph, expected, position))
    }

    fn commit_migration(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>> {
        self.run(move |state, _| state.commit_migration(&graph, expected))
    }

    fn abort_migration(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>> {
        self.run(move |state, _| state.abort_migration(&graph, expected))
    }

    fn clear_migration(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<()>> {
        self.run(move |state, _| state.clear_migration(&graph, expected))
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
        self.run(move |state, _| state.verify_transfer(&request))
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
        let mut state = lock(&self.client.shared.state);
        if first_sequence(&state) > self.cursor + 1 {
            return Poll::Ready(Err(ControlPlaneError::Compacted {
                compact_revision: Revision::new(state.compacted),
            }));
        }
        for (sequence, event) in &state.events {
            if *sequence <= self.cursor {
                continue;
            }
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
