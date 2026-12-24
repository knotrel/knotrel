//! Whole-graph residency: residency states, loads through a [`GraphLoader`]
//! and eviction of inactive `bounded` graphs
//! ([ADR 0020](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0020-memory-budgets-and-whole-graph-residency.md),
//! decisions 3 to 8).
//!
//! # Unload protocol
//!
//! A `bounded` graph's residency state is one atomic: `RESIDENT`,
//! `UNLOADING`, `UNLOADED` or `LOADING`. Eviction of a graph proceeds as
//! follows, every access `SeqCst`:
//!
//! 1. Draw a *marker*, a value of `UNLOADING` that no other eviction has
//!    used or will use. CAS `RESIDENT → UNLOADING` with it, then read the pin
//!    count. If a pin exists, CAS back to `RESIDENT` and skip the graph.
//! 2. Under the graph's read lock, call [`GraphLoader::prepare_unload`]
//!    (checkpoint or fresh snapshot). On error, CAS back to `RESIDENT`: the
//!    graph and its feeder session stay as they were.
//! 3. Under the graph's write lock, CAS `UNLOADING → UNLOADED` and take the
//!    state. If the CAS fails, the eviction was cancelled and nothing is
//!    taken.
//!
//! Every CAS of an eviction from `UNLOADING` expects its own marker, so it
//! fails on another eviction's.
//!
//! A job that needs the state ([`Job::ensure_resident`](crate::Job::ensure_resident))
//! holds a pin, then reads the residency state. On `UNLOADING` it cancels
//! the eviction with CAS `UNLOADING → RESIDENT`; on `UNLOADED` it loads.
//!
//! *Correctness.* A pin taken before step 1's state write is seen by step
//! 1's pin read (the same argument as the deletion protocol in
//! `graph.rs`), so that graph is skipped. A pin taken after it sees
//! `UNLOADING` or a later state. If it sees `UNLOADING`, its cancelling CAS
//! and step 3's CAS race on the same atomic and exactly one succeeds: either
//! the job's CAS wins and the state stays, or step 3 wins and the job then
//! sees `UNLOADED` and loads. Step 3 takes the state under the write lock,
//! and a load installs it under the write lock, so a job that called
//! `ensure_resident` and still holds its pin always finds the state: no
//! later eviction can pass step 1 while that pin exists.
//!
//! *Concurrent evictions.* The background eviction and a load making room
//! can evict the same graph at once: a job cancels eviction A during step 2,
//! and eviction B marks the graph before A reaches step 3. A must not take
//! the state on B's mark: B may not have read the pin count yet, or may be
//! about to skip the graph, and jobs may have written since A's preparation.
//! It cannot: only A writes A's marker, once, so A's CAS in step 3 succeeds
//! only if the graph has held that marker since step 1. Then no job has
//! cancelled A, the argument above applies to A alone, and the prepared
//! state is the one taken: a job writes only after `ensure_resident`, which
//! would have replaced the marker. B is a separate eviction with its own
//! marker, pin read and preparation. Both may prepare at once, under the
//! shared lock, which keeps writers out until both have finished.
//!
//! Concurrent jobs for an unloaded graph share one load (a *flight*): the
//! first one moves `UNLOADED → LOADING` under the graph's flight lock and
//! loads; the others wait for the flight's result until their deadline.
//! The leader waits for room until the latest deadline of the jobs in the
//! flight, so a leader whose request timed out does not end the load for
//! the others, and the load itself is never cancelled by a timeout.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use parking_lot::{Condvar, Mutex};

use crate::budget::{Account, BudgetScope, Ledger, Reservation};
use crate::graph::{ACTIVE, GraphCell};
use crate::id::{GraphId, TenantId};

/// A graph's residency, fixed at creation (ADR 0016 decision 1).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Residency {
    /// Always in memory: never unloaded. The default graph is `Resident`.
    Resident,
    /// May be unloaded while inactive, when residency is on. The embedder
    /// accepts it only for graphs it can recover from disk (`knotrel/wal`,
    /// or `external/snapshot`; integration specification, section 2.5).
    Bounded,
}

/// Where a graph's state is (ADR 0020 decision 4).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ResidencyState {
    /// The state is in memory.
    Resident,
    /// An eviction is preparing to unload it (checkpoint or snapshot).
    Unloading,
    /// Only the registry entry and record are in memory.
    Unloaded,
    /// A load is restoring it.
    Loading,
}

pub(crate) const RESIDENT: u64 = 0;
pub(crate) const UNLOADED: u64 = 1;
pub(crate) const LOADING: u64 = 2;
/// The first marker of an eviction. This value and every one above it mean
/// `UNLOADING` (module documentation, step 1).
const UNLOADING: u64 = 3;

pub(crate) fn state_of(code: u64) -> ResidencyState {
    match code {
        RESIDENT => ResidencyState::Resident,
        UNLOADED => ResidencyState::Unloaded,
        LOADING => ResidencyState::Loading,
        UNLOADING.. => ResidencyState::Unloading,
    }
}

/// The identity of a graph, as given to a [`GraphLoader`].
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct GraphKey {
    /// The owning tenant.
    pub tenant: TenantId,
    /// The graph's identifier.
    pub id: GraphId,
}

/// The size of a graph's state in accounted bytes.
///
/// Implemented by the per-graph state. It reports the engine's own
/// allocations (ADR 0020 decision 1) and those of per-graph structures that
/// grow with use, such as the deduplication and idempotency windows (#295);
/// the runtime adds its fixed per-graph
/// amount ([`ResidencyConfig::graph_overhead`](crate::ResidencyConfig::graph_overhead))
/// and the reservations, so nothing is counted twice.
pub trait Footprint {
    /// Accounted bytes of the state. Called under the graph lock after each
    /// load and each write, so it should be cheap.
    fn accounted_bytes(&self) -> u64;
}

/// A loader's or an unload preparation's failure, with a message for logs.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LoadError {
    message: Arc<str>,
}

impl LoadError {
    /// A failure described by `message`.
    pub fn new(message: impl std::fmt::Display) -> Self {
        Self {
            message: message.to_string().into(),
        }
    }

    /// The message.
    pub fn message(&self) -> &str {
        &self.message
    }
}

impl std::fmt::Display for LoadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for LoadError {}

/// Brings a `bounded` graph back from disk, and makes it recoverable before
/// it leaves memory.
///
/// Implemented by the embedder on top of its stores (in Knotrel, the v1.4
/// log, checkpoint and snapshot stores). Every method is synchronous and
/// is called on a worker thread: `load_estimate` and `load` with no graph
/// lock held, `prepare_unload` under the graph's read lock.
pub trait GraphLoader<S>: Send + Sync {
    /// The expected peak accounted bytes of [`Self::load`], computed without
    /// reading the content (for example from a checkpoint header's counts
    /// and the size of the log after it). The runtime adds its fixed
    /// per-graph amount.
    ///
    /// # Errors
    ///
    /// A [`LoadError`] if the graph's files cannot be inspected; the load
    /// fails without reserving anything.
    fn load_estimate(&self, graph: &GraphKey) -> Result<u64, LoadError>;

    /// Builds the graph's state from disk: the newest valid checkpoint and
    /// the later log records for a durable graph, or the newest snapshot as
    /// a new catching-up generation for an external graph (ADR 0016
    /// decision 5).
    ///
    /// # Errors
    ///
    /// A [`LoadError`]; the graph stays unloaded and other graphs are not
    /// affected.
    fn load(&self, graph: &GraphKey) -> Result<S, LoadError>;

    /// Makes the state recoverable just before it is unloaded: a checkpoint
    /// for a durable graph whose log since the last one is large, a durable
    /// snapshot for an external graph that changed since its last one (ADR
    /// 0020 decisions 3 and 8). It may also refuse, for example while an
    /// external graph's feeder session is active.
    ///
    /// # Errors
    ///
    /// A [`LoadError`]: the graph stays resident and its state, feeder
    /// session included, is unchanged.
    fn prepare_unload(&self, graph: &GraphKey, state: &S) -> Result<(), LoadError>;
}

/// Why a graph could not be made resident. Nothing ran.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ResidencyError {
    /// Temporary saturation: there was no room for the load before the
    /// deadline, nothing evictable or in progress could make room, or the
    /// load queue is full. Retryable (`memory_busy`).
    Busy,
    /// The graph's load estimate alone exceeds this budget; waiting cannot
    /// help (`graph_too_large`).
    TooLarge(BudgetScope),
    /// The loader failed (`graph_load_failed`); the graph stays unloaded.
    LoadFailed(LoadError),
    /// The graph was deleted during the load; its state was dropped.
    Deleted,
    /// The graph has failed (a worker panicked).
    Unavailable,
}

impl std::fmt::Display for ResidencyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Busy => f.write_str("no memory available for the graph before the deadline"),
            Self::TooLarge(scope) => write!(f, "graph exceeds the {scope} memory budget"),
            Self::LoadFailed(error) => write!(f, "graph load failed: {error}"),
            Self::Deleted => f.write_str("graph was deleted while loading"),
            Self::Unavailable => f.write_str("graph has failed"),
        }
    }
}

impl std::error::Error for ResidencyError {}

/// Why a reservation was refused (ADR 0020 decision 7). Nothing changed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum MemoryError {
    /// The requested bytes alone exceed this budget (`graph_too_large`).
    TooLarge(BudgetScope),
    /// The graph's or the tenant's budget has no room
    /// (`memory_budget_exceeded`); waiting does not help until data is
    /// removed.
    BudgetExceeded(BudgetScope),
    /// Only the global budget has no room right now (`memory_busy`):
    /// retryable once eviction or finishing work frees room.
    Busy,
}

impl std::fmt::Display for MemoryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::TooLarge(scope) => write!(f, "request exceeds the {scope} memory budget"),
            Self::BudgetExceeded(scope) => write!(f, "the {scope} memory budget is full"),
            Self::Busy => f.write_str("the global memory budget is temporarily full"),
        }
    }
}

impl std::error::Error for MemoryError {}

/// Why a reserving write did not run. Data and revision are unchanged.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum WriteError {
    /// The graph has failed, or its state is not resident (call
    /// [`Job::ensure_resident`](crate::Job::ensure_resident) first).
    Unavailable,
    /// The batch's growth bound could not be reserved.
    Memory(MemoryError),
}

impl std::fmt::Display for WriteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unavailable => f.write_str("graph is not available"),
            Self::Memory(error) => write!(f, "write refused: {error}"),
        }
    }
}

impl std::error::Error for WriteError {}

/// A batch's growth, as its engine bounds it before the batch (ADR 0023,
/// decision 2): the bytes it can add, reallocation peaks included, and
/// whether it can grow beyond them, as a cut on `hdt` or `cluster-forest`
/// can. The server builds it from the engine's estimate for the batch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Growth {
    bytes: u64,
    may_exceed: bool,
}

impl Growth {
    /// A batch that cannot grow the graph.
    pub const NONE: Self = Self {
        bytes: 0,
        may_exceed: false,
    };

    /// A batch that grows the graph by at most `bytes`.
    pub const fn at_most(bytes: u64) -> Self {
        Self {
            bytes,
            may_exceed: false,
        }
    }

    /// A batch that grows the graph by `bytes`, and possibly more when
    /// `may_exceed`.
    pub const fn new(bytes: u64, may_exceed: bool) -> Self {
        Self { bytes, may_exceed }
    }

    /// The bytes reserved before the batch.
    pub const fn bytes(self) -> u64 {
        self.bytes
    }

    /// Whether the batch can grow beyond [`Self::bytes`].
    pub const fn may_exceed(self) -> bool {
        self.may_exceed
    }

    /// Whether the batch can grow the graph at all.
    pub const fn may_grow(self) -> bool {
        self.bytes > 0 || self.may_exceed
    }
}

/// What an eviction pass did.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct EvictionReport {
    /// Graphs unloaded.
    pub unloaded: usize,
    /// Settled bytes given back.
    pub freed_bytes: u64,
    /// Graphs kept because [`GraphLoader::prepare_unload`] failed.
    pub prepare_failures: usize,
}

impl std::ops::AddAssign for EvictionReport {
    fn add_assign(&mut self, other: Self) {
        self.unloaded += other.unloaded;
        self.freed_bytes += other.freed_bytes;
        self.prepare_failures += other.prepare_failures;
    }
}

/// Maps a ledger refusal to the error of a reservation outside a load.
pub(crate) fn memory_error(refusal: crate::budget::Refusal) -> MemoryError {
    if refusal.alone {
        MemoryError::TooLarge(refusal.scope)
    } else if refusal.scope == BudgetScope::Global {
        MemoryError::Busy
    } else {
        MemoryError::BudgetExceeded(refusal.scope)
    }
}

/// The runtime's residency machinery, shared by every graph cell.
pub(crate) struct ResidencyCore<S> {
    pub(crate) ledger: Arc<Ledger>,
    pub(crate) loader: Option<Arc<dyn GraphLoader<S>>>,
    pub(crate) footprint: fn(&S) -> u64,
    epoch: Instant,
    /// The next eviction's marker. Counts up from `UNLOADING` and never
    /// wraps: 2^64 evictions are out of reach.
    next_marker: AtomicU64,
}

impl<S> ResidencyCore<S> {
    pub(crate) fn new(
        ledger: Arc<Ledger>,
        loader: Option<Arc<dyn GraphLoader<S>>>,
        footprint: fn(&S) -> u64,
    ) -> Self {
        Self {
            ledger,
            loader,
            footprint,
            epoch: Instant::now(),
            next_marker: AtomicU64::new(UNLOADING),
        }
    }

    /// Milliseconds since the runtime started; used for recency and
    /// cooldown.
    pub(crate) fn now_ms(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    /// The settled bytes of `state`: its footprint plus the fixed amount.
    pub(crate) fn settled_bytes(&self, state: &S) -> u64 {
        (self.footprint)(state).saturating_add(self.ledger.config.graph_overhead())
    }
}

/// One shared load of one graph.
///
/// The leader waits for room until the latest deadline of the jobs that
/// joined the flight, not only its own: a job whose request timed out does
/// not end the load for jobs that are still waiting (#159, acceptance
/// criterion for on-demand loading). Each job still stops waiting at its own
/// deadline.
pub(crate) struct Flight {
    result: Mutex<Option<Result<(), ResidencyError>>>,
    done: Condvar,
    /// The latest deadline of the jobs that joined, the leader included.
    deadline: Mutex<Instant>,
}

impl Flight {
    fn new(deadline: Instant) -> Self {
        Self {
            result: Mutex::new(None),
            done: Condvar::new(),
            deadline: Mutex::new(deadline),
        }
    }

    /// Extends the flight's deadline to `deadline` if it is later.
    fn join(&self, deadline: Instant) {
        let mut latest = self.deadline.lock();
        if deadline > *latest {
            *latest = deadline;
        }
    }

    /// The latest deadline of the jobs that joined.
    fn deadline(&self) -> Instant {
        *self.deadline.lock()
    }

    fn complete(&self, result: Result<(), ResidencyError>) {
        *self.result.lock() = Some(result);
        self.done.notify_all();
    }

    fn wait(&self, deadline: Instant) -> Result<(), ResidencyError> {
        let mut result = self.result.lock();
        loop {
            if let Some(result) = result.as_ref() {
                return result.clone();
            }
            if self.done.wait_until(&mut result, deadline).timed_out() {
                return result.clone().unwrap_or(Err(ResidencyError::Busy));
            }
        }
    }
}

impl<S> GraphCell<S> {
    fn key(&self) -> GraphKey {
        GraphKey {
            tenant: self.tenant.clone(),
            id: self.id.clone(),
        }
    }

    /// Where this graph's bytes are counted.
    pub(crate) fn ledger_account(&self) -> Account {
        Account {
            tenant: self.account().is_some().then(|| self.tenant.clone()),
            graph: Some(self.id.clone()),
        }
    }

    pub(crate) fn touch(&self) {
        if let Some(core) = &self.residency_core {
            self.last_used.store(core.now_ms(), Ordering::Relaxed);
        }
    }

    /// Makes the state resident: returns at once if it is, cancels an
    /// eviction in progress, joins a load in flight or starts one. The
    /// caller holds a pin. Blocking: run it on a worker thread.
    pub(crate) fn ensure_resident(&self, deadline: Instant) -> Result<(), ResidencyError> {
        loop {
            if self.failed_flag() {
                return Err(ResidencyError::Unavailable);
            }
            match self.residency_state.load(Ordering::SeqCst) {
                RESIDENT => {
                    self.touch();
                    return Ok(());
                }
                marker @ UNLOADING.. => {
                    if self
                        .residency_state
                        .compare_exchange(marker, RESIDENT, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                    {
                        self.touch();
                        return Ok(());
                    }
                }
                _ => {
                    let (flight, leader) = {
                        let mut slot = self.flight.lock();
                        match self.residency_state.load(Ordering::SeqCst) {
                            UNLOADED => {
                                self.residency_state.store(LOADING, Ordering::SeqCst);
                                let flight = Arc::new(Flight::new(deadline));
                                *slot = Some(Arc::clone(&flight));
                                (flight, true)
                            }
                            LOADING => match slot.as_ref() {
                                Some(flight) => {
                                    flight.join(deadline);
                                    (Arc::clone(flight), false)
                                }
                                None => continue,
                            },
                            _ => continue,
                        }
                    };
                    if leader {
                        let result = self.run_load(&flight);
                        flight.complete(result.clone());
                        return result;
                    }
                    return flight.wait(deadline);
                }
            }
        }
    }

    /// The leader's load: estimate, admission against the budgets, load,
    /// install. Leaves the state `RESIDENT` on success and `UNLOADED`
    /// otherwise, and clears the flight before returning.
    fn run_load(&self, flight: &Flight) -> Result<(), ResidencyError> {
        let result = self.load_and_install(flight);
        let mut slot = self.flight.lock();
        if result.is_err() {
            self.residency_state.store(UNLOADED, Ordering::SeqCst);
        }
        *slot = None;
        drop(slot);
        match &result {
            Err(ResidencyError::LoadFailed(error)) => {
                *self.load_failure.lock() = Some(error.clone())
            }
            Ok(()) => *self.load_failure.lock() = None,
            Err(_) => {}
        }
        result
    }

    fn load_and_install(&self, flight: &Flight) -> Result<(), ResidencyError> {
        let core = self
            .residency_core
            .as_ref()
            .ok_or(ResidencyError::Unavailable)?;
        let loader = core.loader.as_ref().ok_or(ResidencyError::Unavailable)?;
        let key = self.key();
        let estimate = loader
            .load_estimate(&key)
            .map_err(ResidencyError::LoadFailed)?
            .saturating_add(core.ledger.config.graph_overhead());
        let (reservation, slot) = self.admit_load(core, estimate, flight)?;
        // A load that failed because its graph was deleted meanwhile (its
        // files removed) reports the deletion, not a load to retry.
        let state = loader.load(&key).map_err(|error| {
            let deleted = self.lifecycle.load(Ordering::SeqCst) != ACTIVE;
            if deleted {
                ResidencyError::Deleted
            } else {
                ResidencyError::LoadFailed(error)
            }
        })?;
        let settled = core.settled_bytes(&state);
        let mut guard = self.slot.write();
        if self.lifecycle.load(Ordering::SeqCst) != ACTIVE {
            drop(guard);
            drop(state);
            return Err(ResidencyError::Deleted);
        }
        guard.state = Some(state);
        let now = core.now_ms();
        self.loaded_at.store(now, Ordering::Relaxed);
        self.last_used.store(now, Ordering::Relaxed);
        self.residency_state.store(RESIDENT, Ordering::SeqCst);
        core.ledger.settle(&self.ledger_account(), settled);
        drop(guard);
        drop((reservation, slot));
        Ok(())
    }

    /// Waits in the load queue for a load slot and a reservation of
    /// `bytes`, evicting other inactive graphs when they do not fit (ADR
    /// 0020 decisions 5 and 7), until the flight's latest deadline.
    fn admit_load(
        &self,
        core: &ResidencyCore<S>,
        bytes: u64,
        flight: &Flight,
    ) -> Result<(Reservation, crate::budget::LoadSlot), ResidencyError> {
        let ledger = &core.ledger;
        let account = self.ledger_account();
        if let Some(scope) = ledger.too_large(&account, bytes) {
            return Err(ResidencyError::TooLarge(scope));
        }
        let ticket = ledger.enqueue().ok_or(ResidencyError::Busy)?;
        loop {
            let mut state = ledger.lock();
            if !ticket.may_start(&state) {
                if !wait_for_flight(ledger, &mut state, flight) {
                    return Err(ResidencyError::Busy);
                }
                continue;
            }
            match ledger.try_reserve_locked(&mut state, &account, bytes) {
                Ok(reservation) => {
                    let slot = ticket.start(&mut state);
                    return Ok((reservation, slot));
                }
                Err(refusal) => {
                    // `too_large` refused these bytes before the loop.
                    debug_assert!(!refusal.alone);
                    let seen = state.changes();
                    let (need, tenant) = match refusal.scope {
                        BudgetScope::Tenant => (
                            state
                                .tenant_total(&self.tenant)
                                .saturating_add(bytes)
                                .saturating_sub(ledger.budgets().map_or(0, |b| b.tenant())),
                            Some(self.tenant.clone()),
                        ),
                        _ => (
                            state
                                .global_total()
                                .saturating_add(bytes)
                                .saturating_sub(ledger.budgets().map_or(0, |b| b.global())),
                            None,
                        ),
                    };
                    let reserved = match &tenant {
                        Some(tenant) => state.tenant_reserved(tenant),
                        None => state.global_reserved(),
                    };
                    drop(state);
                    // Each refusal gets an eviction pass: the next refusal may
                    // concern another scope (tenant first, then global). The
                    // loop continues only after freed bytes, so it ends.
                    let cells = self.registry_cells();
                    let mut report =
                        evict(core, &cells, tenant.as_ref(), Some(&self.id), need, false);
                    if report.freed_bytes < need {
                        report += evict(
                            core,
                            &cells,
                            tenant.as_ref(),
                            Some(&self.id),
                            need - report.freed_bytes,
                            true,
                        );
                    }
                    if report.freed_bytes > 0 {
                        continue;
                    }
                    // Could anything still free room? Resident bounded graphs
                    // that are pinned now may become inactive, and
                    // reservations of work in progress are given back.
                    let freeable =
                        freeable_bytes(core, &self.registry_cells(), tenant.as_ref(), &self.id)
                            .saturating_add(reserved);
                    if freeable < need {
                        return Err(ResidencyError::Busy);
                    }
                    let mut state = ledger.lock();
                    // A change since the refusal (the lock was released
                    // meanwhile) is checked again instead of waited for.
                    if state.changes() == seen && !wait_for_flight(ledger, &mut state, flight) {
                        return Err(ResidencyError::Busy);
                    }
                }
            }
        }
    }

    /// Steps 1 to 3 of the unload protocol (module documentation), adding
    /// what it did to `report`. A graph whose deletion began meanwhile is
    /// left to its removal.
    ///
    /// The graph was chosen from a snapshot, so it is checked again once
    /// step 1 holds it in `UNLOADING`: still `eligible` (a graph unloaded
    /// and loaded again since the snapshot is within its cooldown again),
    /// then, under its read lock, still inactive (no pin) and recoverable
    /// (active, not failed). Any check that fails gives the graph back.
    fn try_unload(
        &self,
        core: &ResidencyCore<S>,
        loader: &dyn GraphLoader<S>,
        eligible: &dyn Fn(&Self) -> bool,
        report: &mut EvictionReport,
    ) {
        // Unique, so the exchanges below fail once a job cancelled this
        // eviction, even if another one marked the graph since.
        let marker = core.next_marker.fetch_add(1, Ordering::SeqCst);
        if self
            .residency_state
            .compare_exchange(RESIDENT, marker, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }
        let revert = || {
            // Fails only if a job already cancelled the eviction.
            let _ = self.residency_state.compare_exchange(
                marker,
                RESIDENT,
                Ordering::SeqCst,
                Ordering::SeqCst,
            );
        };
        if !eligible(self) {
            revert();
            return;
        }
        {
            let guard = self.slot.read();
            // Pinned, being deleted or failed: never unloaded. A resident
            // graph of an active cell always has its state.
            let state = match guard.state.as_ref() {
                Some(state)
                    if self.pin_count() == 0
                        && self.lifecycle.load(Ordering::SeqCst) == ACTIVE
                        && !guard.failed
                        && !self.failed_flag() =>
                {
                    state
                }
                _ => {
                    drop(guard);
                    revert();
                    return;
                }
            };
            if loader.prepare_unload(&self.key(), state).is_err() {
                drop(guard);
                revert();
                report.prepare_failures += 1;
                return;
            }
        }
        let taken = {
            let mut guard = self.slot.write();
            if self.lifecycle.load(Ordering::SeqCst) != ACTIVE {
                // Being deleted: removal drops the state and its bytes.
                drop(guard);
                revert();
                return;
            }
            if self
                .residency_state
                .compare_exchange(marker, UNLOADED, Ordering::SeqCst, Ordering::SeqCst)
                .is_err()
            {
                return;
            }
            let freed = core.ledger.lock().graph_settled(&self.id);
            core.ledger.settle(&self.ledger_account(), 0);
            report.unloaded += 1;
            report.freed_bytes += freed;
            guard.state.take()
        };
        drop(taken);
    }
}

/// Waits for a change of the ledger until the flight's latest deadline,
/// which jobs joining meanwhile may extend. `false` once that deadline has
/// passed with no change.
fn wait_for_flight(
    ledger: &Ledger,
    state: &mut parking_lot::MutexGuard<'_, crate::budget::LedgerState>,
    flight: &Flight,
) -> bool {
    loop {
        let deadline = flight.deadline();
        if ledger.wait_until(state, deadline) {
            return true;
        }
        if flight.deadline() <= deadline {
            return false;
        }
    }
}

/// Whether `cell` is selected for eviction. `try_unload` then checks its
/// residency state, pins, lifecycle and failure, which can change at any
/// time.
fn candidate<S>(
    core: &ResidencyCore<S>,
    cell: &GraphCell<S>,
    tenant: Option<&TenantId>,
    exclude: Option<&GraphId>,
    ignore_cooldown: bool,
) -> bool {
    let cooldown = u64::try_from(core.ledger.config.cooldown().as_millis()).unwrap_or(u64::MAX);
    cell.residency == Residency::Bounded
        && tenant.is_none_or(|tenant| cell.tenant == *tenant)
        && exclude.is_none_or(|id| cell.id != *id)
        && (ignore_cooldown
            || core
                .now_ms()
                .saturating_sub(cell.loaded_at.load(Ordering::Relaxed))
                >= cooldown)
}

/// Evicts inactive `bounded` graphs, least recently used first, until
/// `need` settled bytes are freed or no candidate is left. Only graphs of
/// `tenant` if given; never `exclude`. Graphs within their cooldown are
/// skipped unless `ignore_cooldown` (last resort).
pub(crate) fn evict<S>(
    core: &ResidencyCore<S>,
    cells: &[Arc<GraphCell<S>>],
    tenant: Option<&TenantId>,
    exclude: Option<&GraphId>,
    need: u64,
    ignore_cooldown: bool,
) -> EvictionReport {
    let mut report = EvictionReport::default();
    let Some(loader) = core.loader.as_deref() else {
        return report;
    };
    if need == 0 || core.ledger.budgets().is_none() {
        return report;
    }
    let eligible = |cell: &GraphCell<S>| candidate(core, cell, tenant, exclude, ignore_cooldown);
    // Jobs keep updating `last_used` on other threads, so each key is read
    // once before sorting: a sort whose comparisons read the live value
    // sees an order that changes under it, which `sort` may answer with a
    // panic (#188). The order is a snapshot; `try_unload` checks each
    // graph again before unloading it.
    let mut candidates: Vec<(u64, &Arc<GraphCell<S>>)> = cells
        .iter()
        .filter(|cell| eligible(cell))
        .map(|cell| (cell.last_used.load(Ordering::Relaxed), cell))
        .collect();
    candidates.sort_unstable_by_key(|(last_used, _)| *last_used);
    for (_, cell) in candidates {
        if report.freed_bytes >= need {
            break;
        }
        cell.try_unload(core, loader, &eligible, &mut report);
    }
    if report.freed_bytes > 0 {
        core.ledger.notify();
    }
    report
}

/// Settled bytes that eviction could ever give back in a scope: resident
/// `bounded` graphs that have not failed, pinned or not, except `exclude`.
fn freeable_bytes<S>(
    core: &ResidencyCore<S>,
    cells: &[Arc<GraphCell<S>>],
    tenant: Option<&TenantId>,
    exclude: &GraphId,
) -> u64 {
    let state = core.ledger.lock();
    cells
        .iter()
        .filter(|cell| {
            cell.residency == Residency::Bounded
                && matches!(
                    cell.residency_state.load(Ordering::SeqCst),
                    RESIDENT | UNLOADING..
                )
                && cell.lifecycle.load(Ordering::SeqCst) == ACTIVE
                && !cell.failed_flag()
                && tenant.is_none_or(|tenant| cell.tenant == *tenant)
                && cell.id != *exclude
        })
        .map(|cell| state.graph_settled(&cell.id))
        .fold(0_u64, u64::saturating_add)
}

#[cfg(test)]
mod tests {
    //! Overlapping evictions of one graph (#468). Each interleaving is
    //! driven by the loader hook and the graph lock: a step starts only once
    //! the previous one is observed, so no timing is involved.

    use std::sync::mpsc;
    use std::time::Duration;

    use parking_lot::RwLockWriteGuard;

    use super::*;
    use crate::{
        AdmissionLimits, GraphHandle, GraphRecord, Job, Lane, MemoryBudgets, ResidencyConfig,
        Runtime, RuntimeConfig,
    };

    /// A graph of 95 accounted bytes that counts its writes.
    struct State {
        revision: u64,
    }

    impl Footprint for State {
        fn accounted_bytes(&self) -> u64 {
            95
        }
    }

    /// Saves the revision when an unload is prepared and loads the saved
    /// one, like the snapshots of an `external/snapshot` graph. The first
    /// preparation reports that it saved, then waits to be let go.
    struct Snapshots {
        saved: AtomicU64,
        first: Mutex<Option<(mpsc::Sender<()>, mpsc::Receiver<()>)>>,
    }

    impl GraphLoader<State> for Snapshots {
        fn load_estimate(&self, _: &GraphKey) -> Result<u64, LoadError> {
            Ok(95)
        }

        fn load(&self, _: &GraphKey) -> Result<State, LoadError> {
            Ok(State {
                revision: self.saved.load(Ordering::SeqCst),
            })
        }

        fn prepare_unload(&self, _: &GraphKey, state: &State) -> Result<(), LoadError> {
            self.saved.store(state.revision, Ordering::SeqCst);
            let first = self.first.lock().take();
            if let Some((saved, go)) = first {
                saved.send(()).unwrap();
                go.recv().unwrap();
            }
            Ok(())
        }
    }

    /// A resident graph over the high watermark whose first eviction, on its
    /// own thread, has prepared the unload and waits for `go`.
    struct Evicting {
        runtime: Runtime<State>,
        graph: GraphHandle<State>,
        first: std::thread::JoinHandle<EvictionReport>,
        go: mpsc::Sender<()>,
    }

    fn evicting() -> Evicting {
        let config = ResidencyConfig::default()
            .with_budgets(MemoryBudgets::new(100).unwrap())
            .with_graph_overhead(0)
            .with_cooldown(Duration::ZERO)
            .with_watermarks(90, 50)
            .unwrap();
        let (saved, prepared) = mpsc::channel();
        let (go, gone) = mpsc::channel();
        let loader = Arc::new(Snapshots {
            saved: AtomicU64::new(0),
            first: Mutex::new(Some((saved, gone))),
        });
        let runtime = Runtime::with_residency(RuntimeConfig::default(), config, Some(loader));
        let (tenant, id) = (TenantId::new("a").unwrap(), GraphId::generate().unwrap());
        let limits = AdmissionLimits::new(16, 2, 1).unwrap();
        runtime
            .register_unloaded(&tenant, id.clone(), limits, GraphRecord::new(0))
            .unwrap();
        drop(resident_job(&runtime.get(&tenant, &id).unwrap()));
        let first = evict_on_a_thread(&runtime);
        prepared.recv().unwrap();
        // Taken only now: a handle is a pin, and the eviction checked them.
        let graph = runtime.get(&tenant, &id).unwrap();
        Evicting {
            runtime,
            graph,
            first,
            go,
        }
    }

    fn evict_on_a_thread(runtime: &Runtime<State>) -> std::thread::JoinHandle<EvictionReport> {
        let runtime = runtime.clone();
        std::thread::spawn(move || runtime.evict_to_low_watermark())
    }

    /// A job that made the graph resident, cancelling an eviction.
    fn resident_job(graph: &GraphHandle<State>) -> Job<State> {
        let job = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(graph.admit(Lane::Shared).unwrap().start());
        job.ensure_resident(Instant::now() + Duration::from_secs(60))
            .unwrap();
        job
    }

    fn wait_until(condition: impl Fn() -> bool) {
        while !condition() {
            std::thread::yield_now();
        }
    }

    /// With the graph lock held shared by the caller and the first eviction
    /// let go: waits until that eviction queues for the write lock, its last
    /// step, then starts a second one and waits until it marks the graph.
    /// The second then waits for the lock behind the first.
    fn overlap(
        runtime: &Runtime<State>,
        cell: &GraphCell<State>,
    ) -> std::thread::JoinHandle<EvictionReport> {
        wait_until(|| cell.slot.try_read().is_none());
        let second = evict_on_a_thread(runtime);
        wait_until(|| {
            state_of(cell.residency_state.load(Ordering::SeqCst)) == ResidencyState::Unloading
        });
        second
    }

    #[test]
    fn a_cancelled_eviction_never_unloads_a_pinned_graph_marked_by_another() {
        let Evicting {
            runtime,
            graph,
            first,
            go,
        } = evicting();
        let job = resident_job(&graph);
        let second = job
            .read(&(), |_| {
                go.send(()).unwrap();
                overlap(&runtime, graph.cell())
            })
            .unwrap();
        let unloaded = first.join().unwrap().unloaded + second.join().unwrap().unloaded;
        assert_eq!(
            job.read(&(), |state| state.revision),
            Ok(0),
            "a job holding a pin lost the state"
        );
        assert_eq!(unloaded, 0);
        assert_eq!(graph.residency_state(), ResidencyState::Resident);
    }

    #[test]
    fn a_write_after_a_cancelled_preparation_survives_the_next_unload() {
        let Evicting {
            runtime,
            graph,
            first,
            go,
        } = evicting();
        let (tenant, id) = (graph.tenant().clone(), graph.id().clone());
        let cell = Arc::clone(resident_job(&graph).cell());
        // The write queues for the lock before the first eviction does.
        let writer = {
            let job = resident_job(&graph);
            let runtime = runtime.clone();
            std::thread::spawn(move || {
                let cell = Arc::clone(job.cell());
                let mut guard = cell.slot.write();
                guard.state.as_mut().expect("resident").revision += 1;
                // The write is done and its job ends. Keeping the lock shared
                // holds both evictions at their next step.
                let guard = RwLockWriteGuard::downgrade(guard);
                drop(job);
                let second = overlap(&runtime, &cell);
                drop(guard);
                second
            })
        };
        wait_until(|| cell.slot.try_read().is_none());
        drop(graph);
        go.send(()).unwrap();
        let second = writer.join().unwrap();
        let unloaded = first.join().unwrap().unloaded + second.join().unwrap().unloaded;
        assert_eq!(unloaded, 1);
        let job = resident_job(&runtime.get(&tenant, &id).unwrap());
        assert_eq!(
            job.read(&(), |state| state.revision),
            Ok(1),
            "an applied write was lost by the unload"
        );
    }
}
