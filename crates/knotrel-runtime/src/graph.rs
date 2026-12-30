//! One registered graph: its lock, fail-stop flag, lifecycle, pins and
//! admission lanes.
//!
//! # Pin protocol
//!
//! Every [`GraphHandle`] and every admitted job holds one *pin*, a count in
//! [`GraphCell::pins`]. A graph is removed (its state dropped and its registry
//! entry erased) only when it is `Deleting` **and** its pin count is zero, so
//! no handle or worker can observe a removed graph, and a worker that keeps
//! running after its caller gave up (an HTTP timeout) keeps the graph alive.
//!
//! All pin and lifecycle accesses are `SeqCst`. Correctness argument:
//! acquiring a fresh pin (from the registry) increments the count *then*
//! reads the lifecycle; `delete` writes `Deleting` *then* reads the count.
//! In the single total order of `SeqCst` operations, either the pin's
//! lifecycle read follows the `Deleting` write (the pin sees `Deleting`, gives
//! itself back and fails) or the `delete`'s count read follows the increment
//! (it sees a pin and leaves removal to the last release). Releasing a pin
//! decrements *then* reads the lifecycle, so whichever of "last release" and
//! "`Deleting` written" comes second in that order observes both and removes
//! the graph. Removal can be attempted twice (by `delete` and by a racing
//! release that both observe zero); [`GraphCell::finalized`] makes it run
//! exactly once. Pins cloned from an existing pin need no check: the count is
//! already positive, so removal cannot happen meanwhile.

use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};

use parking_lot::RwLock;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::budget::{BudgetScope, Reservation};
use crate::deletion::DrainSignal;
use crate::fence::{FencedError, Fencing, Refusal, Ticket};
use crate::id::{GraphId, TenantId};
use crate::record::GraphRecord;
use crate::registry::RegistryInner;
use crate::residency::{
    self, Flight, Growth, LoadError, MemoryError, Residency, ResidencyCore, ResidencyError,
    ResidencyState, WriteError,
};
use crate::tenant::TenantAccount;
use crate::{ImportPermit, LimitError};

/// An admission lane of one graph.
///
/// Each lane has its own permits, so a full lane refuses only its own work:
/// query load can never refuse feeder work, and lease renewal (the control
/// lane) never waits for a burst of feeder data. Lanes only gate admission;
/// admitted jobs of every lane share the graph's lock.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Lane {
    /// Queries, statistics, inspection and standalone mutations.
    Shared,
    /// Feeder events, barriers and gap declarations.
    FeederData,
    /// Feeder session registration and heartbeats.
    FeederControl,
}

impl Lane {
    /// Every lane.
    pub const ALL: [Self; 3] = [Self::Shared, Self::FeederData, Self::FeederControl];

    const fn index(self) -> usize {
        match self {
            Self::Shared => 0,
            Self::FeederData => 1,
            Self::FeederControl => 2,
        }
    }
}

/// Admission limits of one graph: the permits of each [`Lane`] and the
/// optional query limiter.
///
/// A lane's permits bound its queued plus running jobs. Zero permits are
/// allowed and refuse every job of that lane. The query limiter, when set,
/// bounds how many admitted all-query jobs run at once; further ones wait
/// for a slot ([`Admitted::acquire_query_slot`]).
///
/// # Examples
///
/// ```
/// use knotrel_runtime::{AdmissionLimits, Lane};
///
/// let limits = AdmissionLimits::new(32, 4, 2)?.with_max_concurrent_queries(Some(4))?;
/// assert_eq!(limits.capacity(Lane::Shared), 32);
/// assert_eq!(limits.max_concurrent_queries(), Some(4));
/// # Ok::<(), knotrel_runtime::LimitError>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AdmissionLimits {
    capacities: [usize; 3],
    max_concurrent_queries: Option<usize>,
}

impl AdmissionLimits {
    /// Largest number of permits of a lane or of the query limiter.
    pub const MAX_PERMITS: usize = Semaphore::MAX_PERMITS;

    /// Limits with the given lane permits and no query limiter.
    ///
    /// # Errors
    ///
    /// [`LimitError::TooManyPermits`] if a value exceeds [`Self::MAX_PERMITS`].
    pub fn new(
        shared: usize,
        feeder_data: usize,
        feeder_control: usize,
    ) -> Result<Self, LimitError> {
        let capacities = [shared, feeder_data, feeder_control];
        if capacities
            .iter()
            .any(|&permits| permits > Self::MAX_PERMITS)
        {
            return Err(LimitError::TooManyPermits);
        }
        Ok(Self {
            capacities,
            max_concurrent_queries: None,
        })
    }

    /// Sets (`Some`) or removes (`None`) the query limiter.
    ///
    /// # Errors
    ///
    /// [`LimitError::ZeroQueryLimit`] for `Some(0)`, which would block every
    /// query forever; [`LimitError::TooManyPermits`] above
    /// [`Self::MAX_PERMITS`].
    pub fn with_max_concurrent_queries(mut self, limit: Option<usize>) -> Result<Self, LimitError> {
        match limit {
            Some(0) => return Err(LimitError::ZeroQueryLimit),
            Some(limit) if limit > Self::MAX_PERMITS => return Err(LimitError::TooManyPermits),
            _ => {}
        }
        self.max_concurrent_queries = limit;
        Ok(self)
    }

    /// The permits of `lane`.
    pub fn capacity(&self, lane: Lane) -> usize {
        self.capacities[lane.index()]
    }

    /// The query limiter's slots, if configured.
    pub fn max_concurrent_queries(&self) -> Option<usize> {
        self.max_concurrent_queries
    }
}

/// The lifecycle status of a graph.
///
/// `Loading` → `Active` when its state is installed; `Active` → `Failed` when
/// a worker panics; any status → `Deleting` on deletion, after which the graph
/// is removed once no handle or worker pins it. Whether its state is in
/// memory is a separate property, [`ResidencyState`]: a `bounded` graph may
/// be unloaded and loaded again while `Active`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum GraphStatus {
    /// Registered; its state is being constructed. Admission answers
    /// [`AdmitError::Loading`].
    Loading,
    /// Serving.
    Active,
    /// A worker panicked; the graph refuses all work until deleted
    /// (per-graph fail-stop). Other graphs are unaffected.
    Failed,
    /// Deletion requested: new work is refused, admitted work finishes, and
    /// the graph is removed when the last pin is released.
    Deleting,
    /// The graph's copy is quarantined ([`GraphHandle::quarantine`], ADR
    /// 0026 decision 5): it is never served; every admission and job is
    /// refused with [`Refusal::Quarantined`]. Reported in preference to
    /// every status but `Deleting`.
    Quarantined,
}

/// Why a job was not admitted. Nothing ran.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum AdmitError {
    /// Every permit of the lane is taken.
    Busy(Lane),
    /// The graph has failed (a worker panicked).
    Unavailable,
    /// The graph's state is still being constructed.
    Loading,
    /// The graph is being deleted.
    Deleting,
    /// The owning tenant has its quota of pending jobs over all its graphs.
    TenantQuota,
    /// Ownership fencing refused the graph ([`crate::Runtime::enable_fencing`]),
    /// or its copy is quarantined.
    Fenced(Refusal),
}

impl std::fmt::Display for AdmitError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Busy(lane) => write!(f, "admission lane {lane:?} is full"),
            Self::Unavailable => f.write_str("graph has failed"),
            Self::Loading => f.write_str("graph is loading"),
            Self::Deleting => f.write_str("graph is being deleted"),
            Self::TenantQuota => f.write_str("tenant pending-job quota reached"),
            Self::Fenced(refusal) => write!(f, "{refusal}"),
        }
    }
}

impl std::error::Error for AdmitError {}

/// A job found the graph failed when it acquired the lock, and did not run.
///
/// Also returned when a job races with a worker panic: the panicking worker
/// marks the graph failed before it releases the lock, so every job that
/// acquires the lock afterwards is refused.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GraphUnavailable;

impl std::fmt::Display for GraphUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("graph has failed")
    }
}

impl std::error::Error for GraphUnavailable {}

/// Callbacks around the graph lock acquisition of a job, for timing and test
/// instrumentation. Every method defaults to doing nothing; `()` implements
/// the trait.
///
/// `lock_released` runs after the lock is released, also when the job
/// unwinds or is refused, and also if `before_lock` itself unwinds.
pub trait LockObserver {
    /// Called immediately before the lock is requested.
    fn before_lock(&self) {}
    /// Called immediately after the lock is acquired.
    fn lock_acquired(&self) {}
    /// Called after the lock is released.
    fn lock_released(&self) {}
}

impl LockObserver for () {}

pub(crate) const LOADING: u8 = 0;
pub(crate) const ACTIVE: u8 = 1;
pub(crate) const DELETING: u8 = 2;

/// The state under the graph lock.
pub(crate) struct Slot<S> {
    /// Set by a writer before its work and cleared only when the work
    /// returns, while still holding the lock: a writer that unwinds leaves it
    /// set, and `parking_lot` does not poison, so this bit is what keeps
    /// queued jobs away from a half-mutated state.
    pub(crate) failed: bool,
    /// `None` while loading, while unloaded and after removal.
    pub(crate) state: Option<S>,
}

/// Everything the registry keeps for one graph.
pub(crate) struct GraphCell<S> {
    pub(crate) id: GraphId,
    pub(crate) tenant: TenantId,
    /// `LOADING`, `ACTIVE` or `DELETING`.
    pub(crate) lifecycle: AtomicU8,
    /// Lock-free mirror of a failure, readable without the lock (readiness).
    /// Once set it is never cleared.
    pub(crate) failed: AtomicBool,
    /// See the module documentation.
    pins: AtomicUsize,
    /// Set by the one call that removes the graph.
    finalized: AtomicBool,
    pub(crate) slot: RwLock<Slot<S>>,
    lanes: [Arc<Semaphore>; 3],
    limits: AdmissionLimits,
    query_limiter: Option<Arc<Semaphore>>,
    registry: Weak<RegistryInner<S>>,
    pub(crate) drained: Arc<DrainSignal>,
    /// The owning tenant's quotas; `None` only for the default graph.
    account: Option<Arc<TenantAccount>>,
    /// The descriptive record; changed only through
    /// [`Runtime::update_record`](crate::Runtime::update_record).
    pub(crate) record: parking_lot::Mutex<GraphRecord>,
    /// Fixed at creation.
    pub(crate) residency: Residency,
    /// `residency::{RESIDENT, UNLOADED, LOADING}` or the marker of the
    /// eviction unloading the graph; see the unload protocol in
    /// `residency.rs`. Always `RESIDENT` for a `Resident` graph.
    pub(crate) residency_state: AtomicU64,
    /// Milliseconds since the runtime started, at the last job that made
    /// the graph resident (least recently used order).
    pub(crate) last_used: AtomicU64,
    /// Milliseconds since the runtime started, at the last load (cooldown).
    pub(crate) loaded_at: AtomicU64,
    /// The load in flight, shared by concurrent jobs.
    pub(crate) flight: parking_lot::Mutex<Option<Arc<Flight>>>,
    /// The error of the last load, cleared by a successful one.
    pub(crate) load_failure: parking_lot::Mutex<Option<LoadError>>,
    /// `None` when the runtime has no residency.
    pub(crate) residency_core: Option<Arc<ResidencyCore<S>>>,
    /// Writes waiting for a group commit ([`Job::write_group`]), in
    /// admission order, and the turn to run them.
    pub(crate) group: crate::commit::Group<S>,
    /// Ownership fencing (`fence.rs`); `None` for the default graph and in
    /// a runtime without fencing.
    fencing: Option<Fencing>,
    /// Set once by [`GraphHandle::quarantine`]; never cleared.
    quarantined: AtomicBool,
    /// Why the graph is withheld for replication: [`WITHHELD`] and
    /// [`BLOCKED_COMMIT`]; 0 when it is not.
    withheld: AtomicU8,
}

/// The embedder withholds the graph ([`GraphHandle::withhold`]).
const WITHHELD: u8 = 1;
/// A run holds the exclusive lock while its commit is blocked.
const BLOCKED_COMMIT: u8 = 2;

/// Whether a graph can still commit under a lease accepted earlier.
pub(crate) enum Standing {
    /// Yes, and this is the lease now.
    Valid(Ticket),
    /// The claim is the same, but the lease must be renewed first.
    Lapsed,
    /// No: the claim is lost, or the graph is failed, quarantined or deleted.
    Lost,
}

/// How a cell starts.
pub(crate) struct CellInit<S> {
    pub(crate) state: Option<S>,
    pub(crate) residency: Residency,
    /// Registered `Active` with no state, to be loaded on demand.
    pub(crate) unloaded: bool,
    pub(crate) residency_core: Option<Arc<ResidencyCore<S>>>,
    /// Fencing of the graph; `None` for the default graph.
    pub(crate) fencing: Option<Fencing>,
}

/// What a job's critical section did (shared by every write and read path).
pub(crate) enum Outcome<R, E> {
    /// The work ran; the ticket is the lease the lock check accepted.
    Ran(R, Ticket),
    /// The reservation was refused; the work did not run.
    NotReserved(E),
    /// Fencing refused the graph under the lock; the work did not run.
    Refused(Refusal),
    /// The graph has failed or holds no state; the work did not run.
    Unavailable,
}

impl<S> GraphCell<S> {
    pub(crate) fn new(
        id: GraphId,
        tenant: TenantId,
        limits: AdmissionLimits,
        registry: Weak<RegistryInner<S>>,
        init: CellInit<S>,
        account: Option<Arc<TenantAccount>>,
        record: GraphRecord,
    ) -> Self {
        let CellInit {
            state,
            residency,
            unloaded,
            residency_core,
            fencing,
        } = init;
        let now = residency_core.as_ref().map_or(0, |core| core.now_ms());
        Self {
            id,
            tenant,
            lifecycle: AtomicU8::new(if state.is_some() || unloaded {
                ACTIVE
            } else {
                LOADING
            }),
            failed: AtomicBool::new(false),
            pins: AtomicUsize::new(0),
            finalized: AtomicBool::new(false),
            slot: RwLock::new(Slot {
                failed: false,
                state,
            }),
            lanes: Lane::ALL.map(|lane| Arc::new(Semaphore::new(limits.capacity(lane)))),
            limits,
            query_limiter: limits
                .max_concurrent_queries()
                .map(|limit| Arc::new(Semaphore::new(limit))),
            registry,
            drained: Arc::new(DrainSignal::default()),
            account,
            record: parking_lot::Mutex::new(record),
            residency,
            residency_state: AtomicU64::new(if unloaded {
                residency::UNLOADED
            } else {
                residency::RESIDENT
            }),
            last_used: AtomicU64::new(now),
            loaded_at: AtomicU64::new(now),
            flight: parking_lot::Mutex::new(None),
            load_failure: parking_lot::Mutex::new(None),
            residency_core,
            group: crate::commit::Group::default(),
            fencing,
            quarantined: AtomicBool::new(false),
            withheld: AtomicU8::new(0),
        }
    }

    /// The fence check at admission and under the lock (`fence.rs`): the
    /// accepted lease, `None` for an unfenced graph, or the refusal.
    pub(crate) fn fence_check(&self) -> Result<Ticket, Refusal> {
        self.fence_check_except(0)
    }

    /// [`Self::fence_check`], whatever the reasons `ignored` say.
    fn fence_check_except(&self, ignored: u8) -> Result<Ticket, Refusal> {
        if self.quarantined.load(Ordering::Acquire) {
            return Err(Refusal::Quarantined);
        }
        let ticket = match &self.fencing {
            None => None,
            Some(fencing) => Some(fencing.check(&self.id)?),
        };
        if self.withheld.load(Ordering::Acquire) & !ignored != 0 {
            return Err(Refusal::Unreplicated);
        }
        Ok(ticket)
    }

    /// [`Self::fence_check`] for a run of queued writes on `state`.
    pub(crate) fn fence_check_write(&self, state: &S) -> Result<Ticket, Refusal>
    where
        S: crate::commit::GroupCommit,
    {
        let ticket = self.fence_check()?;
        if state.accepts_writes() {
            Ok(ticket)
        } else {
            Err(Refusal::Unreplicated)
        }
    }

    /// Whether a run that started under `ticket` can still commit.
    pub(crate) fn standing(&self, ticket: Ticket) -> Standing {
        if self.quarantined.load(Ordering::Acquire)
            || self.failed_flag()
            || self.lifecycle.load(Ordering::Acquire) == DELETING
        {
            return Standing::Lost;
        }
        let (Some(fencing), Some(accepted)) = (&self.fencing, ticket) else {
            return Standing::Valid(ticket);
        };
        match fencing.check(&self.id) {
            Ok(lease) if lease.epoch == accepted.epoch => Standing::Valid(Some(lease)),
            Err(Refusal::DeadlinePassed) => Standing::Lapsed,
            // An ownership that cannot be answered has lost its lease, and
            // the claim with it.
            _ => Standing::Lost,
        }
    }

    /// Refuses new work, or no longer, because the commit of a locked run is
    /// blocked.
    pub(crate) fn withhold_for_commit(&self, blocked: bool) {
        self.set_withheld(BLOCKED_COMMIT, blocked);
    }

    fn set_withheld(&self, reason: u8, on: bool) {
        if on {
            self.withheld.fetch_or(reason, Ordering::AcqRel);
        } else {
            self.withheld.fetch_and(!reason, Ordering::AcqRel);
        }
    }

    /// The confirmation before an answer (`fence.rs`): `true` when the work
    /// that ran under `ticket` may be answered as done.
    pub(crate) fn confirm(&self, ticket: Ticket) -> bool {
        if self.quarantined.load(Ordering::Acquire) {
            return false;
        }
        match (ticket, &self.fencing) {
            (Some(accepted), Some(fencing)) => fencing.confirm(&self.id, accepted),
            _ => true,
        }
    }

    /// Whether the copy is quarantined. Lock-free.
    pub(crate) fn is_quarantined(&self) -> bool {
        self.quarantined.load(Ordering::Acquire)
    }

    /// Reserves a batch's `growth` (ADR 0023 decisions 1, 2 and 4); runs
    /// under the write lock. `None` when nothing needs reserving.
    pub(crate) fn reserve_growth(
        &self,
        growth: impl FnOnce() -> Growth,
    ) -> Result<Option<Reservation>, MemoryError> {
        let Some(core) = self.residency_core.as_ref() else {
            return Ok(None);
        };
        if core.ledger.budgets().is_none() {
            return Ok(None);
        }
        let growth = growth();
        if !growth.may_grow() {
            return Ok(None);
        }
        let account = self.ledger_account();
        match core.ledger.exceeded(&account) {
            Some(BudgetScope::Global) => return Err(MemoryError::Busy),
            Some(scope) => return Err(MemoryError::BudgetExceeded(scope)),
            None => {}
        }
        if growth.bytes() == 0 {
            return Ok(None);
        }
        core.ledger
            .try_reserve(&account, growth.bytes())
            .map(Some)
            .map_err(residency::memory_error)
    }

    /// Marks the graph failed; call it under the write lock so no later job
    /// observes the state (a failed durable commit, ADR 0019 decision 5).
    pub(crate) fn mark_failed(&self) {
        self.failed.store(true, Ordering::Release);
    }

    /// The lock-free failure flag.
    pub(crate) fn failed_flag(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    /// The current number of pins.
    pub(crate) fn pin_count(&self) -> usize {
        self.pins.load(Ordering::SeqCst)
    }

    /// Every registered cell of the runtime (empty once the runtime is gone).
    pub(crate) fn registry_cells(&self) -> Vec<Arc<Self>> {
        self.registry
            .upgrade()
            .map(|registry| registry.cells())
            .unwrap_or_default()
    }

    /// Sets the graph's settled bytes from `state`, if budgets are on.
    pub(crate) fn settle_from(&self, state: &S) {
        if let Some(core) = &self.residency_core
            && core.ledger.budgets().is_some()
        {
            core.ledger
                .settle(&self.ledger_account(), core.settled_bytes(state));
        }
    }

    pub(crate) fn account(&self) -> Option<&Arc<TenantAccount>> {
        self.account.as_ref()
    }

    /// Takes one of the tenant's pending-job slots, if it has quotas.
    fn take_pending(&self) -> Result<Option<OwnedSemaphorePermit>, AdmitError> {
        match &self.account {
            None => Ok(None),
            Some(account) => Arc::clone(&account.pending)
                .try_acquire_owned()
                .map(Some)
                .map_err(|_| AdmitError::TenantQuota),
        }
    }

    pub(crate) fn status(&self) -> GraphStatus {
        match self.lifecycle.load(Ordering::SeqCst) {
            DELETING => GraphStatus::Deleting,
            _ if self.is_quarantined() => GraphStatus::Quarantined,
            LOADING => GraphStatus::Loading,
            _ if self.failed.load(Ordering::Acquire) => GraphStatus::Failed,
            _ => GraphStatus::Active,
        }
    }

    /// Installs the constructed state; fails if deletion began meanwhile.
    pub(crate) fn install(&self, state: S) -> bool {
        {
            let mut guard = self.slot.write();
            self.settle_from(&state);
            guard.state = Some(state);
        }
        if self
            .lifecycle
            .compare_exchange(LOADING, ACTIVE, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            true
        } else {
            // Deleting: drop the state now rather than at removal.
            drop(self.slot.write().state.take());
            self.forget_bytes();
            false
        }
    }

    /// Enters `Deleting`. Returns false if it already was. Removes the graph
    /// at once if nothing pins it.
    pub(crate) fn begin_deletion(self: &Arc<Self>) -> bool {
        let first = self.mark_deleting();
        self.finalize_if_unpinned();
        first
    }

    /// Writes `Deleting`; returns whether this call did (first request).
    /// Takes no lock, so it may run under the record lock.
    pub(crate) fn mark_deleting(&self) -> bool {
        self.lifecycle.swap(DELETING, Ordering::SeqCst) != DELETING
    }

    /// The second half of [`Self::begin_deletion`]: removes the graph if no
    /// pin is left. Takes the registry lock, so it must not run under the
    /// record lock (listing takes the registry lock, then record locks).
    pub(crate) fn finalize_if_unpinned(self: &Arc<Self>) {
        if self.pins.load(Ordering::SeqCst) == 0 {
            self.finalize();
        }
    }

    /// Removes the graph once: drops its state, erases its registry entry
    /// and signals the drain.
    fn finalize(self: &Arc<Self>) {
        if self
            .finalized
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_err()
        {
            return;
        }
        drop(self.slot.write().state.take());
        self.forget_bytes();
        if let Some(registry) = self.registry.upgrade() {
            registry.remove(self);
        }
        self.drained.signal();
    }

    /// Gives back the graph's settled bytes (removed or deleted).
    fn forget_bytes(&self) {
        if let Some(core) = &self.residency_core {
            core.ledger.settle(&self.ledger_account(), 0);
        }
    }

    /// The exclusive lock, for a write outside the group commit. If a group
    /// is planned but not applied yet, a write now would make its plan wrong:
    /// it waits for that group's turn first (`commit.rs`).
    fn lock_exclusive(
        &self,
    ) -> (
        Option<crate::commit::Turn<'_, S>>,
        parking_lot::RwLockWriteGuard<'_, Slot<S>>,
    ) {
        let guard = self.slot.write();
        if !self.group.is_planned() {
            return (None, guard);
        }
        drop(guard);
        let turn = self.group.take_turn(|| false);
        (turn, self.slot.write())
    }

    /// Shared body of every write job without a reservation.
    fn run_write<R>(
        &self,
        observer: &impl LockObserver,
        work: impl FnOnce(&mut S) -> R,
    ) -> Outcome<R, std::convert::Infallible> {
        self.run_write_reserving(observer, |_| Ok(None), work)
    }

    fn run_write_reserving<R, E>(
        &self,
        observer: &impl LockObserver,
        reserve: impl FnOnce(&S) -> Result<Option<Reservation>, E>,
        work: impl FnOnce(&mut S) -> R,
    ) -> Outcome<R, E> {
        self.run_write_except(0, observer, reserve, work)
    }

    /// Shared body of every write job, with a reservation taken under the
    /// lock before the work ([ADR 0020 decision 5](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0020-memory-budgets-and-whole-graph-residency.md)).
    /// The fence is checked first, under the lock (ADR 0026 decision 4);
    /// then `reserve` runs on the unchanged state; if either refuses, `work`
    /// does not run. After `work` the graph's settled bytes are set from the
    /// state, then the reservation is given back (also if `work` unwinds).
    /// `ignored` are the reasons to withhold the graph that do not count.
    fn run_write_except<R, E>(
        &self,
        ignored: u8,
        observer: &impl LockObserver,
        reserve: impl FnOnce(&S) -> Result<Option<Reservation>, E>,
        work: impl FnOnce(&mut S) -> R,
    ) -> Outcome<R, E> {
        // Declared first so it runs last: after the guard is released.
        let _released = ReleaseNotice(observer);
        observer.before_lock();
        // Declared before the guard, so given back after the lock is released.
        let (_turn, mut guard) = self.lock_exclusive();
        observer.lock_acquired();
        if guard.failed || self.failed.load(Ordering::Acquire) {
            self.failed.store(true, Ordering::Release);
            return Outcome::Unavailable;
        }
        // Declared after the guard so it drops first: an unwinding writer
        // publishes the failure before the lock is released.
        let _marker = PanicMarker(&self.failed);
        let slot = &mut *guard;
        let Some(state) = slot.state.as_mut() else {
            return Outcome::Unavailable;
        };
        let ticket = match self.fence_check_except(ignored) {
            Ok(ticket) => ticket,
            Err(refusal) => return Outcome::Refused(refusal),
        };
        let _reservation = match reserve(state) {
            Ok(reservation) => reservation,
            Err(refused) => return Outcome::NotReserved(refused),
        };
        slot.failed = true;
        let result = work(state);
        self.settle_from(state);
        slot.failed = false;
        Outcome::Ran(result, ticket)
    }

    /// Shared body of every read job. Readers cannot write the `failed` bit
    /// under a shared guard; the panic marker stores the lock-free flag
    /// before the guard is released instead, and every job checks both.
    fn run_read<R>(
        &self,
        observer: &impl LockObserver,
        work: impl FnOnce(&S) -> R,
    ) -> Outcome<R, std::convert::Infallible> {
        let _released = ReleaseNotice(observer);
        observer.before_lock();
        let guard = self.slot.read();
        observer.lock_acquired();
        if guard.failed || self.failed.load(Ordering::Acquire) {
            self.failed.store(true, Ordering::Release);
            return Outcome::Unavailable;
        }
        let _marker = PanicMarker(&self.failed);
        let Some(state) = guard.state.as_ref() else {
            return Outcome::Unavailable;
        };
        let ticket = match self.fence_check() {
            Ok(ticket) => ticket,
            Err(refusal) => return Outcome::Refused(refusal),
        };
        Outcome::Ran(work(state), ticket)
    }

    /// Maps the outcome of a fenced job, confirming the lease after the
    /// work (`fence.rs`).
    fn fenced<R, E, F>(
        &self,
        outcome: Outcome<R, E>,
        unavailable: F,
        reserve: impl FnOnce(E) -> F,
    ) -> Result<R, FencedError<R, F>> {
        match outcome {
            Outcome::Ran(result, ticket) if self.confirm(ticket) => Ok(result),
            Outcome::Ran(result, _) => Err(FencedError::Unconfirmed(result)),
            Outcome::NotReserved(error) => Err(FencedError::Job(reserve(error))),
            Outcome::Refused(refusal) => Err(FencedError::Refused(refusal)),
            Outcome::Unavailable => Err(FencedError::Job(unavailable)),
        }
    }
}

/// Maps the outcome of a plain job: every refusal is `unavailable`.
fn plain<R, E, F>(
    outcome: Outcome<R, E>,
    unavailable: F,
    reserve: impl FnOnce(E) -> F,
) -> Result<R, F> {
    match outcome {
        Outcome::Ran(result, _) => Ok(result),
        Outcome::NotReserved(error) => Err(reserve(error)),
        Outcome::Refused(_) | Outcome::Unavailable => Err(unavailable),
    }
}

/// Calls [`LockObserver::lock_released`] when dropped.
pub(crate) struct ReleaseNotice<'a, O: LockObserver>(pub(crate) &'a O);

impl<O: LockObserver> Drop for ReleaseNotice<'_, O> {
    fn drop(&mut self) {
        self.0.lock_released();
    }
}

/// Marks the graph failed if dropped while unwinding.
pub(crate) struct PanicMarker<'a>(pub(crate) &'a AtomicBool);

impl Drop for PanicMarker<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.store(true, Ordering::Release);
        }
    }
}

/// One pin of a graph; see the module documentation.
pub(crate) struct Pin<S>(Arc<GraphCell<S>>);

impl<S> Pin<S> {
    /// Pins a graph found in the registry; `None` if it is being deleted.
    pub(crate) fn acquire(cell: Arc<GraphCell<S>>) -> Option<Self> {
        cell.pins.fetch_add(1, Ordering::SeqCst);
        // Constructed before the check so a failed attempt releases through
        // the same path (and may complete a removal).
        let pin = Self(cell);
        (pin.0.lifecycle.load(Ordering::SeqCst) != DELETING).then_some(pin)
    }

    /// Pins a graph that is being created (and is not yet visible).
    pub(crate) fn first(cell: Arc<GraphCell<S>>) -> Self {
        cell.pins.fetch_add(1, Ordering::SeqCst);
        Self(cell)
    }

    pub(crate) fn cell(&self) -> &Arc<GraphCell<S>> {
        &self.0
    }
}

impl<S> Clone for Pin<S> {
    fn clone(&self) -> Self {
        self.0.pins.fetch_add(1, Ordering::SeqCst);
        Self(Arc::clone(&self.0))
    }
}

impl<S> Drop for Pin<S> {
    fn drop(&mut self) {
        if self.0.pins.fetch_sub(1, Ordering::SeqCst) == 1 {
            if self.0.lifecycle.load(Ordering::SeqCst) == DELETING {
                self.0.finalize();
            } else if self.0.residency == Residency::Bounded
                && let Some(core) = &self.0.residency_core
            {
                // The graph became inactive: a load waiting for room may
                // now evict it.
                core.ledger.notify();
            }
        }
    }
}

/// A pinned graph: while a handle (or a job admitted from it) exists, the
/// graph is not removed, even after deletion was requested.
///
/// Cloning a handle adds a pin. Handles are cheap to clone (one atomic
/// increment and one reference count) and are `Send` and `Sync` when `S` is.
pub struct GraphHandle<S> {
    pin: Pin<S>,
}

impl<S> Clone for GraphHandle<S> {
    fn clone(&self) -> Self {
        Self {
            pin: self.pin.clone(),
        }
    }
}

impl<S> std::fmt::Debug for GraphHandle<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GraphHandle")
            .field("id", &self.id())
            .field("tenant", &self.tenant())
            .field("status", &self.status())
            .finish()
    }
}

impl<S> GraphHandle<S> {
    pub(crate) fn from_pin(pin: Pin<S>) -> Self {
        Self { pin }
    }

    pub(crate) fn cell(&self) -> &GraphCell<S> {
        self.pin.cell()
    }

    /// The graph's identifier.
    pub fn id(&self) -> &GraphId {
        &self.cell().id
    }

    /// The tenant that owns the graph.
    pub fn tenant(&self) -> &TenantId {
        &self.cell().tenant
    }

    /// The graph's admission limits.
    pub fn limits(&self) -> AdmissionLimits {
        self.cell().limits
    }

    /// A copy of the graph's descriptive record. Takes the record's own
    /// short lock, never the graph lock, so it does not wait for jobs.
    pub fn record(&self) -> GraphRecord {
        self.cell().record.lock().clone()
    }

    /// The current lifecycle status. Lock-free.
    pub fn status(&self) -> GraphStatus {
        self.cell().status()
    }

    /// The graph's residency, fixed at creation.
    pub fn residency(&self) -> Residency {
        self.cell().residency
    }

    /// Where the graph's state is now. Lock-free. A `Resident` graph, and
    /// every graph of a runtime without residency, is always
    /// [`ResidencyState::Resident`] once active.
    pub fn residency_state(&self) -> ResidencyState {
        residency::state_of(self.cell().residency_state.load(Ordering::SeqCst))
    }

    /// The graph's accounted bytes (settled plus reserved), or `None` when
    /// no budgets are set.
    pub fn accounted_bytes(&self) -> Option<u64> {
        let core = self.cell().residency_core.as_ref()?;
        core.ledger.budgets()?;
        Some(core.ledger.graph_total(&self.cell().id))
    }

    /// The error of the last load, if it failed; cleared by a successful
    /// load.
    pub fn load_failure(&self) -> Option<LoadError> {
        self.cell().load_failure.lock().clone()
    }

    /// Whether a worker panicked on this graph (or [`Self::fail`] was
    /// called). Lock-free; once true it stays true.
    pub fn is_failed(&self) -> bool {
        self.cell().failed.load(Ordering::Acquire)
    }

    /// Marks the graph failed: every later job is refused with
    /// [`GraphUnavailable`] and admission answers [`AdmitError::Unavailable`].
    ///
    /// The runtime calls this itself when a job panics while holding the
    /// lock. An embedder calls it when it loses a worker of this graph in a
    /// way the runtime cannot see, for example a panic outside the lock in
    /// work that belongs to the graph.
    pub fn fail(&self) {
        self.cell().failed.store(true, Ordering::Release);
    }

    /// Quarantines the graph's copy (ADR 0026 decision 5): from now on it
    /// is never served. Admission answers [`AdmitError::Fenced`] with
    /// [`Refusal::Quarantined`], every job is refused without running, a
    /// `*_fenced` job that already ran reports [`FencedError::Unconfirmed`],
    /// and the status is [`GraphStatus::Quarantined`]. Applies whether or
    /// not fencing is enabled, and is never cleared; deleting the graph is
    /// still possible. The runtime keeps no files: keeping the copy's files
    /// for the operator, and never adopting them, is the embedder's part.
    ///
    /// Returns `true` if this call quarantined the graph, `false` if it
    /// already was.
    ///
    /// # Examples
    ///
    /// ```
    /// use knotrel_runtime::{
    ///     AdmissionLimits, AdmitError, GraphStatus, Lane, Refusal, Runtime, RuntimeConfig,
    ///     TenantId,
    /// };
    ///
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let runtime: Runtime<u64> = Runtime::new(RuntimeConfig::default());
    /// let limits = AdmissionLimits::new(8, 0, 0)?;
    /// let graph = runtime.create(&TenantId::new("acme")?, limits, 0)?;
    /// assert!(graph.quarantine());
    /// assert_eq!(graph.status(), GraphStatus::Quarantined);
    /// assert_eq!(
    ///     graph.admit(Lane::Shared).unwrap_err(),
    ///     AdmitError::Fenced(Refusal::Quarantined)
    /// );
    /// assert!(graph.read_now(|nodes| *nodes).is_err());
    /// # Ok(())
    /// # }
    /// ```
    pub fn quarantine(&self) -> bool {
        !self.cell().quarantined.swap(true, Ordering::AcqRel)
    }

    /// Whether the graph's copy is quarantined ([`Self::quarantine`]).
    /// Lock-free.
    pub fn is_quarantined(&self) -> bool {
        self.cell().is_quarantined()
    }

    /// Refuses every new job on the graph with [`Refusal::Unreplicated`]
    /// while `withheld`: for a new leader that does not know yet which of the
    /// graph's records are committed (ADR 0056 decision 5). Jobs that hold
    /// the graph lock already are not affected.
    pub fn withhold(&self, withheld: bool) {
        self.cell().set_withheld(WITHHELD, withheld);
    }

    /// Runs `work` under the exclusive lock also while the graph is
    /// [withheld](Self::withhold), to prepare what its first jobs need. An
    /// unloaded `bounded` graph is loaded first, by `deadline`. Otherwise as
    /// [`Self::write_now`]; blocking.
    ///
    /// # Errors
    ///
    /// [`GraphUnavailable`] as for [`Self::write_now`], or if the graph
    /// cannot be loaded.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::{Duration, Instant};
    /// use knotrel_runtime::{AdmissionLimits, Lane, Runtime, RuntimeConfig, TenantId};
    ///
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let runtime: Runtime<u64> = Runtime::new(RuntimeConfig::default());
    /// let limits = AdmissionLimits::new(8, 0, 0)?;
    /// let graph = runtime.create(&TenantId::new("acme")?, limits, 0)?;
    /// graph.withhold(true);
    /// assert!(graph.write_now(|state| *state += 1).is_err());
    /// let deadline = Instant::now() + Duration::from_secs(1);
    /// graph.write_withheld(deadline, |state| *state += 1)?;
    /// graph.withhold(false);
    /// assert_eq!(graph.read_now(|state| *state)?, 1);
    /// assert!(graph.admit(Lane::Shared).is_ok());
    /// # Ok(())
    /// # }
    /// ```
    pub fn write_withheld<R>(
        &self,
        deadline: std::time::Instant,
        work: impl FnOnce(&mut S) -> R,
    ) -> Result<R, GraphUnavailable> {
        let cell = self.cell();
        cell.ensure_resident(deadline)
            .map_err(|_| GraphUnavailable)?;
        plain(
            cell.run_write_except(WITHHELD, &(), |_| Ok(None), work),
            GraphUnavailable,
            |never: std::convert::Infallible| match never {},
        )
    }

    /// Runs `rebuild` under the exclusive lock of a
    /// [failed](GraphStatus::Failed) graph, to put a state read again from
    /// its files in the place of the failed one. If it succeeds the graph is
    /// active again. Else, or if it panics, the graph stays failed, and this
    /// can be called again. `None`, without running it, if the graph has not
    /// failed or is being deleted. Blocking.
    ///
    /// Fencing is not checked: [withhold](Self::withhold) the graph first if
    /// its jobs must wait for more than the state.
    ///
    /// # Examples
    ///
    /// ```
    /// use knotrel_runtime::{AdmissionLimits, Runtime, RuntimeConfig, TenantId};
    ///
    /// # fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let runtime: Runtime<u64> = Runtime::new(RuntimeConfig::default());
    /// let limits = AdmissionLimits::new(8, 0, 0)?;
    /// let graph = runtime.create(&TenantId::new("acme")?, limits, 0)?;
    /// // Nothing to do for a graph that works.
    /// assert!(graph.rebuild_failed(|_| Ok::<_, ()>(())).is_none());
    /// # Ok(())
    /// # }
    /// ```
    pub fn rebuild_failed<E>(
        &self,
        rebuild: impl FnOnce(&mut S) -> Result<(), E>,
    ) -> Option<Result<(), E>> {
        let cell = self.cell();
        let (_turn, mut guard) = cell.lock_exclusive();
        let slot = &mut *guard;
        if !(slot.failed || cell.failed_flag()) || cell.lifecycle.load(Ordering::SeqCst) != ACTIVE {
            return None;
        }
        slot.failed = true;
        cell.mark_failed();
        let state = slot.state.as_mut()?;
        let rebuilt = rebuild(state);
        if rebuilt.is_ok() {
            cell.settle_from(state);
            slot.failed = false;
            cell.failed.store(false, Ordering::Release);
        }
        Some(rebuilt)
    }

    /// Whether ownership fencing applies to the graph: fencing is enabled
    /// on the runtime and the graph is not the default graph.
    pub fn is_fenced(&self) -> bool {
        self.cell().fencing.is_some()
    }

    /// Permits of `lane` currently held and the lane's limit, as
    /// `(held, capacity)`. Lock-free. A held permit belongs to a job admitted
    /// and not yet finished (or dropped unrun).
    pub fn lane_occupancy(&self, lane: Lane) -> (usize, usize) {
        let capacity = self.cell().limits.capacity(lane);
        let available = self.cell().lanes[lane.index()].available_permits();
        (capacity.saturating_sub(available), capacity)
    }

    fn check_lifecycle(&self) -> Result<(), AdmitError> {
        match self.cell().lifecycle.load(Ordering::SeqCst) {
            LOADING => Err(AdmitError::Loading),
            DELETING => Err(AdmitError::Deleting),
            _ => Ok(()),
        }
    }

    /// Admits one job on `lane`. Never waits: either a permit is taken at
    /// once or the job is refused.
    ///
    /// Checks, in order: deletion, loading, failure, the ownership fence
    /// and quarantine (`fence.rs`), lane permits, then the tenant's
    /// pending-job quota (none for the default graph). The
    /// returned [`Admitted`] owns the permits and a pin; move it into the
    /// worker, so that the permits stay taken and the graph stays pinned
    /// until the worker ends, whatever happens to the caller.
    ///
    /// # Errors
    ///
    /// [`AdmitError::Deleting`], [`AdmitError::Loading`],
    /// [`AdmitError::Unavailable`], [`AdmitError::Fenced`],
    /// [`AdmitError::Busy`] or [`AdmitError::TenantQuota`].
    pub fn admit(&self, lane: Lane) -> Result<Admitted<S>, AdmitError> {
        self.check_lifecycle()?;
        if self.is_failed() {
            return Err(AdmitError::Unavailable);
        }
        self.cell().fence_check().map_err(AdmitError::Fenced)?;
        let permit = Arc::clone(&self.cell().lanes[lane.index()])
            .try_acquire_owned()
            .map_err(|_| AdmitError::Busy(lane))?;
        let pending = self.cell().take_pending()?;
        Ok(Admitted {
            pin: self.pin.clone(),
            _lane: Some(permit),
            _pending: pending,
            query: None,
        })
    }

    /// Admits the job of an import, which holds the process's import permit
    /// instead of a lane permit.
    ///
    /// Checks deletion, loading, the ownership fence and quarantine, and the
    /// tenant's pending-job quota only: an
    /// import reads and validates its body before it takes the graph lock,
    /// and a failed graph is reported when the lock is taken
    /// ([`Job::write`]), as for every other job.
    ///
    /// # Errors
    ///
    /// [`AdmitError::Deleting`], [`AdmitError::Loading`],
    /// [`AdmitError::Fenced`] or [`AdmitError::TenantQuota`].
    pub fn admit_import(&self, _permit: &ImportPermit) -> Result<Admitted<S>, AdmitError> {
        self.check_lifecycle()?;
        self.cell().fence_check().map_err(AdmitError::Fenced)?;
        let pending = self.cell().take_pending()?;
        Ok(Admitted {
            pin: self.pin.clone(),
            _lane: None,
            _pending: pending,
            query: None,
        })
    }

    /// Runs `work` under the exclusive lock on the calling thread, without
    /// admission, with the same fail-stop rule as [`Job::write`].
    ///
    /// Blocks while the lock is held by others: never call it on an async
    /// executor thread. Intended for maintenance outside the request path
    /// (tests, diagnostics).
    ///
    /// # Errors
    ///
    /// [`GraphUnavailable`] if the graph has failed or holds no state
    /// (loading or removed), or if fencing refuses it (`fence.rs`).
    pub fn write_now<R>(&self, work: impl FnOnce(&mut S) -> R) -> Result<R, GraphUnavailable> {
        plain(
            self.cell().run_write(&(), work),
            GraphUnavailable,
            |never| match never {},
        )
    }

    /// Runs `work` under the shared lock on the calling thread, without
    /// admission; see [`Self::write_now`].
    ///
    /// # Errors
    ///
    /// [`GraphUnavailable`] as for [`Self::write_now`].
    pub fn read_now<R>(&self, work: impl FnOnce(&S) -> R) -> Result<R, GraphUnavailable> {
        plain(
            self.cell().run_read(&(), work),
            GraphUnavailable,
            |never| match never {},
        )
    }
}

/// Testing-only access. **Unsupported**: exists only with the
/// `test-support` feature, for the server's unit tests of lock-level
/// behavior, and may change at any time.
#[cfg(feature = "test-support")]
impl<S> GraphHandle<S> {
    /// Writes queued for a group commit and not yet taken by one.
    pub fn queued_writes(&self) -> usize {
        self.cell().group.queued()
    }

    /// Locks the graph exclusively, bypassing admission and the fail-stop
    /// check. Panics if the graph holds no state.
    pub fn raw_write(&self) -> impl std::ops::DerefMut<Target = S> + '_ {
        parking_lot::RwLockWriteGuard::map(self.cell().slot.write(), |slot| {
            slot.state.as_mut().expect("graph holds state")
        })
    }

    /// Locks the graph shared, bypassing admission and the fail-stop check.
    /// Panics if the graph holds no state.
    pub fn raw_read(&self) -> impl std::ops::Deref<Target = S> + '_ {
        parking_lot::RwLockReadGuard::map(self.cell().slot.read(), |slot| {
            slot.state.as_ref().expect("graph holds state")
        })
    }

    /// [`Self::raw_write`] without waiting; `None` if the lock is held.
    pub fn try_raw_write(&self) -> Option<impl std::ops::DerefMut<Target = S> + '_> {
        self.cell().slot.try_write().map(|guard| {
            parking_lot::RwLockWriteGuard::map(guard, |slot| {
                slot.state.as_mut().expect("graph holds state")
            })
        })
    }

    /// [`Self::raw_read`] without waiting; `None` if a writer holds or
    /// claims the lock.
    pub fn try_raw_read(&self) -> Option<impl std::ops::Deref<Target = S> + '_> {
        self.cell().slot.try_read().map(|guard| {
            parking_lot::RwLockReadGuard::map(guard, |slot| {
                slot.state.as_ref().expect("graph holds state")
            })
        })
    }

    /// Sets the failure mark under the lock only, as a writer that unwound
    /// would, without the lock-free flag: admission still succeeds and the
    /// next job is refused when it takes the lock.
    pub fn set_failure_mark_for_test(&self) {
        self.cell().slot.write().failed = true;
    }

    /// The semaphore of `lane`.
    pub fn lane_semaphore_for_test(&self, lane: Lane) -> &Arc<Semaphore> {
        &self.cell().lanes[lane.index()]
    }

    /// The query limiter's semaphore, if configured.
    pub fn query_limiter_for_test(&self) -> Option<&Arc<Semaphore>> {
        self.cell().query_limiter.as_ref()
    }
}

/// An admitted job that has not started yet.
///
/// Owns its lane permit (or rides on an import permit) and a pin of the
/// graph. Dropping it unrun releases both; nothing ran.
#[must_use = "an admitted job holds a permit until it is started or dropped"]
pub struct Admitted<S> {
    pin: Pin<S>,
    _lane: Option<OwnedSemaphorePermit>,
    /// The tenant's pending-job slot; `None` for the default graph.
    _pending: Option<OwnedSemaphorePermit>,
    query: Option<OwnedSemaphorePermit>,
}

impl<S> std::fmt::Debug for Admitted<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Admitted")
            .field("graph", &self.pin.cell().id)
            .field("query_slot", &self.query.is_some())
            .finish()
    }
}

impl<S> Admitted<S> {
    /// Whether the graph has a query limiter.
    pub fn has_query_limiter(&self) -> bool {
        self.pin.cell().query_limiter.is_some()
    }

    /// Waits for a slot of the graph's query limiter, if it has one; returns
    /// at once otherwise or if a slot is already held. Call it for all-query
    /// jobs only. The slot is held until the job ends. Cancel-safe: if the
    /// future is dropped, no slot is taken.
    pub async fn acquire_query_slot(&mut self) {
        if self.query.is_some() {
            return;
        }
        if let Some(limiter) = &self.pin.cell().query_limiter {
            // The limiter is never closed, so `acquire_owned` cannot fail.
            self.query = Arc::clone(limiter).acquire_owned().await.ok();
        }
    }

    /// Starts the job, returning the [`Job`] that runs it.
    ///
    /// Waits for one of the tenant's executing-job slots (first come, first
    /// served), at once for the default graph. Await it on the async
    /// side, then move the job into the worker, which keeps the slot until it
    /// ends. Cancel-safe: if the future is dropped, nothing ran and every
    /// permit is released.
    pub async fn start(self) -> Job<S> {
        let executing = match self.pin.cell().account() {
            // The semaphore is never closed, so `acquire_owned` cannot fail.
            Some(account) => Arc::clone(&account.executing).acquire_owned().await.ok(),
            None => None,
        };
        Job {
            admitted: self,
            _executing: executing,
        }
    }
}

/// A started job: runs under the graph lock, on the calling thread.
///
/// Holds every permit and the pin of its admission until it is dropped, so
/// the worker keeps them for as long as it runs, including work it does
/// after releasing the lock. One admission normally runs one critical
/// section; a job may call [`Job::write`] or [`Job::read`] more than once
/// (for example to read, work off-lock, then publish), each call taking the
/// lock anew.
#[must_use = "a job holds its permits until it is dropped"]
pub struct Job<S> {
    admitted: Admitted<S>,
    /// The tenant's executing-job slot; `None` for the default graph.
    _executing: Option<OwnedSemaphorePermit>,
}

impl<S> std::fmt::Debug for Job<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Job")
            .field("graph", &self.admitted.pin.cell().id)
            .finish()
    }
}

impl<S> Job<S> {
    /// The graph this job runs on.
    pub(crate) fn cell(&self) -> &Arc<GraphCell<S>> {
        self.admitted.pin.cell()
    }

    /// Runs `work` under the exclusive graph lock. Blocking: run it on a
    /// worker thread, not on an async executor thread.
    ///
    /// If the graph has failed when the lock is acquired, `work` does not
    /// run. If `work` panics, the graph becomes [`GraphStatus::Failed`]
    /// before the lock is released, so no later job observes the state it
    /// left; the panic continues to unwind.
    ///
    /// With ownership fencing (`fence.rs`) the fence is checked under the
    /// lock before `work`, but the lease is not confirmed afterwards: use
    /// [`Self::write_fenced`] to answer clients for a fenced graph.
    ///
    /// # Errors
    ///
    /// [`GraphUnavailable`] if the graph has failed, or if fencing refuses
    /// it (`work` did not run).
    pub fn write<R>(
        &self,
        observer: &impl LockObserver,
        work: impl FnOnce(&mut S) -> R,
    ) -> Result<R, GraphUnavailable> {
        plain(
            self.cell().run_write(observer, work),
            GraphUnavailable,
            |never| match never {},
        )
    }

    /// [`Self::write`] with ownership fencing (`fence.rs`): the fence is
    /// checked under the lock before `work`, and the lease is confirmed
    /// after the lock is released, before the result is returned.
    ///
    /// # Errors
    ///
    /// [`FencedError::Refused`] if fencing refused the graph under the
    /// lock (`work` did not run); [`FencedError::Unconfirmed`] with the
    /// result of `work` if it ran but the lease could not be confirmed
    /// afterwards (the change stays; its outcome is unknown to the client);
    /// [`FencedError::Job`] with [`GraphUnavailable`] if the graph has
    /// failed (`work` did not run).
    pub fn write_fenced<R>(
        &self,
        observer: &impl LockObserver,
        work: impl FnOnce(&mut S) -> R,
    ) -> Result<R, FencedError<R, GraphUnavailable>> {
        let cell = self.cell();
        cell.fenced(
            cell.run_write(observer, work),
            GraphUnavailable,
            |never| match never {},
        )
    }

    /// Runs `work` under the shared graph lock, in parallel with other
    /// readers; see [`Self::write`]. A reader that panics also fails the
    /// graph: readers already holding the shared lock finish, every later
    /// job is refused.
    ///
    /// With ownership fencing the fence is checked under the lock, but the
    /// lease is not confirmed afterwards: see [`Self::read_fenced`].
    ///
    /// # Errors
    ///
    /// [`GraphUnavailable`] if the graph has failed, or if fencing refuses
    /// it.
    pub fn read<R>(
        &self,
        observer: &impl LockObserver,
        work: impl FnOnce(&S) -> R,
    ) -> Result<R, GraphUnavailable> {
        plain(
            self.cell().run_read(observer, work),
            GraphUnavailable,
            |never| match never {},
        )
    }

    /// [`Self::read`] with ownership fencing (`fence.rs`): the fence is
    /// checked under the shared lock before `work`, and the lease is
    /// confirmed after the lock is released.
    ///
    /// # Errors
    ///
    /// [`FencedError::Refused`] if fencing refused the graph (`work` did
    /// not run); [`FencedError::Unconfirmed`] with the value read if the
    /// lease could not be confirmed afterwards: the value must not be
    /// served, and since a read changes nothing the answer is the same as
    /// a refusal's; [`FencedError::Job`] with [`GraphUnavailable`] if the
    /// graph has failed.
    pub fn read_fenced<R>(
        &self,
        observer: &impl LockObserver,
        work: impl FnOnce(&S) -> R,
    ) -> Result<R, FencedError<R, GraphUnavailable>> {
        let cell = self.cell();
        cell.fenced(
            cell.run_read(observer, work),
            GraphUnavailable,
            |never| match never {},
        )
    }

    /// Makes the graph's state resident before [`Self::write`] or
    /// [`Self::read`] (ADR 0020 decisions 4 and 7). Returns at once for a
    /// resident graph. For an unloaded `bounded` graph it loads it, sharing
    /// the load with concurrent jobs, waiting in the load queue until
    /// `deadline` if evicting inactive graphs or finishing work could make
    /// room. Blocking: run it on a worker thread.
    ///
    /// The job's pin keeps the graph resident until the job is dropped,
    /// also when its caller gave up (an HTTP timeout). A job that skips this
    /// call on an unloaded graph gets [`GraphUnavailable`] from `write` and
    /// `read`.
    ///
    /// # Errors
    ///
    /// [`ResidencyError::TooLarge`] at once if the load estimate alone
    /// exceeds a budget; [`ResidencyError::Busy`] if there was no room by
    /// `deadline`, nothing could make room, or the load queue is full;
    /// [`ResidencyError::LoadFailed`]; [`ResidencyError::Deleted`];
    /// [`ResidencyError::Unavailable`] for a failed graph.
    pub fn ensure_resident(&self, deadline: std::time::Instant) -> Result<(), ResidencyError> {
        self.admitted.pin.cell().ensure_resident(deadline)
    }

    /// Runs a batch under the exclusive lock, after reserving its growth
    /// from the graph, tenant and global budgets in one step (ADR 0023,
    /// decisions 1 and 2).
    ///
    /// `growth` runs under the lock on the unchanged state and returns the
    /// batch's [`Growth`], from the engine's estimate for the batch. Its
    /// [`Growth::bytes`] are reserved; [`Growth::NONE`] reserves nothing.
    ///
    /// When `work` ends, whether it applied all of its operations, some of
    /// them or none, the graph's settled bytes are set from its new state,
    /// growth beyond the reservation included. This happens under the lock,
    /// before the lock and the reservation are released, so the next
    /// admission sees the new total (decision 3). The reservation is given
    /// back after `work` (which, for a durable graph, includes the commit),
    /// also if `work` panics; a panicking `work` fails the graph, and its
    /// settled bytes keep their last value.
    ///
    /// While the graph's, its tenant's or the global accounted bytes exceed
    /// their budget, a batch that can grow the graph
    /// ([`Growth::may_grow`]) is refused, even with no bytes to reserve;
    /// batches that cannot grow it, and reads, are served (decision 4).
    /// Batches already running are not affected. Without budgets it behaves
    /// as [`Self::write`]. A write never waits for an eviction.
    ///
    /// # Errors
    ///
    /// [`WriteError::Unavailable`] if the graph has failed or is not
    /// resident, or if fencing refuses it; [`WriteError::Memory`] with
    /// [`MemoryError::BudgetExceeded`] (graph or tenant budget exceeded or
    /// without room), [`MemoryError::Busy`] (only the global budget) or
    /// [`MemoryError::TooLarge`] (the bound alone exceeds a budget). In
    /// every error case `work` did not run: data and revision are unchanged
    /// and reads are still served.
    pub fn write_reserving<R>(
        &self,
        observer: &impl LockObserver,
        growth: impl FnOnce(&S) -> Growth,
        work: impl FnOnce(&mut S) -> R,
    ) -> Result<R, WriteError> {
        let cell = self.cell();
        let reserve = |state: &S| cell.reserve_growth(|| growth(state));
        plain(
            cell.run_write_reserving(observer, reserve, work),
            WriteError::Unavailable,
            WriteError::Memory,
        )
    }

    /// [`Self::write_reserving`] with ownership fencing (`fence.rs`): the
    /// fence is checked under the lock before the reservation and `work`,
    /// and the lease is confirmed after the lock is released.
    ///
    /// # Errors
    ///
    /// [`FencedError::Refused`] (nothing ran), [`FencedError::Unconfirmed`]
    /// (the batch was applied, outcome unknown to the client), or
    /// [`FencedError::Job`] with the errors of [`Self::write_reserving`].
    pub fn write_reserving_fenced<R>(
        &self,
        observer: &impl LockObserver,
        growth: impl FnOnce(&S) -> Growth,
        work: impl FnOnce(&mut S) -> R,
    ) -> Result<R, FencedError<R, WriteError>> {
        let cell = self.cell();
        let reserve = |state: &S| cell.reserve_growth(|| growth(state));
        cell.fenced(
            cell.run_write_reserving(observer, reserve, work),
            WriteError::Unavailable,
            WriteError::Memory,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A reader's panic marker is declared after its shared guard, so it
    /// drops (and stores the failure) before the guard releases the lock:
    /// every job that acquires the lock afterwards sees the failure. Moved
    /// from the server's `reader_panic_marker_stores_before_the_guard_releases`.
    #[test]
    fn reader_panic_marker_stores_before_the_guard_releases() {
        struct ReleaseProbe<'a> {
            failed: &'a AtomicBool,
            seen_at_release: &'a AtomicBool,
        }
        impl Drop for ReleaseProbe<'_> {
            fn drop(&mut self) {
                let seen = self.failed.load(Ordering::Acquire);
                self.seen_at_release.store(seen, Ordering::Release);
            }
        }
        let failed = AtomicBool::new(false);
        let seen_at_release = AtomicBool::new(false);
        let unwound = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            // Same declaration order as `GraphCell::run_read`.
            let _guard = ReleaseProbe {
                failed: &failed,
                seen_at_release: &seen_at_release,
            };
            let _marker = PanicMarker(&failed);
            panic!("reader panic");
        }));
        assert!(unwound.is_err());
        assert!(seen_at_release.load(Ordering::Acquire));

        // Normal completion leaves the graph available.
        let failed = AtomicBool::new(false);
        drop(PanicMarker(&failed));
        assert!(!failed.load(Ordering::Acquire));
    }
}
