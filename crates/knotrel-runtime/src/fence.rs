//! Ownership fencing of created graphs (ADR 0026 decision 4).
//!
//! In cluster mode a created graph is served by one node at a time, its
//! owner, and only while that node holds the graph's ownership claim and its
//! node lease. The runtime does not know how ownership is decided: an
//! embedder gives it an [`OwnershipProvider`] (in Knotrel, the cluster
//! control plane) and a [`LeaseClock`], through [`Runtime::enable_fencing`].
//! The runtime depends on neither the control plane nor etcd.
//!
//! # Where the deadline is checked
//!
//! For every graph except the default graph (which never moves, ADR 0024
//! decision 2), once fencing is enabled:
//!
//! 1. **At admission** ([`GraphHandle::admit`], [`GraphHandle::admit_import`]):
//!    a refused graph takes no permit and runs nothing
//!    ([`AdmitError::Fenced`]).
//! 2. **Under the graph lock, before the work runs**: every write (a batch,
//!    an import, a group of durable writes) and every read. A refusal there
//!    leaves the state untouched. Nothing is applied without a valid
//!    deadline.
//! 3. **Before the answer, after the work**: the `*_fenced` job methods
//!    ([`Job::write_fenced`], [`Job::write_reserving_fenced`],
//!    [`Job::read_fenced`] and [`Job::write_group_fenced`]) confirm the lease
//!    once the lock is released, that is after the log sync of a durable
//!    graph, after an in-memory apply and after a read. A lease that cannot
//!    be confirmed there turns the result into [`FencedError::Unconfirmed`]:
//!    the change stays in the state, and its outcome is unknown to the
//!    client (ADR 0027 `commit_unconfirmed`), never "not applied".
//!
//! The plain job methods ([`Job::write`], [`Job::read`],
//! [`Job::write_reserving`], [`Job::write_group`]) perform checks 1 and 2
//! (a refusal is their usual "unavailable" error, with nothing applied) but
//! not check 3: an embedder that answers clients for fenced graphs uses the
//! `*_fenced` methods.
//!
//! # Confirmation rule
//!
//! The check under the lock records the [`OwnershipLease`] it accepted. The
//! result is confirmed if and only if, at the confirmation instant `t`:
//!
//! - `t` is before the recorded deadline, and
//! - the provider still reports [`Ownership::Owned`] with the **same epoch**,
//!   with a deadline after `t`.
//!
//! Deadlines only move forward while the claim is held (a renewal is sent
//! later than the previous one), and the clock is monotonic, so `t` before
//! the recorded deadline means the deadline never passed between the apply
//! and `t`. The epoch comparison catches a claim lost and taken again in
//! between, so a change applied under one claim is never confirmed under
//! another. The rule is conservative: a write that outlives the remaining
//! lease is reported as unconfirmed even if a renewal arrived meanwhile.
//!
//! The write cutover of a planned move (ADR 0028) is not decided here.
//!
//! # Quarantine
//!
//! [`GraphHandle::quarantine`] marks a graph's copy as one that must never
//! be served (ADR 0026 decision 5): it refuses admission and every job with
//! [`Refusal::Quarantined`], whether or not fencing is enabled, and reports
//! [`GraphStatus::Quarantined`]. The mark is never cleared; the runtime
//! keeps no files, so keeping the copy's files for the operator is the
//! embedder's part. [`Runtime::quarantined`] lists the marked graphs.
//!
//! # Cost
//!
//! Without fencing and without quarantine, each check is one relaxed atomic
//! load of the quarantine flag and a branch on `None`. With fencing, each
//! check is one provider call and one clock read; the provider is called at
//! most three times per job (admission, lock, confirmation).
//!
//! [`Runtime::enable_fencing`]: crate::Runtime::enable_fencing
//! [`Runtime::quarantined`]: crate::Runtime::quarantined
//! [`GraphHandle::admit`]: crate::GraphHandle::admit
//! [`GraphHandle::admit_import`]: crate::GraphHandle::admit_import
//! [`GraphHandle::quarantine`]: crate::GraphHandle::quarantine
//! [`GraphStatus::Quarantined`]: crate::GraphStatus::Quarantined
//! [`AdmitError::Fenced`]: crate::AdmitError::Fenced
//! [`Job::write`]: crate::Job::write
//! [`Job::read`]: crate::Job::read
//! [`Job::write_reserving`]: crate::Job::write_reserving
//! [`Job::write_group`]: crate::Job::write_group
//! [`Job::write_fenced`]: crate::Job::write_fenced
//! [`Job::write_reserving_fenced`]: crate::Job::write_reserving_fenced
//! [`Job::read_fenced`]: crate::Job::read_fenced
//! [`Job::write_group_fenced`]: crate::Job::write_group_fenced

use std::fmt;
use std::sync::Arc;
use std::time::Instant;

use crate::id::GraphId;

/// A monotonic clock for lease deadlines.
///
/// Deadlines are compared with [`LeaseClock::now`], never with wall-clock
/// time. [`SystemClock`] reads [`Instant::now`]; tests substitute a clock
/// they advance by hand.
pub trait LeaseClock: Send + Sync {
    /// The current instant. Must never go backwards.
    fn now(&self) -> Instant;
}

/// [`LeaseClock`] reading [`Instant::now`].
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl LeaseClock for SystemClock {
    fn now(&self) -> Instant {
        Instant::now()
    }
}

/// A held ownership claim of a graph, as the provider reports it.
///
/// `deadline` is the node's local lease deadline (ADR 0026 decision 4): the
/// instant the last successful renewal was **sent**, plus the lease's
/// time-to-live, minus the clock-drift margin, on the [`LeaseClock`] given
/// to [`Fencing::new`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct OwnershipLease {
    /// The ownership epoch of the claim; grows with every claim of the
    /// graph (decision 1).
    pub epoch: u64,
    /// Until when this node may serve the graph under this claim.
    pub deadline: Instant,
}

impl OwnershipLease {
    /// A claim of epoch `epoch` valid until `deadline`.
    ///
    /// # Examples
    ///
    /// ```
    /// use std::time::{Duration, Instant};
    /// use knotrel_runtime::OwnershipLease;
    ///
    /// let lease = OwnershipLease::new(7, Instant::now() + Duration::from_secs(10));
    /// assert_eq!(lease.epoch, 7);
    /// ```
    pub fn new(epoch: u64, deadline: Instant) -> Self {
        Self { epoch, deadline }
    }
}

/// What this node may do with a graph, according to the provider.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Ownership {
    /// This node holds the graph's claim; it may serve it until the lease's
    /// deadline.
    Owned(OwnershipLease),
    /// The catalog, as this node reads it, names another owner.
    NotOwned,
    /// This node cannot answer for the graph: the owner is lost, or this
    /// node holds no valid lease or cannot read the catalog.
    Unavailable,
}

/// The source of ownership decisions, implemented by the cluster control
/// plane (`knotrel-cluster`) or by a test double.
///
/// Called from worker threads, under the graph lock for the lock check: an
/// implementation must answer from memory, without blocking I/O, and must
/// not call back into the runtime.
pub trait OwnershipProvider: Send + Sync {
    /// The current ownership of graph `graph`.
    fn ownership(&self, graph: &GraphId) -> Ownership;
}

/// Fencing settings of a runtime: an [`OwnershipProvider`] and the
/// [`LeaseClock`] its deadlines are on.
#[derive(Clone)]
pub struct Fencing {
    provider: Arc<dyn OwnershipProvider>,
    clock: Arc<dyn LeaseClock>,
}

impl fmt::Debug for Fencing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Fencing").finish_non_exhaustive()
    }
}

impl Fencing {
    /// Fencing by `provider`, with deadlines on `clock`.
    pub fn new(provider: Arc<dyn OwnershipProvider>, clock: Arc<dyn LeaseClock>) -> Self {
        Self { provider, clock }
    }

    /// Fencing by `provider`, with deadlines on [`SystemClock`].
    pub fn with_system_clock(provider: Arc<dyn OwnershipProvider>) -> Self {
        Self::new(provider, Arc::new(SystemClock))
    }

    /// Checks that `graph` may be served now; returns the accepted lease.
    pub(crate) fn check(&self, graph: &GraphId) -> Result<OwnershipLease, Refusal> {
        match self.provider.ownership(graph) {
            Ownership::Owned(lease) if self.clock.now() < lease.deadline => Ok(lease),
            Ownership::Owned(_) => Err(Refusal::DeadlinePassed),
            Ownership::NotOwned => Err(Refusal::NotOwned),
            Ownership::Unavailable => Err(Refusal::Unavailable),
        }
    }

    /// The confirmation rule of the module documentation.
    pub(crate) fn confirm(&self, graph: &GraphId, accepted: OwnershipLease) -> bool {
        let now = self.clock.now();
        now < accepted.deadline
            && matches!(
                self.provider.ownership(graph),
                Ownership::Owned(current) if current.epoch == accepted.epoch && now < current.deadline
            )
    }
}

/// Why fencing refused a graph's work. Nothing ran.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Refusal {
    /// The catalog names another owner (ADR 0027 `graph_not_owned`).
    NotOwned,
    /// This node cannot answer for the graph (ADR 0027
    /// `graph_owner_unavailable`).
    Unavailable,
    /// This node holds the claim, but its local lease deadline has passed:
    /// it may not serve until a renewal or a new claim (ADR 0026 decision
    /// 4). Answered like [`Self::Unavailable`].
    DeadlinePassed,
    /// The graph's copy is quarantined and is never served (ADR 0026
    /// decision 5).
    Quarantined,
    /// The graph is replicated and too few of its nodes are in sync, or it is
    /// not known yet which of its records are committed (ADR 0056).
    Unreplicated,
}

impl fmt::Display for Refusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NotOwned => "another node owns the graph",
            Self::Unavailable => "this node cannot answer for the graph",
            Self::DeadlinePassed => "this node's lease deadline has passed",
            Self::Quarantined => "the graph's copy is quarantined",
            Self::Unreplicated => "too few nodes of the graph are in sync",
        })
    }
}

impl std::error::Error for Refusal {}

/// Why a `*_fenced` job method returned no confirmed result.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum FencedError<R, E> {
    /// Fencing refused the work under the lock: nothing was applied (a
    /// truthful "no effect" answer).
    Refused(Refusal),
    /// The work ran (a write was applied, and for a durable graph committed)
    /// but the lease could not be confirmed afterwards. The change stays in
    /// the state; for the client its outcome is unknown. For a read, the
    /// value must not be served. Carries the work's result.
    Unconfirmed(R),
    /// The job's own error, as the plain method returns it (the work did
    /// not run, or a commit failed).
    Job(E),
}

impl<R, E: fmt::Display> fmt::Display for FencedError<R, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused(refusal) => write!(f, "refused: {refusal}"),
            Self::Unconfirmed(_) => f.write_str("applied, but the lease could not be confirmed"),
            Self::Job(error) => write!(f, "{error}"),
        }
    }
}

impl<R: fmt::Debug, E: fmt::Debug + fmt::Display> std::error::Error for FencedError<R, E> {}

/// The lease a lock check accepted, kept until the confirmation; `None` for
/// an unfenced graph, which is always confirmed.
pub(crate) type Ticket = Option<OwnershipLease>;

#[cfg(test)]
mod tests {
    //! Fencing with a fake provider and a clock advanced by hand. "Now" is
    //! `origin + offset`; every lease below is granted relative to `origin`.

    use std::collections::HashMap;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;

    use super::*;
    use crate::commit::{GroupCommit, GroupWriteError};
    use crate::graph::{AdmissionLimits, AdmitError, GraphHandle, GraphStatus, Job, Lane};
    use crate::registry::{FencingError, Runtime, RuntimeConfig};
    use crate::{GraphUnavailable, TenantId};

    /// A monotonic clock moved only by [`ManualClock::advance`].
    struct ManualClock {
        origin: Instant,
        offset_ms: AtomicU64,
    }

    impl ManualClock {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                origin: Instant::now(),
                offset_ms: AtomicU64::new(0),
            })
        }

        fn advance(&self, ms: u64) {
            self.offset_ms.fetch_add(ms, Ordering::SeqCst);
        }

        /// The instant `ms` after the origin.
        fn at(&self, ms: u64) -> Instant {
            self.origin + Duration::from_millis(ms)
        }
    }

    impl LeaseClock for ManualClock {
        fn now(&self) -> Instant {
            self.at(self.offset_ms.load(Ordering::SeqCst))
        }
    }

    /// Ownership per graph, set by the test; `NotOwned` by default.
    #[derive(Default)]
    struct FakeProvider {
        graphs: parking_lot::Mutex<HashMap<GraphId, Ownership>>,
    }

    impl FakeProvider {
        fn set(&self, graph: &GraphId, ownership: Ownership) {
            self.graphs.lock().insert(graph.clone(), ownership);
        }
    }

    impl OwnershipProvider for FakeProvider {
        fn ownership(&self, graph: &GraphId) -> Ownership {
            self.graphs
                .lock()
                .get(graph)
                .copied()
                .unwrap_or(Ownership::NotOwned)
        }
    }

    /// A state with a value and a group-commit hook that may advance the
    /// clock, standing for a log sync.
    struct Counter {
        value: u64,
        synced: u64,
        clock: Arc<ManualClock>,
        /// Deadline the sync must still be before, and how far the clock
        /// moves during the sync.
        sync: Option<(Instant, u64)>,
        /// Whether its groups are planned (ADR 0049).
        plans: bool,
        /// What the wait for the replicas does (ADR 0056).
        replicas: Option<Replicas>,
    }

    type Replicas = Arc<parking_lot::Mutex<dyn FnMut(&mut crate::Waiting<'_>) -> bool + Send>>;

    fn replicate(
        replicas: Option<&Replicas>,
        waiting: &mut crate::Waiting<'_>,
    ) -> Result<(), String> {
        match replicas {
            Some(replicas) if !(replicas.lock())(waiting) => Err("unconfirmed".into()),
            _ => Ok(()),
        }
    }

    /// The commit of a planned run: the clock's move during its sync.
    struct CounterPlan(Arc<ManualClock>, Option<(Instant, u64)>, Option<Replicas>);

    impl crate::GroupPlan<Counter> for CounterPlan {
        fn persist(&mut self) -> Result<(), String> {
            if let Some((deadline, ms)) = self.1 {
                assert!(self.0.now() < deadline, "synced before the deadline");
                self.0.advance(ms);
            }
            Ok(())
        }

        fn finish(&mut self, state: &mut Counter) {
            state.synced += 1;
        }

        fn diverged(&self) -> String {
            "diverged".into()
        }

        fn is_replicated(&self) -> bool {
            self.2.is_some()
        }

        fn replicate(&mut self, waiting: &mut crate::Waiting<'_>) -> Result<(), String> {
            replicate(self.2.as_ref(), waiting)
        }

        fn unconfirmed(&self) -> String {
            "unconfirmed".into()
        }
    }

    /// Adds one and answers the value.
    struct Increment;

    impl crate::PlannedBatch<Counter> for Increment {
        type Answer = u64;

        fn plannable(&self) -> bool {
            true
        }
        fn growth(&self, _: &Counter) -> crate::Growth {
            crate::Growth::NONE
        }
        fn run(self, state: &mut Counter) -> u64 {
            state.value += 1;
            state.value
        }
        fn planned_growth(&self, _: &Counter, _: &mut dyn std::any::Any) -> crate::Growth {
            crate::Growth::NONE
        }
        fn plan(&mut self, _: &Counter, _: &mut dyn std::any::Any) {}
        fn apply(self, state: &mut Counter, _: &mut dyn std::any::Any) -> Option<u64> {
            Some(self.run(state))
        }
    }

    impl GroupCommit for Counter {
        type Error = String;

        fn commit(&mut self) -> Result<(), String> {
            if let Some((deadline, ms)) = self.sync {
                assert!(self.clock.now() < deadline, "synced before the deadline");
                self.clock.advance(ms);
            }
            self.synced += 1;
            Ok(())
        }

        fn replicate(&mut self, waiting: &mut crate::Waiting<'_>) -> Result<(), String> {
            replicate(self.replicas.clone().as_ref(), waiting)
        }

        fn plan_group(&self) -> Option<Box<dyn crate::GroupPlan<Self>>> {
            self.plans.then(|| {
                let clock = Arc::clone(&self.clock);
                Box::new(CounterPlan(clock, self.sync, self.replicas.clone())) as _
            })
        }
    }

    struct Fixture {
        runtime: Runtime<Counter>,
        provider: Arc<FakeProvider>,
        clock: Arc<ManualClock>,
    }

    fn limits() -> AdmissionLimits {
        AdmissionLimits::new(4, 4, 4).unwrap()
    }

    impl Fixture {
        fn new() -> Self {
            let provider = Arc::new(FakeProvider::default());
            let clock = ManualClock::new();
            let runtime = Runtime::new(RuntimeConfig::default());
            runtime
                .enable_fencing(Fencing::new(provider.clone(), clock.clone()))
                .unwrap();
            Self {
                runtime,
                provider,
                clock,
            }
        }

        fn counter(&self) -> Counter {
            Counter {
                value: 0,
                synced: 0,
                clock: self.clock.clone(),
                sync: None,
                plans: false,
                replicas: None,
            }
        }

        /// A created graph owned under `epoch` until `deadline_ms`.
        fn owned(&self, epoch: u64, deadline_ms: u64) -> GraphHandle<Counter> {
            let graph = self
                .runtime
                .create(&TenantId::new("acme").unwrap(), limits(), self.counter())
                .unwrap();
            self.grant(&graph, epoch, deadline_ms);
            graph
        }

        fn grant(&self, graph: &GraphHandle<Counter>, epoch: u64, deadline_ms: u64) {
            let lease = OwnershipLease::new(epoch, self.clock.at(deadline_ms));
            self.provider.set(graph.id(), Ownership::Owned(lease));
        }
    }

    fn block_on<F: std::future::Future>(future: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(future)
    }

    fn job(graph: &GraphHandle<Counter>) -> Job<Counter> {
        block_on(graph.admit(Lane::Shared).unwrap().start())
    }

    fn value(graph: &GraphHandle<Counter>) -> u64 {
        graph.raw_value()
    }

    impl GraphHandle<Counter> {
        /// The value, read without fencing (bypasses every check).
        fn raw_value(&self) -> u64 {
            self.raw_counts().0
        }

        /// The value and the number of syncs, bypassing every check.
        fn raw_counts(&self) -> (u64, u64) {
            self.cell()
                .slot
                .read()
                .state
                .as_ref()
                .map_or((0, 0), |state| (state.value, state.synced))
        }
    }

    #[test]
    fn without_fencing_nothing_changes() {
        let runtime: Runtime<u64> = Runtime::new(RuntimeConfig::default());
        assert!(!runtime.is_fencing_enabled());
        let graph = runtime
            .create(&TenantId::new("acme").unwrap(), limits(), 0)
            .unwrap();
        assert!(!graph.is_fenced());
        let job = block_on(graph.admit(Lane::Shared).unwrap().start());
        assert_eq!(
            job.write_fenced(&(), |n| {
                *n += 1;
                *n
            }),
            Ok(1)
        );
        assert_eq!(job.read_fenced(&(), |n| *n), Ok(1));
        assert_eq!(
            job.write(&(), |n| {
                *n += 1;
                *n
            }),
            Ok(2)
        );
        assert!(runtime.quarantined().is_empty());
    }

    #[test]
    fn fencing_is_enabled_once_and_before_created_graphs() {
        let runtime: Runtime<u64> = Runtime::new(RuntimeConfig::default());
        let fencing = Fencing::with_system_clock(Arc::new(FakeProvider::default()));
        // The default graph may exist, and stays unfenced.
        let default = runtime.create_default(limits(), 0).unwrap();
        runtime.enable_fencing(fencing.clone()).unwrap();
        assert!(runtime.is_fencing_enabled());
        assert!(!default.is_fenced());
        assert!(default.admit(Lane::Shared).is_ok());
        assert_eq!(
            default.write_now(|n| {
                *n += 1;
                *n
            }),
            Ok(1)
        );
        assert_eq!(
            runtime.enable_fencing(fencing.clone()),
            Err(FencingError::AlreadyEnabled)
        );

        let late: Runtime<u64> = Runtime::new(RuntimeConfig::default());
        let unfenced = late
            .create(&TenantId::new("acme").unwrap(), limits(), 0)
            .unwrap();
        assert_eq!(
            late.enable_fencing(fencing),
            Err(FencingError::GraphsRegistered)
        );
        assert!(!late.is_fencing_enabled());
        assert!(!unfenced.is_fenced());
    }

    #[test]
    fn admission_refuses_without_a_valid_lease_and_takes_no_permit() {
        let fixture = Fixture::new();
        let graph = fixture.owned(1, 1_000);
        assert!(graph.is_fenced());
        assert!(graph.admit(Lane::Shared).is_ok());

        for (ownership, refusal) in [
            (Ownership::NotOwned, Refusal::NotOwned),
            (Ownership::Unavailable, Refusal::Unavailable),
        ] {
            fixture.provider.set(graph.id(), ownership);
            assert_eq!(
                graph.admit(Lane::Shared).unwrap_err(),
                AdmitError::Fenced(refusal)
            );
            let permit = fixture.runtime.try_acquire_import().unwrap();
            assert_eq!(
                graph.admit_import(&permit).unwrap_err(),
                AdmitError::Fenced(refusal)
            );
        }
        fixture.grant(&graph, 1, 1_000);
        fixture.clock.advance(1_000);
        assert_eq!(
            graph.admit(Lane::Shared).unwrap_err(),
            AdmitError::Fenced(Refusal::DeadlinePassed)
        );
        assert_eq!(graph.lane_occupancy(Lane::Shared), (0, 4));
        assert_eq!(
            fixture
                .runtime
                .tenant_usage(graph.tenant())
                .unwrap()
                .pending_jobs,
            0
        );

        // A renewal while the lease is alive makes the graph servable again.
        fixture.grant(&graph, 1, 5_000);
        assert!(graph.admit(Lane::Shared).is_ok());
    }

    #[test]
    fn a_deadline_passing_before_the_lock_applies_nothing() {
        let fixture = Fixture::new();
        let graph = fixture.owned(1, 1_000);
        let fenced = job(&graph);
        let plain = job(&graph);
        let reserving = job(&graph);
        fixture.clock.advance(1_000);

        assert_eq!(
            fenced.write_fenced(&(), |c| c.value += 1),
            Err(FencedError::Refused(Refusal::DeadlinePassed))
        );
        assert_eq!(plain.write(&(), |c| c.value += 1), Err(GraphUnavailable));
        assert_eq!(
            reserving.write_reserving_fenced(&(), |_| crate::Growth::NONE, |c| c.value += 1),
            Err(FencedError::Refused(Refusal::DeadlinePassed))
        );
        assert_eq!(
            fenced.read_fenced(&(), |c| c.value),
            Err(FencedError::Refused(Refusal::DeadlinePassed))
        );
        assert_eq!(value(&graph), 0);
        // The graph is not failed: it serves again after a renewal.
        assert!(!graph.is_failed());
        fixture.grant(&graph, 1, 5_000);
        assert_eq!(
            fenced.write_fenced(&(), |c| {
                c.value += 1;
                c.value
            }),
            Ok(1)
        );
    }

    #[test]
    fn a_claim_lost_before_the_lock_applies_nothing() {
        let fixture = Fixture::new();
        let graph = fixture.owned(3, 1_000);
        let fenced = job(&graph);
        fixture.provider.set(graph.id(), Ownership::NotOwned);
        assert_eq!(
            fenced.write_fenced(&(), |c| c.value += 1),
            Err(FencedError::Refused(Refusal::NotOwned))
        );
        assert_eq!(value(&graph), 0);
    }

    #[test]
    fn a_deadline_passing_after_an_in_memory_apply_is_unconfirmed() {
        let fixture = Fixture::new();
        let graph = fixture.owned(1, 1_000);
        let job = job(&graph);
        let clock = fixture.clock.clone();
        let result = job.write_fenced(&(), |c| {
            c.value += 1;
            clock.advance(1_000);
            c.value
        });
        // Never "not applied": the change stays and the answer is unknown.
        assert_eq!(result, Err(FencedError::Unconfirmed(1)));
        assert_eq!(value(&graph), 1);

        // The same for a reserving write.
        fixture.grant(&graph, 1, 3_000);
        let clock = fixture.clock.clone();
        let result = job.write_reserving_fenced(
            &(),
            |_| crate::Growth::NONE,
            |c| {
                c.value += 1;
                clock.advance(2_000);
            },
        );
        assert_eq!(result, Err(FencedError::Unconfirmed(())));
        assert_eq!(value(&graph), 2);
    }

    #[test]
    fn a_read_whose_deadline_passes_is_not_served() {
        let fixture = Fixture::new();
        let graph = fixture.owned(1, 1_000);
        let job = job(&graph);
        assert_eq!(job.read_fenced(&(), |c| c.value), Ok(0));
        let clock = fixture.clock.clone();
        assert_eq!(
            job.read_fenced(&(), |c| {
                clock.advance(1_000);
                c.value
            }),
            Err(FencedError::Unconfirmed(0))
        );
    }

    /// A durable write: applied, synced before the deadline, and answered
    /// after it. The write stays committed, and the answer is unconfirmed.
    #[test]
    fn a_write_synced_before_the_deadline_and_answered_after_it_is_unconfirmed() {
        let fixture = Fixture::new();
        let graph = fixture.owned(1, 1_000);
        let deadline = fixture.clock.at(1_000);
        let job = job(&graph);
        let before = job.write_group_fenced(
            &(),
            |_| crate::Growth::NONE,
            |c| {
                c.value += 1;
                c.value
            },
        );
        assert_eq!(before, Ok(1));

        graph
            .write_now(|c| c.sync = Some((deadline, 1_000)))
            .unwrap();
        let after = job.write_group_fenced(
            &(),
            |_| crate::Growth::NONE,
            |c| {
                c.value += 1;
                c.value
            },
        );
        assert_eq!(after, Err(FencedError::Unconfirmed(2)));
        assert_eq!(graph.raw_counts(), (2, 2));
        assert!(!graph.is_failed());
    }

    /// A planned group keeps both checks (ADR 0049): refused before anything
    /// is planned, and unconfirmed when the lease ends during its sync.
    #[test]
    fn a_planned_group_is_fenced_like_a_locked_one() {
        let fixture = Fixture::new();
        let graph = fixture.owned(1, 1_000);
        let deadline = fixture.clock.at(1_000);
        let (first, late) = (job(&graph), job(&graph));
        graph.write_now(|c| c.plans = true).unwrap();
        assert_eq!(first.write_planned_fenced(&(), Increment), Ok(1));
        graph
            .write_now(|c| c.sync = Some((deadline, 1_000)))
            .unwrap();
        assert_eq!(
            first.write_planned_fenced(&(), Increment),
            Err(FencedError::Unconfirmed(2))
        );
        assert_eq!(graph.raw_counts(), (2, 2));
        fixture.provider.set(graph.id(), Ownership::Unavailable);
        assert_eq!(
            late.write_planned_fenced(&(), Increment),
            Err(FencedError::Refused(Refusal::Unavailable))
        );
        assert_eq!(graph.raw_counts(), (2, 2));
        assert!(!graph.is_failed());
    }

    /// A graph whose commits wait in `replicas`.
    fn replicated(
        fixture: &Fixture,
        plans: bool,
        replicas: impl FnMut(&mut crate::Waiting<'_>) -> bool + Send + 'static,
    ) -> GraphHandle<Counter> {
        let graph = fixture.owned(1, 1_000);
        let replicas: Replicas = Arc::new(parking_lot::Mutex::new(replicas));
        graph
            .write_now(|c| (c.plans, c.replicas) = (plans, Some(replicas)))
            .unwrap();
        graph
    }

    /// A commit that outlives the lease is shown once the same claim is
    /// renewed (ADR 0056 decision 1).
    #[test]
    fn a_replicated_run_waits_for_a_renewal_of_its_claim() {
        let fixture = Fixture::new();
        let clock = fixture.clock.clone();
        let graph = replicated(&fixture, true, move |waiting| {
            clock.advance(1_000);
            waiting(crate::Wait::Confirming)
        });
        let writer = job(&graph);
        let writer = std::thread::spawn(move || writer.write_planned_fenced(&(), Increment));
        std::thread::sleep(Duration::from_millis(100));
        assert!(!writer.is_finished());
        assert_eq!(graph.raw_counts(), (0, 0), "not shown without a lease");
        fixture.grant(&graph, 1, 5_000);
        assert_eq!(writer.join().unwrap(), Ok(1));
        assert!(!graph.is_failed());
    }

    /// The claim is lost while a run waits: the run is never shown, its
    /// outcome is unknown, and the graph is failed.
    #[test]
    fn a_replicated_run_is_never_shown_by_a_node_that_lost_the_claim() {
        // Lost during the wait, or just after the commit.
        for committed in [false, true] {
            for plans in [false, true] {
                let fixture = Fixture::new();
                let provider = fixture.provider.clone();
                let next = OwnershipLease::new(2, fixture.clock.at(1_000));
                let id = Arc::new(parking_lot::Mutex::new(None::<GraphId>));
                let graph = replicated(&fixture, plans, {
                    let id = Arc::clone(&id);
                    move |waiting| {
                        let id = id.lock().clone().unwrap();
                        provider.set(&id, Ownership::Owned(next));
                        let go_on = waiting(crate::Wait::Confirming);
                        assert!(!go_on, "another epoch");
                        committed
                    }
                });
                *id.lock() = Some(graph.id().clone());
                let answer = job(&graph).write_planned_fenced(&(), Increment);
                if !plans && committed {
                    // Applied before its commit, as every locked run.
                    assert_eq!(answer, Err(FencedError::Unconfirmed(1)));
                    continue;
                }
                let unconfirmed = GroupWriteError::Commit("unconfirmed".to_owned());
                assert_eq!(answer, Err(FencedError::Job(unconfirmed)));
                assert!(graph.is_failed());
                assert_eq!(job_refused(&graph), None);
            }
        }
    }

    /// The fence's refusal at admission, `None` if admission refuses for
    /// another reason or not at all.
    fn job_refused(graph: &GraphHandle<Counter>) -> Option<Refusal> {
        match graph.admit(Lane::Shared) {
            Err(AdmitError::Fenced(refusal)) => Some(refusal),
            _ => None,
        }
    }

    /// Behind a blocked commit, queued writes are refused at once. Reads go on
    /// if the run is planned, and are refused if it holds the lock.
    #[test]
    fn a_blocked_commit_refuses_the_writes_behind_it() {
        for plans in [false, true] {
            let fixture = Fixture::new();
            let open = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let graph = replicated(&fixture, plans, {
                let open = Arc::clone(&open);
                move |waiting| {
                    while !open.load(Ordering::SeqCst) {
                        assert!(waiting(crate::Wait::Blocked));
                        std::thread::sleep(Duration::from_millis(1));
                    }
                    true
                }
            });
            let (first, second, reader) = (job(&graph), job(&graph), job(&graph));
            let writer = std::thread::spawn(move || first.write_planned_fenced(&(), Increment));
            std::thread::sleep(Duration::from_millis(50));
            assert_eq!(
                second.write_planned_fenced(&(), Increment),
                Err(FencedError::Refused(Refusal::Unreplicated))
            );
            if plans {
                assert_eq!(reader.read_fenced(&(), |c| c.value), Ok(0));
                assert_eq!(job_refused(&graph), None);
            } else {
                assert_eq!(job_refused(&graph), Some(Refusal::Unreplicated));
            }
            open.store(true, Ordering::SeqCst);
            assert_eq!(writer.join().unwrap(), Ok(1));
            assert_eq!(job_refused(&graph), None);
            assert_eq!(value(&graph), 1);
        }
    }

    #[test]
    fn a_withheld_graph_refuses_everything_but_keeps_its_owner_answer() {
        let fixture = Fixture::new();
        let graph = fixture.owned(1, 1_000);
        let admitted = job(&graph);
        graph.withhold(true);
        assert_eq!(job_refused(&graph), Some(Refusal::Unreplicated));
        assert_eq!(
            admitted.read_fenced(&(), |c| c.value),
            Err(FencedError::Refused(Refusal::Unreplicated))
        );
        fixture.provider.set(graph.id(), Ownership::NotOwned);
        assert_eq!(job_refused(&graph), Some(Refusal::NotOwned));
        fixture.grant(&graph, 1, 1_000);
        graph.withhold(false);
        assert_eq!(admitted.read_fenced(&(), |c| c.value), Ok(0));
    }

    #[test]
    fn a_refused_group_runs_no_batch_and_commits_nothing() {
        let fixture = Fixture::new();
        let graph = fixture.owned(1, 1_000);
        let fenced = job(&graph);
        let plain = job(&graph);
        fixture.provider.set(graph.id(), Ownership::Unavailable);
        assert_eq!(
            fenced.write_group_fenced(&(), |_| crate::Growth::NONE, |c| c.value += 1),
            Err(FencedError::Refused(Refusal::Unavailable))
        );
        assert_eq!(
            plain.write_group(&(), |_| crate::Growth::NONE, |c| c.value += 1),
            Err(GroupWriteError::Unavailable)
        );
        assert_eq!(graph.raw_counts(), (0, 0));
    }

    #[test]
    fn a_new_epoch_between_apply_and_answer_is_unconfirmed() {
        let fixture = Fixture::new();
        let graph = fixture.owned(4, 1_000);
        let job = job(&graph);
        let provider = fixture.provider.clone();
        let id = graph.id().clone();
        let clock = fixture.clock.clone();
        // The claim is lost and taken again under epoch 5 while the write
        // runs; the deadline is still valid at the answer.
        let result = job.write_fenced(&(), |c| {
            c.value += 1;
            let lease = OwnershipLease::new(5, clock.at(10_000));
            provider.set(&id, Ownership::Owned(lease));
        });
        assert_eq!(result, Err(FencedError::Unconfirmed(())));
        // Later work under epoch 5 is confirmed.
        assert_eq!(job.write_fenced(&(), |c| c.value), Ok(1));
    }

    #[test]
    fn a_renewal_does_not_confirm_a_write_that_outlived_its_lease() {
        let fixture = Fixture::new();
        let graph = fixture.owned(1, 1_000);
        let job = job(&graph);
        let provider = fixture.provider.clone();
        let id = graph.id().clone();
        let clock = fixture.clock.clone();
        let result = job.write_fenced(&(), |c| {
            c.value += 1;
            clock.advance(1_500);
            // Renewed under the same epoch, after the deadline passed.
            provider.set(
                &id,
                Ownership::Owned(OwnershipLease::new(1, clock.at(9_000))),
            );
        });
        assert_eq!(result, Err(FencedError::Unconfirmed(())));
    }

    #[test]
    fn quarantined_copies_are_never_served() {
        let fixture = Fixture::new();
        let graph = fixture.owned(1, 10_000);
        let other = fixture.owned(1, 10_000);
        let running = job(&graph);
        let queued = job(&graph);

        let quarantine = graph.clone();
        let result = running.write_fenced(&(), move |c| {
            c.value += 1;
            assert!(quarantine.quarantine());
        });
        assert_eq!(result, Err(FencedError::Unconfirmed(())));
        assert!(!graph.quarantine(), "already quarantined");
        assert!(graph.is_quarantined());
        assert_eq!(graph.status(), GraphStatus::Quarantined);
        assert_eq!(
            graph.admit(Lane::Shared).unwrap_err(),
            AdmitError::Fenced(Refusal::Quarantined)
        );
        assert_eq!(
            queued.write_fenced(&(), |c| c.value += 1),
            Err(FencedError::Refused(Refusal::Quarantined))
        );
        assert_eq!(
            queued.read_fenced(&(), |c| c.value),
            Err(FencedError::Refused(Refusal::Quarantined))
        );
        assert_eq!(queued.write(&(), |c| c.value += 1), Err(GraphUnavailable));
        assert_eq!(value(&graph), 1);
        assert_eq!(
            fixture.runtime.quarantined(),
            vec![(graph.tenant().clone(), graph.id().clone())]
        );
        assert!(!other.is_quarantined());
        assert!(other.admit(Lane::Shared).is_ok());

        // Deleting a quarantined graph is still possible.
        drop((running, queued));
        let deletion = fixture.runtime.delete(graph.tenant(), graph.id()).unwrap();
        assert_eq!(graph.status(), GraphStatus::Deleting);
        drop(graph);
        drop(deletion);
        assert!(fixture.runtime.quarantined().is_empty());
    }

    #[test]
    fn quarantine_applies_without_fencing() {
        let runtime: Runtime<u64> = Runtime::new(RuntimeConfig::default());
        let graph = runtime
            .create(&TenantId::new("acme").unwrap(), limits(), 0)
            .unwrap();
        let job = block_on(graph.admit(Lane::Shared).unwrap().start());
        graph.quarantine();
        assert_eq!(
            job.write_fenced(&(), |n| *n += 1),
            Err(FencedError::Refused(Refusal::Quarantined))
        );
        assert_eq!(graph.read_now(|n| *n), Err(GraphUnavailable));
        assert_eq!(graph.status(), GraphStatus::Quarantined);
    }

    #[test]
    fn a_loading_quarantined_graph_reports_quarantined() {
        let runtime: Runtime<u64> = Runtime::new(RuntimeConfig::default());
        let loading = runtime
            .create_loading(&TenantId::new("acme").unwrap(), limits())
            .unwrap();
        let handle = loading.handle();
        assert_eq!(handle.status(), GraphStatus::Loading);
        handle.quarantine();
        assert_eq!(handle.status(), GraphStatus::Quarantined);
        let handle = loading.finish(0).unwrap();
        assert_eq!(handle.status(), GraphStatus::Quarantined);
        assert_eq!(handle.read_now(|n| *n), Err(GraphUnavailable));
    }

    impl crate::Footprint for Counter {
        fn accounted_bytes(&self) -> u64 {
            0
        }
    }

    /// The job's own errors pass through the fenced methods unchanged.
    #[test]
    fn job_errors_pass_through_the_fenced_methods() {
        let fixture = Fixture::new();
        let graph = fixture.owned(1, 10_000);
        let job = job(&graph);
        graph.fail();
        assert_eq!(
            job.write_fenced(&(), |c| c.value += 1),
            Err(FencedError::Job(GraphUnavailable))
        );
        assert_eq!(
            job.read_fenced(&(), |c| c.value),
            Err(FencedError::Job(GraphUnavailable))
        );
        assert_eq!(
            job.write_reserving_fenced(&(), |_| crate::Growth::NONE, |c| c.value += 1),
            Err(FencedError::Job(crate::WriteError::Unavailable))
        );
        assert_eq!(
            job.write_group_fenced(&(), |_| crate::Growth::NONE, |c| c.value += 1),
            Err(FencedError::Job(GroupWriteError::Unavailable))
        );
    }

    /// A state whose commit always fails.
    struct Failing;

    impl GroupCommit for Failing {
        type Error = String;

        fn commit(&mut self) -> Result<(), String> {
            Err("disk".to_owned())
        }
    }

    #[test]
    fn a_failed_commit_passes_through_the_fenced_group() {
        let runtime: Runtime<Failing> = Runtime::new(RuntimeConfig::default());
        let graph = runtime
            .create(&TenantId::new("acme").unwrap(), limits(), Failing)
            .unwrap();
        let job = block_on(graph.admit(Lane::Shared).unwrap().start());
        assert_eq!(
            job.write_group_fenced(&(), |_| crate::Growth::NONE, |_| ()),
            Err(FencedError::Job(GroupWriteError::Commit("disk".to_owned())))
        );
        assert!(graph.is_failed());
    }

    #[test]
    fn a_refused_reservation_passes_through_the_fenced_writes() {
        let provider = Arc::new(FakeProvider::default());
        let clock = ManualClock::new();
        let residency = crate::ResidencyConfig::default()
            .with_budgets(crate::MemoryBudgets::new(10).unwrap())
            .with_graph_overhead(0);
        let runtime: Runtime<Counter> =
            Runtime::with_residency(RuntimeConfig::default(), residency, None);
        runtime
            .enable_fencing(Fencing::new(provider.clone(), clock.clone()))
            .unwrap();
        let counter = Counter {
            value: 0,
            synced: 0,
            clock: clock.clone(),
            sync: None,
            plans: false,
            replicas: None,
        };
        let graph = runtime
            .create(&TenantId::new("acme").unwrap(), limits(), counter)
            .unwrap();
        let lease = OwnershipLease::new(1, clock.at(10_000));
        provider.set(graph.id(), Ownership::Owned(lease));
        let job = job(&graph);
        let too_big = crate::Growth::at_most(1_000);
        assert!(matches!(
            job.write_reserving_fenced(&(), move |_| too_big, |c| c.value += 1),
            Err(FencedError::Job(crate::WriteError::Memory(_)))
        ));
        assert!(matches!(
            job.write_group_fenced(&(), move |_| too_big, |c| c.value += 1),
            Err(FencedError::Job(GroupWriteError::Memory(_)))
        ));
        // Nothing was applied (the group still commits once, as before).
        assert_eq!(graph.raw_value(), 0);
    }

    #[test]
    fn refusals_and_errors_display() {
        for refusal in [
            Refusal::NotOwned,
            Refusal::Unavailable,
            Refusal::DeadlinePassed,
            Refusal::Quarantined,
        ] {
            assert!(!refusal.to_string().is_empty());
            assert!(
                AdmitError::Fenced(refusal)
                    .to_string()
                    .contains(&refusal.to_string())
            );
            let error: FencedError<(), GraphUnavailable> = FencedError::Refused(refusal);
            assert!(error.to_string().contains(&refusal.to_string()));
        }
        let unconfirmed: FencedError<(), GraphUnavailable> = FencedError::Unconfirmed(());
        assert!(unconfirmed.to_string().contains("confirmed"));
        let job: FencedError<(), GraphUnavailable> = FencedError::Job(GraphUnavailable);
        assert_eq!(job.to_string(), GraphUnavailable.to_string());
        assert!(!FencingError::AlreadyEnabled.to_string().is_empty());
        assert!(!FencingError::GraphsRegistered.to_string().is_empty());
        assert!(
            format!(
                "{:?}",
                Fencing::with_system_clock(Arc::new(FakeProvider::default()))
            )
            .contains("Fencing")
        );
        assert!(SystemClock.now() <= Instant::now());
    }
}
