//! Group commit (ADR 0019 decision 4, ADR 0049): one writer at a time runs
//! the writes queued on a graph, in admission order, each as its own atomic
//! batch, with one commit for all of them.
//!
//! # Protocol
//!
//! [`Job::write_group`] and [`Job::write_planned_fenced`] push their write
//! onto the graph's queue, then wait for the graph's *turn*, which one writer
//! has at a time. The writer that gets the turn may wait briefly for a fuller
//! group (see below), then runs the queue in *runs* until its own write is
//! answered. A job whose write another job already ran finds its result
//! delivered when the turn is given back, and leaves without taking the turn
//! or the lock: deliveries happen before the turn is given back. Every write
//! still queued has its own job waiting for the turn, so none is stranded.
//!
//! **A planned run** (ADR 0049) takes the writes at the front of the queue
//! that can be planned, if the state plans ([`GroupCommit::plan_group`]):
//!
//! 1. under the *shared* lock it checks the fence, then for each write
//!    reserves the batch's growth (ADR 0023) and plans its outcome;
//! 2. with *no* graph lock it makes the planned batches durable
//!    ([`GroupPlan::persist`]). Reads run meanwhile, on the state before the
//!    run, which is the last durable one;
//! 3. under the *exclusive* lock it applies the batches, checks that each did
//!    what was planned, settles the graph's accounted bytes and releases the
//!    reservations;
//! 4. it delivers the results.
//!
//! **A locked run** takes the writes at the front that cannot be planned, all
//! of them if the state does not plan. Under the exclusive lock it reserves
//! and runs each batch, calls [`GroupCommit::commit`] once, delivers every
//! result, settles the bytes and releases the reservations. Its writes are
//! taken from the queue only once the lock is held. Taken earlier, writes
//! that queue while the writer waits for the lock behind a reader would need
//! a second commit.
//!
//! **A plan stays valid** because nothing else changes the state before it is
//! applied. Another group needs the turn. Every other write takes the
//! exclusive lock, finds that a run is planned, and then lets the lock go and
//! waits for the turn first (`GraphCell::lock_exclusive`). The mark is set
//! under the shared lock, so a writer that finds it unset knows that no plan
//! can start before it releases the lock. Nothing takes the turn while
//! holding the lock.
//!
//! # Waiting for a fuller group
//!
//! Writers that each wait for their answer return shortly after a commit. A
//! group that started at once would miss them, and they would alternate in
//! two halves, each commit carrying half of the writes it could. So the
//! writer with the turn waits, holding no graph lock, until as many writes
//! are queued as there were writers around the end of the previous group:
//! those it answered plus those already queued then. The wait ends at the
//! latest a tenth of the previous commit's duration after that group's end,
//! and never later than [`MAX_WAIT`] after it ([`wait_limit`]).
//!
//! - A lone writer expects one write, its own, and never waits.
//! - A writer that arrives after the limit does not wait either.
//! - When a writer has left, one group waits in vain, for at most the limit,
//!   and the next one expects one writer less.
//! - Writers that need longer than the limit to return cost each group at
//!   most the limit, a tenth of a commit.
//!
//! The limit follows the commit because a fixed one would be wrong on other
//! disks: 0.3 ms is a tenth of a 3 ms sync, and three times a 0.1 ms one.
//!
//! # Guarantees
//!
//! **Invariant.** Every result is delivered after the commit that covers it
//! and after its batch is visible. A write whose batch did not run (graph
//! failed or unloaded, a panic in an earlier batch of the group) finds no
//! result and answers [`GroupWriteError::Unavailable`].
//!
//! **Failure.** A failed commit fails the graph (ADR 0019 decision 5). In a
//! locked run that happens before the lock is released, so no later job
//! observes the uncommitted batches. In a planned run the state never held
//! them. A planned run that is durable but does not do what was planned fails
//! the graph too, under the exclusive lock: memory is then behind the log,
//! and only recovery may serve the graph.
//!
//! **Fencing** (ADR 0026 decision 4, `fence.rs`). The writer checks the
//! ownership fence once per run, under the lock and before any of its batches
//! is planned or runs; a refusal is delivered to every queued write, none of
//! which ran.
//! [`Job::write_group_fenced`] confirms the lease after the lock is
//! released, that is after the sync: a write synced under a lease that
//! cannot be confirmed by then is reported as unconfirmed, never as not
//! applied.
//!
//! Cost: one queue push and one pop per job, `O(1)`, and one commit per run
//! instead of one per write.

use std::any::Any;
use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use crate::budget::Reservation;
use crate::fence::{FencedError, Refusal, Ticket};
use crate::graph::{GraphCell, Job, LockObserver, PanicMarker, ReleaseNotice, Standing};
use crate::replicate::{Wait, Waiting};
use crate::residency::{Growth, MemoryError};

/// The longest wait for a fuller group, whatever the last commit took.
const MAX_WAIT: Duration = Duration::from_millis(1);

/// How often a committed run looks whether a lapsed lease was renewed.
const LAPSED_POLL: Duration = Duration::from_millis(20);

/// How long after the end of a group the next one may wait for the writers
/// seen around that end, when its commit took `commit`.
fn wait_limit(commit: Duration) -> Duration {
    (commit / 10).min(MAX_WAIT)
}

/// A state whose applied writes are made durable together, once per critical
/// section ([`Job::write_group`]).
pub trait GroupCommit {
    /// Why a commit failed; every write of the group receives a clone.
    type Error: Clone + Send + Sync + 'static;

    /// Makes every write applied since the last call durable. Called under
    /// the exclusive lock, once after the batches of a group ran. An error
    /// fails the graph before the lock is released.
    ///
    /// # Errors
    ///
    /// When the writes could not be made durable; their outcome is unknown.
    fn commit(&mut self) -> Result<(), Self::Error>;

    /// Whether new writes may run. Called under a graph lock before a run;
    /// `false` refuses every queued write with [`Refusal::Unreplicated`].
    fn accepts_writes(&self) -> bool {
        true
    }

    /// Waits until what [`Self::commit`] made durable is committed on every
    /// node that must have it ([`CommitGate`](crate::CommitGate)). Called
    /// under the exclusive lock.
    ///
    /// # Errors
    ///
    /// When the wait ended without a commit; the outcome of the writes is
    /// unknown.
    fn replicate(&mut self, _waiting: &mut Waiting<'_>) -> Result<(), Self::Error> {
        Ok(())
    }

    /// Starts the plan of a run on this state ([ADR 0049]), called under the
    /// shared lock. `None`, the default, means that every write of this state
    /// runs and commits under the exclusive lock.
    ///
    /// [ADR 0049]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0049-reads-during-a-durable-commit.md
    fn plan_group(&self) -> Option<Box<dyn GroupPlan<Self>>>
    where
        Self: Sized,
    {
        None
    }
}

/// What the batches of a run will do, filled by [`PlannedBatch::plan`] under
/// the shared lock ([ADR 0049]).
///
/// [ADR 0049]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0049-reads-during-a-durable-commit.md
pub trait GroupPlan<S: GroupCommit>: Any {
    /// Makes every planned batch durable. Called once with no graph lock,
    /// before any of them is applied.
    ///
    /// # Errors
    ///
    /// When the batches could not be made durable; their outcome is unknown
    /// and the graph is failed.
    fn persist(&mut self) -> Result<(), S::Error>;

    /// Waits until what [`Self::persist`] made durable is committed on every
    /// node that must have it. Called with no graph lock.
    ///
    /// # Errors
    ///
    /// As [`GroupCommit::replicate`].
    fn replicate(&mut self, _waiting: &mut Waiting<'_>) -> Result<(), S::Error> {
        Ok(())
    }

    /// Whether [`Self::replicate`] waits for other nodes. The lease is then
    /// checked again before the run is applied.
    fn is_replicated(&self) -> bool {
        false
    }

    /// The error of a run that may be committed, but whose node lost the
    /// graph before it could show it.
    fn unconfirmed(&self) -> S::Error {
        self.diverged()
    }

    /// Whether the run should take no further batch.
    fn is_full(&self) -> bool {
        false
    }

    /// Called under the exclusive lock once every batch is applied, before
    /// the graph's bytes are settled.
    fn finish(&mut self, _state: &mut S) {}

    /// The error of a run that is durable but was not applied as planned; the
    /// graph is failed.
    fn diverged(&self) -> S::Error;
}

/// A batch for [`Job::write_planned_fenced`]: its outcome can be decided under
/// the shared lock, before it is applied. In every method `plan` is the value
/// that [`GroupCommit::plan_group`] returned.
pub trait PlannedBatch<S: GroupCommit>: Send + 'static {
    /// What the batch answers.
    type Answer: Send + 'static;

    /// Whether this batch can be planned. Otherwise it runs and commits under
    /// the exclusive lock.
    fn plannable(&self) -> bool;

    /// The growth of the batch on `state`, when it is not planned.
    fn growth(&self, state: &S) -> Growth;

    /// Runs the batch under the exclusive lock, before its commit, when it is
    /// not planned.
    fn run(self, state: &mut S) -> Self::Answer;

    /// The growth the batch adds after the batches already in `plan`. Called
    /// just before [`Self::plan`], which follows unless the growth is refused.
    fn planned_growth(&self, state: &S, plan: &mut dyn Any) -> Growth;

    /// Decides the outcome of the batch after the batches already in `plan`.
    fn plan(&mut self, state: &S, plan: &mut dyn Any);

    /// Applies the planned, durable batch under the exclusive lock; `None` if
    /// it did anything else than planned, which fails the graph.
    fn apply(self, state: &mut S, plan: &mut dyn Any) -> Option<Self::Answer>;
}

impl GroupCommit for crate::durable::DurableLog {
    type Error = crate::durable::DurabilityError;

    fn commit(&mut self) -> Result<(), Self::Error> {
        self.sync().map(|_| ())
    }
}

/// Why [`Job::write_group`] returned no result.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum GroupWriteError<E> {
    /// The graph has failed or is not resident, or an earlier batch of the
    /// group panicked: the batch did not run.
    Unavailable,
    /// The batch's growth could not be reserved (ADR 0023): the batch did
    /// not run.
    Memory(MemoryError),
    /// The batch ran but its commit failed; the graph is failed and the
    /// outcome of the batch is unknown.
    Commit(E),
}

impl<E: fmt::Display> fmt::Display for GroupWriteError<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unavailable => f.write_str("graph is unavailable"),
            Self::Memory(error) => write!(f, "{error}"),
            Self::Commit(error) => write!(f, "commit failed: {error}"),
        }
    }
}

impl<E: fmt::Debug + fmt::Display> std::error::Error for GroupWriteError<E> {}

/// What a fenced group write returns.
type FencedWrite<R, E> = Result<R, FencedError<R, GroupWriteError<E>>>;

/// Delivers one write's result after the group's commit; the commit error
/// is passed type-erased and downcast by the closure that queued it.
type Delivery = Box<dyn FnOnce(Result<(), &(dyn Any + Send + Sync)>) + Send>;

/// One batch of a locked run: its delivery and its reservation, released
/// after the graph's bytes are settled.
pub(crate) struct Applied {
    deliver: Delivery,
    _reservation: Option<Reservation>,
}

impl Applied {
    /// A batch that did not run; its refusal has landed.
    fn unrun() -> Self {
        Self {
            deliver: Box::new(|_| {}),
            _reservation: None,
        }
    }
}

/// One write waiting in a graph's group-commit queue. Dropped without a call,
/// it leaves no result.
pub(crate) type Queued<S> = Box<dyn QueuedWrite<S>>;

/// What the writer with the turn does with a queued write: [`Self::run`], or
/// [`Self::plan`], [`Self::apply`] and [`Self::deliver`] in this order.
pub(crate) trait QueuedWrite<S>: Send {
    /// Runs the batch under the exclusive lock with the lease the fence check
    /// accepted, or takes the fence's refusal, in which case it does not run.
    fn run(
        self: Box<Self>,
        cell: &GraphCell<S>,
        fenced: Result<(&mut S, Ticket), Refusal>,
    ) -> Applied;

    /// Whether the write can be planned; the other methods are only called
    /// if it can.
    fn plannable(&self) -> bool {
        false
    }

    /// Reserves the growth of the batch and plans it, under the shared lock.
    /// `false` if the reservation was refused: the refusal has landed and the
    /// batch is not part of the run.
    fn plan(&mut self, _cell: &GraphCell<S>, _state: &S, _plan: &mut dyn Any) -> bool {
        unreachable!("only a plannable write is planned")
    }

    /// Applies the planned batch; `false` if it did not do what was planned.
    fn apply(&mut self, _state: &mut S, _plan: &mut dyn Any) -> bool {
        unreachable!("only a plannable write is planned")
    }

    /// Gives back the reservation, once the graph's bytes are settled.
    fn release(&mut self) {}

    /// Lands the result of an applied batch, or the run's commit error.
    fn deliver(self: Box<Self>, _committed: Result<Ticket, &(dyn Any + Send + Sync)>) {
        unreachable!("only a plannable write is planned")
    }
}

/// The writes waiting on a graph, and what the wait for a fuller group needs.
pub(crate) struct GroupQueue<S> {
    items: VecDeque<Queued<S>>,
    /// Writers seen around the end of the previous group: those it answered
    /// plus those already queued then.
    expected: usize,
    /// Until when the next group may wait for them; `None` before the first
    /// group.
    until: Option<Instant>,
    /// The number of writes a waiting writer asked for; `0` when none waits.
    wanted: usize,
    /// How many groups waited, and how many of those waited in vain.
    #[cfg(test)]
    waits: (usize, usize),
}

impl<S> Default for GroupQueue<S> {
    fn default() -> Self {
        Self {
            items: VecDeque::new(),
            expected: 0,
            until: None,
            wanted: 0,
            #[cfg(test)]
            waits: (0, 0),
        }
    }
}

/// Group commit of one graph: its queue and the turn to run it.
pub(crate) struct Group<S> {
    queue: parking_lot::Mutex<GroupQueue<S>>,
    /// Signalled when the queue holds the writes a waiting writer wants.
    filled: parking_lot::Condvar,
    /// Whether a writer has the turn.
    turn: parking_lot::Mutex<bool>,
    /// Signalled when the turn is given back.
    turn_free: parking_lot::Condvar,
    /// Whether the writer with the turn has planned a run that is not applied
    /// yet. Set under the shared graph lock.
    planned: AtomicBool,
}

impl<S> Default for Group<S> {
    fn default() -> Self {
        Self {
            queue: parking_lot::Mutex::default(),
            filled: parking_lot::Condvar::new(),
            turn: parking_lot::Mutex::new(false),
            turn_free: parking_lot::Condvar::new(),
            planned: AtomicBool::new(false),
        }
    }
}

impl<S> Group<S> {
    /// Queues a write, waking a writer that waits for exactly this many.
    fn push(&self, queued: Queued<S>) {
        let mut queue = self.queue.lock();
        queue.items.push_back(queued);
        if queue.wanted > 0 && queue.items.len() >= queue.wanted {
            self.filled.notify_one();
        }
    }

    /// Waits for the turn, or until `delivered`: another writer then ran this
    /// job's write, and the job leaves without the turn. Every result is
    /// delivered before the turn is given back, so none is missed.
    pub(crate) fn take_turn(&self, delivered: impl Fn() -> bool) -> Option<Turn<'_, S>> {
        let mut taken = self.turn.lock();
        loop {
            if delivered() {
                return None;
            }
            if !*taken {
                *taken = true;
                return Some(Turn(self));
            }
            self.turn_free.wait(&mut taken);
        }
    }

    /// Waits for a fuller group (see the module documentation).
    fn wait(&self) {
        let mut queue = self.queue.lock();
        let Some(until) = queue.until else { return };
        if queue.items.len() >= queue.expected || Instant::now() >= until {
            return;
        }
        queue.wanted = queue.expected;
        let mut in_vain = false;
        while !in_vain && queue.items.len() < queue.expected {
            in_vain = self.filled.wait_until(&mut queue, until).timed_out();
        }
        queue.wanted = 0;
        #[cfg(test)]
        {
            queue.waits.0 += 1;
            queue.waits.1 += usize::from(in_vain);
        }
    }

    /// Whether a run is planned and not applied yet. Under the exclusive
    /// graph lock, `false` holds until that lock is released.
    pub(crate) fn is_planned(&self) -> bool {
        self.planned.load(Ordering::Acquire)
    }

    /// Takes the write at the front of the queue if `take` accepts it.
    fn pop_if(&self, take: impl FnOnce(&Queued<S>) -> bool) -> Option<Queued<S>> {
        let mut queue = self.queue.lock();
        if queue.items.front().is_some_and(take) {
            queue.items.pop_front()
        } else {
            None
        }
    }

    /// Writes queued now.
    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn queued(&self) -> usize {
        self.queue.lock().items.len()
    }

    /// Takes every queued write.
    fn drain(&self) -> Vec<Queued<S>> {
        self.queue.lock().items.drain(..).collect()
    }

    /// Refuses every queued write and wakes the jobs that wait for them. For
    /// the writer with the turn, which keeps it.
    fn refuse(&self, cell: &GraphCell<S>, refusal: Refusal) {
        let queued = self.drain();
        if queued.is_empty() {
            return;
        }
        for write in queued {
            let _unrun = write.run(cell, Err(refusal));
        }
        // A job that saw no result yet is waiting once this lock is free.
        drop(self.turn.lock());
        self.turn_free.notify_all();
    }

    /// Notes the end of a group of `answered` writes whose commit took
    /// `commit`.
    fn ended(&self, answered: usize, commit: Duration) {
        let mut queue = self.queue.lock();
        queue.expected = answered + queue.items.len();
        queue.until = Some(Instant::now() + wait_limit(commit));
    }
}

/// The turn to run a graph's queued writes, given back when dropped.
pub(crate) struct Turn<'a, S>(&'a Group<S>);

impl<S> Drop for Turn<'_, S> {
    fn drop(&mut self) {
        *self.0.turn.lock() = false;
        self.0.turn_free.notify_all();
    }
}

/// Marks a planned run until dropped.
struct Planned<'a>(&'a AtomicBool);

impl<'a> Planned<'a> {
    fn mark(planned: &'a AtomicBool) -> Self {
        planned.store(true, Ordering::Release);
        Self(planned)
    }
}

impl Drop for Planned<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

/// What happened to one queued write.
enum Landed<R, E> {
    /// Ran and committed, under the accepted lease.
    Done(R, Ticket),
    /// Its growth could not be reserved; it did not run.
    Memory(MemoryError),
    /// Ran; the group's commit failed.
    Commit(E),
    /// The fence refused the graph; it did not run.
    Refused(Refusal),
}

/// Where a queued write's result lands; empty if its batch never ran.
type ResultSlot<R, E> = Arc<parking_lot::Mutex<Option<Landed<R, E>>>>;

/// A run's type-erased commit error.
fn commit_error<S: GroupCommit>(error: &(dyn Any + Send + Sync)) -> S::Error {
    error
        .downcast_ref::<S::Error>()
        .expect("a group commits with its own state's error type")
        .clone()
}

/// The start of a batch in a locked run: the state, the accepted lease and
/// the reservation, or `None` with the refusal landed.
fn start_locked<'a, S: GroupCommit, R>(
    cell: &GraphCell<S>,
    fenced: Result<(&'a mut S, Ticket), Refusal>,
    landing: &ResultSlot<R, S::Error>,
    growth: impl FnOnce(&S) -> Growth,
) -> Option<(&'a mut S, Ticket, Option<Reservation>)> {
    let refusal = match fenced {
        Ok((state, ticket)) => match cell.reserve_growth(|| growth(state)) {
            Ok(reservation) => return Some((state, ticket, reservation)),
            Err(error) => Landed::Memory(error),
        },
        Err(refusal) => Landed::Refused(refusal),
    };
    *landing.lock() = Some(refusal);
    None
}

/// The end of a batch in a locked run, which answers `result` once committed.
fn ran<S: GroupCommit, R: Send + 'static>(
    landing: ResultSlot<R, S::Error>,
    result: R,
    ticket: Ticket,
    reservation: Option<Reservation>,
) -> Applied {
    Applied {
        deliver: Box::new(move |committed| {
            *landing.lock() = Some(match committed {
                Ok(()) => Landed::Done(result, ticket),
                Err(error) => Landed::Commit(commit_error::<S>(error)),
            });
        }),
        _reservation: reservation,
    }
}

/// A write given as two closures: always part of a locked run.
struct ClosureWrite<S: GroupCommit, G, W, R> {
    growth: G,
    work: W,
    landing: ResultSlot<R, S::Error>,
}

impl<S, G, W, R> QueuedWrite<S> for ClosureWrite<S, G, W, R>
where
    S: GroupCommit,
    G: FnOnce(&S) -> Growth + Send,
    W: FnOnce(&mut S) -> R + Send,
    R: Send + 'static,
{
    fn run(
        self: Box<Self>,
        cell: &GraphCell<S>,
        fenced: Result<(&mut S, Ticket), Refusal>,
    ) -> Applied {
        let Some((state, ticket, reservation)) =
            start_locked(cell, fenced, &self.landing, self.growth)
        else {
            return Applied::unrun();
        };
        let result = (self.work)(state);
        ran::<S, R>(self.landing, result, ticket, reservation)
    }
}

/// A write that can be planned.
struct PlannedWrite<S: GroupCommit, B: PlannedBatch<S>> {
    /// `None` once applied.
    batch: Option<B>,
    answer: Option<B::Answer>,
    reservation: Option<Reservation>,
    landing: ResultSlot<B::Answer, S::Error>,
}

impl<S: GroupCommit, B: PlannedBatch<S>> QueuedWrite<S> for PlannedWrite<S, B> {
    fn run(
        self: Box<Self>,
        cell: &GraphCell<S>,
        fenced: Result<(&mut S, Ticket), Refusal>,
    ) -> Applied {
        let batch = self.batch.expect("a write runs once");
        let Some((state, ticket, reservation)) =
            start_locked(cell, fenced, &self.landing, |state| batch.growth(state))
        else {
            return Applied::unrun();
        };
        let result = batch.run(state);
        ran::<S, _>(self.landing, result, ticket, reservation)
    }

    fn plannable(&self) -> bool {
        self.batch.as_ref().is_some_and(PlannedBatch::plannable)
    }

    fn plan(&mut self, cell: &GraphCell<S>, state: &S, plan: &mut dyn Any) -> bool {
        let batch = self.batch.as_mut().expect("a write is planned once");
        match cell.reserve_growth(|| batch.planned_growth(state, plan)) {
            Ok(reservation) => {
                self.reservation = reservation;
                batch.plan(state, plan);
                true
            }
            Err(error) => {
                *self.landing.lock() = Some(Landed::Memory(error));
                false
            }
        }
    }

    fn apply(&mut self, state: &mut S, plan: &mut dyn Any) -> bool {
        let batch = self.batch.take().expect("a write is applied once");
        self.answer = batch.apply(state, plan);
        self.answer.is_some()
    }

    fn release(&mut self) {
        self.reservation = None;
    }

    fn deliver(self: Box<Self>, committed: Result<Ticket, &(dyn Any + Send + Sync)>) {
        *self.landing.lock() = Some(match committed {
            Ok(ticket) => Landed::Done(
                self.answer.expect("an applied batch has its answer"),
                ticket,
            ),
            Err(error) => Landed::Commit(commit_error::<S>(error)),
        });
    }
}

impl<S: GroupCommit + 'static> Job<S> {
    /// Runs a write batch under the exclusive lock with group commit (ADR
    /// 0019 decision 4). Blocking: run it on a worker thread.
    ///
    /// The write is queued on the graph. One writer at a time takes the
    /// lock, runs every queued write in admission order, each as its own
    /// atomic batch, calls [`GroupCommit::commit`] once for all of them,
    /// delivers every result, settles the graph's accounted bytes and
    /// releases the reservations, all before releasing the lock. A job whose
    /// write another job ran returns its result without taking the lock. A
    /// failed commit fails the graph before the lock is released.
    ///
    /// Before it takes the lock, that writer may wait for the writers of the
    /// previous group to return: at most a tenth of the previous commit's
    /// duration, and at most 1 ms. A lone writer never waits.
    ///
    /// `growth` runs under the lock on the state left by the earlier batches
    /// of the group, and its [`Growth`] is reserved as by
    /// [`Self::write_reserving`]; [`Growth::NONE`] reserves nothing. `work`
    /// applies the batch and prepares its commit (for a durable graph:
    /// stages its log record). The result is returned only after
    /// [`GroupCommit::commit`] succeeded for the whole group.
    ///
    /// # Errors
    ///
    /// [`GroupWriteError::Unavailable`] or [`GroupWriteError::Memory`] if the
    /// batch did not run; [`GroupWriteError::Commit`] if it ran and the
    /// commit failed, in which case the graph has been failed under the lock.
    ///
    /// With ownership fencing (`fence.rs`) the fence is checked under the
    /// lock before the group runs (a refusal is
    /// [`GroupWriteError::Unavailable`]), but the lease is not confirmed
    /// after the sync: use [`Self::write_group_fenced`] to answer clients
    /// for a fenced graph.
    pub fn write_group<R: Send + 'static>(
        &self,
        observer: &impl LockObserver,
        growth: impl FnOnce(&S) -> Growth + Send + 'static,
        work: impl FnOnce(&mut S) -> R + Send + 'static,
    ) -> Result<R, GroupWriteError<S::Error>> {
        match self.queue_and_run(observer, growth, work) {
            Some(Landed::Done(result, _)) => Ok(result),
            Some(Landed::Memory(error)) => Err(GroupWriteError::Memory(error)),
            Some(Landed::Commit(error)) => Err(GroupWriteError::Commit(error)),
            Some(Landed::Refused(_)) | None => Err(GroupWriteError::Unavailable),
        }
    }

    /// [`Self::write_group`] with ownership fencing (`fence.rs`): the fence
    /// is checked under the lock before any batch of the group runs, and the
    /// lease is confirmed after the lock is released, so after the commit
    /// (the log sync of a durable graph).
    ///
    /// # Errors
    ///
    /// [`FencedError::Refused`] if fencing refused the graph (the batch did
    /// not run); [`FencedError::Unconfirmed`] with the result if the batch
    /// was applied and committed but the lease could not be confirmed
    /// afterwards (the write stays committed; its outcome is unknown to the
    /// client, who retries with the same idempotency key on the current
    /// owner); [`FencedError::Job`] with the errors of
    /// [`Self::write_group`].
    pub fn write_group_fenced<R: Send + 'static>(
        &self,
        observer: &impl LockObserver,
        growth: impl FnOnce(&S) -> Growth + Send + 'static,
        work: impl FnOnce(&mut S) -> R + Send + 'static,
    ) -> FencedWrite<R, S::Error> {
        self.confirmed(self.queue_and_run(observer, growth, work))
    }

    /// [`Self::write_group_fenced`] for a batch that can be planned. If the
    /// state plans too ([`GroupCommit::plan_group`]), the batch is planned
    /// under the shared lock, made durable with no graph lock, and only then
    /// applied under the exclusive lock, so reads run while it is synced
    /// ([ADR 0049]). They see the batch once it is durable, never before, and
    /// this returns once they can.
    ///
    /// # Errors
    ///
    /// As [`Self::write_group_fenced`]. [`GroupWriteError::Commit`] is also
    /// the answer of a batch that is durable but was not applied as planned;
    /// the graph is then failed, like after a failed commit.
    ///
    /// [ADR 0049]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0049-reads-during-a-durable-commit.md
    #[allow(clippy::type_complexity)] // The errors of `write_group_fenced`.
    pub fn write_planned_fenced<B: PlannedBatch<S>>(
        &self,
        observer: &impl LockObserver,
        batch: B,
    ) -> Result<B::Answer, FencedError<B::Answer, GroupWriteError<S::Error>>> {
        let slot: ResultSlot<B::Answer, S::Error> = Arc::new(parking_lot::Mutex::new(None));
        let queued = Box::new(PlannedWrite {
            batch: Some(batch),
            answer: None,
            reservation: None,
            landing: Arc::clone(&slot),
        });
        self.confirmed(self.enqueue(observer, queued, &slot))
    }

    /// Confirms the lease of a write that ran, after its lock is released.
    fn confirmed<R>(&self, landed: Option<Landed<R, S::Error>>) -> FencedWrite<R, S::Error> {
        match landed {
            Some(Landed::Done(result, ticket)) if self.cell().confirm(ticket) => Ok(result),
            Some(Landed::Done(result, _)) => Err(FencedError::Unconfirmed(result)),
            Some(Landed::Memory(error)) => Err(FencedError::Job(GroupWriteError::Memory(error))),
            Some(Landed::Commit(error)) => Err(FencedError::Job(GroupWriteError::Commit(error))),
            Some(Landed::Refused(refusal)) => Err(FencedError::Refused(refusal)),
            None => Err(FencedError::Job(GroupWriteError::Unavailable)),
        }
    }

    /// Queues one write and runs the group (see [`Self::write_group`]);
    /// returns what happened to that write, `None` if its batch never ran.
    fn queue_and_run<R: Send + 'static>(
        &self,
        observer: &impl LockObserver,
        growth: impl FnOnce(&S) -> Growth + Send + 'static,
        work: impl FnOnce(&mut S) -> R + Send + 'static,
    ) -> Option<Landed<R, S::Error>> {
        let slot: ResultSlot<R, S::Error> = Arc::new(parking_lot::Mutex::new(None));
        let queued = Box::new(ClosureWrite {
            growth,
            work,
            landing: Arc::clone(&slot),
        });
        self.enqueue(observer, queued, &slot)
    }

    /// Queues `queued` and runs the group; returns what landed in `slot`.
    fn enqueue<R>(
        &self,
        observer: &impl LockObserver,
        queued: Queued<S>,
        slot: &ResultSlot<R, S::Error>,
    ) -> Option<Landed<R, S::Error>> {
        let cell = self.cell();
        cell.group.push(queued);
        run_group(cell, observer, || slot.lock().is_some());
        slot.lock().take()
    }
}

/// How a run ended.
enum Run {
    /// It answered this many writes, with a commit of this duration.
    Answered(usize, Duration),
    /// The state does not plan; nothing was done.
    Unplanned,
    /// The graph takes no write. Every queued write was dropped or refused.
    Refused,
}

/// Takes the turn and, unless this job's own write was `delivered` by another
/// job meanwhile, runs the queued writes of `cell` until it is.
fn run_group<S: GroupCommit + 'static>(
    cell: &GraphCell<S>,
    observer: &impl LockObserver,
    delivered: impl Fn() -> bool,
) {
    // Declared first so it runs last: after the lock is released.
    let _released = ReleaseNotice(observer);
    observer.before_lock();
    let Some(_turn) = cell.group.take_turn(&delivered) else {
        observer.lock_acquired();
        return;
    };
    cell.group.wait();
    let mut plans = true;
    // The queue is in admission order, so this job's write is reached after
    // the writes before it, whatever arrives later.
    while !delivered() {
        let planned = plans
            && cell
                .group
                .queue
                .lock()
                .items
                .front()
                .is_some_and(|queued| queued.plannable());
        let run = if planned {
            run_planned(cell, observer)
        } else {
            run_locked(cell, observer, plans)
        };
        match run {
            Run::Answered(0, _) | Run::Refused => return,
            Run::Answered(writes, commit) => cell.group.ended(writes, commit),
            Run::Unplanned => plans = false,
        }
    }
}

/// Drops every queued write of a graph that takes none.
fn refuse_all<S>(cell: &GraphCell<S>) -> Run {
    drop(cell.group.drain());
    Run::Refused
}

/// What a run does each time it looks whether its commit is complete: it
/// refuses the writes behind a blocked commit, and gives up if the graph can
/// no longer commit under the lease of `ticket`.
fn waiting<S>(cell: &GraphCell<S>, ticket: Ticket, locked: bool) -> impl FnMut(Wait) -> bool + '_ {
    move |wait| {
        let blocked = wait == Wait::Blocked;
        if locked {
            cell.withhold_for_commit(blocked);
        }
        if blocked {
            cell.group.refuse(cell, Refusal::Unreplicated);
        }
        !matches!(cell.standing(ticket), Standing::Lost)
    }
}

/// Waits until the node may serve the graph under the claim of `ticket`, so
/// that a committed run is shown only by its leader. `None` if the claim is
/// lost. The lease may have been renewed since: the new ticket has its
/// deadline.
fn still_leading<S>(cell: &GraphCell<S>, ticket: Ticket) -> Option<Ticket> {
    loop {
        match cell.standing(ticket) {
            Standing::Valid(ticket) => return Some(ticket),
            Standing::Lost => return None,
            Standing::Lapsed => {
                cell.group.refuse(cell, Refusal::DeadlinePassed);
                std::thread::sleep(LAPSED_POLL);
            }
        }
    }
}

/// A planned run (see the module documentation). The caller has the turn.
fn run_planned<S: GroupCommit + 'static>(cell: &GraphCell<S>, observer: &impl LockObserver) -> Run {
    let _planned;
    // Declared after the mark so it drops first: a panic in any step
    // publishes the failure before another writer goes on.
    let _marker = PanicMarker(&cell.failed);
    let mut ready: Vec<Queued<S>> = Vec::new();
    let mut writes = 0;
    let (mut plan, mut ticket) = {
        let guard = cell.slot.read();
        if guard.failed || cell.failed_flag() {
            cell.mark_failed();
            observer.lock_acquired();
            return refuse_all(cell);
        }
        let Some(state) = guard.state.as_ref() else {
            observer.lock_acquired();
            return refuse_all(cell);
        };
        let Some(mut plan) = state.plan_group() else {
            return Run::Unplanned;
        };
        // Once for the whole run, before any batch is planned.
        let ticket = match cell.fence_check_write(state) {
            Ok(ticket) => ticket,
            Err(refusal) => {
                observer.lock_acquired();
                for queued in cell.group.drain() {
                    let _unrun = queued.run(cell, Err(refusal));
                }
                return Run::Refused;
            }
        };
        _planned = Planned::mark(&cell.group.planned);
        while !plan.is_full()
            && let Some(mut queued) = cell.group.pop_if(|queued| queued.plannable())
        {
            writes += 1;
            if queued.plan(cell, state, &mut *plan) {
                ready.push(queued);
            }
        }
        (plan, ticket)
    };
    let committing = Instant::now();
    let persisted = plan
        .persist()
        .and_then(|()| plan.replicate(&mut waiting(cell, ticket, false)))
        .and_then(|()| {
            if plan.is_replicated() {
                ticket = still_leading(cell, ticket).ok_or_else(|| plan.unconfirmed())?;
            }
            Ok(())
        });
    let commit = committing.elapsed();
    let committed = persisted.and_then(|()| apply_planned(cell, observer, &mut ready, &mut *plan));
    if committed.is_err() {
        // The state holds no batch of the run, or the lock that applied a
        // part of them has already failed the graph.
        cell.mark_failed();
        observer.lock_acquired();
    }
    let answer = committed
        .as_ref()
        .map(|()| ticket)
        .map_err(|error| error as &(dyn Any + Send + Sync));
    for queued in ready {
        queued.deliver(answer);
    }
    Run::Answered(writes, commit)
}

/// Applies a durable run under the exclusive lock, checking that every batch
/// does what was planned.
fn apply_planned<S: GroupCommit + 'static>(
    cell: &GraphCell<S>,
    observer: &impl LockObserver,
    ready: &mut [Queued<S>],
    plan: &mut dyn GroupPlan<S>,
) -> Result<(), S::Error> {
    let mut guard = cell.slot.write();
    observer.lock_acquired();
    // A reader may have failed the graph during the sync: the run is durable
    // but is not served.
    if guard.failed || cell.failed_flag() {
        return Err(plan.diverged());
    }
    let slot = &mut *guard;
    let Some(state) = slot.state.as_mut() else {
        return Err(plan.diverged());
    };
    // Stays set, also if a batch unwinds, unless every batch is applied.
    slot.failed = true;
    for queued in &mut *ready {
        if !queued.apply(state, &mut *plan) {
            cell.mark_failed();
            return Err(plan.diverged());
        }
    }
    plan.finish(state);
    cell.settle_from(state);
    for queued in ready {
        queued.release();
    }
    slot.failed = false;
    Ok(())
}

/// A locked run (see the module documentation), up to the next write that can
/// be planned if the state `plans`. The caller has the turn.
fn run_locked<S: GroupCommit>(
    cell: &GraphCell<S>,
    observer: &impl LockObserver,
    plans: bool,
) -> Run {
    let mut guard = cell.slot.write();
    observer.lock_acquired();
    if guard.failed || cell.failed_flag() {
        cell.mark_failed();
        return refuse_all(cell);
    }
    // Declared after the guard so it drops first: an unwinding writer
    // publishes the failure before the lock is released.
    let _marker = PanicMarker(&cell.failed);
    let slot = &mut *guard;
    let Some(state) = slot.state.as_mut() else {
        return refuse_all(cell);
    };
    // Once for the whole run, before any batch runs.
    let ticket = match cell.fence_check_write(state) {
        Ok(ticket) => ticket,
        Err(refusal) => {
            for queued in cell.group.drain() {
                let _unrun = queued.run(cell, Err(refusal));
            }
            return Run::Refused;
        }
    };
    // Taken under the graph lock, so the run is every write queued by now.
    let batch: Vec<Queued<S>> =
        std::iter::from_fn(|| cell.group.pop_if(|queued| !(plans && queued.plannable()))).collect();
    if batch.is_empty() {
        return Run::Answered(0, Duration::ZERO);
    }
    let writes = batch.len();
    slot.failed = true;
    let applied: Vec<Applied> = batch
        .into_iter()
        .map(|queued| queued.run(cell, Ok((&mut *state, ticket))))
        .collect();
    let committing = Instant::now();
    let committed = state.commit().and_then(|()| {
        let replicated = state.replicate(&mut waiting(cell, ticket, true));
        cell.withhold_for_commit(false);
        replicated
    });
    let commit = committing.elapsed();
    if committed.is_err() {
        cell.mark_failed();
    }
    let erased = committed
        .as_ref()
        .map(|_| ())
        .map_err(|error| error as &(dyn Any + Send + Sync));
    let mut reservations = Vec::with_capacity(applied.len());
    for Applied {
        deliver,
        _reservation,
    } in applied
    {
        deliver(erased);
        reservations.push(_reservation);
    }
    cell.settle_from(state);
    drop(reservations);
    slot.failed = false;
    Run::Answered(writes, commit)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        AdmissionLimits, GraphHandle, Lane, Runtime, RuntimeConfig, TenantId, TenantQuotas,
    };
    use std::sync::mpsc;

    /// Counts its commits, each lasting `commit`.
    struct Counter {
        commits: usize,
        commit: Duration,
    }

    impl GroupCommit for Counter {
        type Error = String;

        fn commit(&mut self) -> Result<(), String> {
            self.commits += 1;
            std::thread::sleep(self.commit);
            Ok(())
        }
    }

    fn graph(commit: Duration) -> (Runtime<Counter>, GraphHandle<Counter>) {
        let quotas = TenantQuotas::new(4, 64, 16).unwrap();
        let runtime = Runtime::new(RuntimeConfig::default().with_tenant_quotas(quotas));
        let limits = AdmissionLimits::new(64, 4, 2).unwrap();
        let state = Counter { commits: 0, commit };
        let graph = runtime
            .create(&TenantId::new("t").unwrap(), limits, state)
            .unwrap();
        (runtime, graph)
    }

    fn job(graph: &GraphHandle<Counter>) -> Job<Counter> {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(graph.admit(Lane::Shared).unwrap().start())
    }

    fn write(job: &Job<Counter>) {
        job.write_group(&(), |_| Growth::NONE, |_| ()).unwrap();
    }

    fn commits(graph: &GraphHandle<Counter>) -> usize {
        graph.read_now(|state| state.commits).unwrap()
    }

    /// Runs `writers` writes at once, queued behind a reader that holds the
    /// lock until all of them are.
    fn write_behind_a_reader(graph: &GraphHandle<Counter>, writers: usize) {
        let (held_tx, held_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        std::thread::scope(|scope| {
            scope.spawn(move || {
                graph
                    .read_now(|_| {
                        held_tx.send(()).unwrap();
                        release_rx.recv().unwrap();
                    })
                    .unwrap();
            });
            held_rx.recv().unwrap();
            let jobs: Vec<_> = (0..writers).map(|_| job(graph)).collect();
            let cell = Arc::clone(jobs[0].cell());
            for job in jobs {
                scope.spawn(move || write(&job));
            }
            // Given up after a while, so that a defect fails the test.
            let started = Instant::now();
            while cell.group.queue.lock().items.len() < writers
                && started.elapsed() < Duration::from_secs(5)
            {
                std::thread::yield_now();
            }
            release_tx.send(()).unwrap();
        });
    }

    #[test]
    fn the_wait_is_a_tenth_of_a_commit_up_to_a_millisecond() {
        for (commit, limit) in [
            (0, 0),
            (100, 10),
            (3_000, 300),
            (10_000, 1_000),
            (900_000, 1_000),
        ] {
            assert_eq!(
                wait_limit(Duration::from_micros(commit)),
                Duration::from_micros(limit)
            );
        }
    }

    #[test]
    fn a_lone_writer_never_waits() {
        // A limit of 1 ms: far longer than the pause between two writes.
        let (_runtime, graph) = graph(Duration::from_millis(10));
        let job = job(&graph);
        for _ in 0..50 {
            write(&job);
        }
        assert_eq!(commits(&graph), 50);
        assert_eq!(job.cell().group.queue.lock().waits, (0, 0));
    }

    #[test]
    fn a_departed_writer_costs_one_bounded_wait() {
        let (_runtime, graph) = graph(Duration::from_millis(20));
        write_behind_a_reader(&graph, 3);
        assert_eq!(commits(&graph), 1);
        let job = job(&graph);
        let queue = &job.cell().group.queue;
        assert_eq!(queue.lock().expected, 3);
        // Two of the three have left. The window restarts here, so that a
        // slow host does not let it pass before the write.
        let started = Instant::now();
        queue.lock().until = Some(started + Duration::from_millis(50));
        write(&job);
        assert!(started.elapsed() >= Duration::from_millis(50));
        assert_eq!(queue.lock().waits, (1, 1));
        assert_eq!(queue.lock().expected, 1);
        for _ in 0..10 {
            write(&job);
        }
        assert_eq!(queue.lock().waits, (1, 1));
        // What the group itself allows is the limit of its commit.
        let ended = Instant::now();
        job.cell().group.ended(2, Duration::from_millis(3));
        let until = queue.lock().until.unwrap();
        assert!(until - ended >= Duration::from_micros(300));
        assert!(until <= Instant::now() + Duration::from_micros(300));
    }

    #[test]
    fn a_group_starts_as_soon_as_the_expected_writers_are_back() {
        let (_runtime, graph) = graph(Duration::ZERO);
        let jobs = [job(&graph), job(&graph)];
        {
            let mut queue = jobs[0].cell().group.queue.lock();
            queue.expected = 2;
            queue.until = Some(Instant::now() + Duration::from_secs(60));
        }
        let started = Instant::now();
        let [first, second] = &jobs;
        std::thread::scope(|scope| {
            scope.spawn(move || write(first));
            // The second writer comes once the first one waits for it: two
            // writes queued at the same time leave nothing to wait for.
            // Given up after a while, so that a defect fails the test.
            while first.cell().group.queue.lock().wanted == 0
                && started.elapsed() < Duration::from_secs(5)
            {
                std::thread::yield_now();
            }
            scope.spawn(move || write(second));
        });
        assert!(started.elapsed() < Duration::from_secs(30));
        assert_eq!(commits(&graph), 1);
        assert_eq!(jobs[0].cell().group.queue.lock().waits, (1, 0));
    }

    /// The writes that queue while the group's writer waits for the lock
    /// behind a reader belong to its group.
    #[test]
    fn writes_queued_behind_a_reader_commit_in_one_group() {
        let (_runtime, graph) = graph(Duration::ZERO);
        for round in 1..=5 {
            write_behind_a_reader(&graph, 6);
            assert_eq!(commits(&graph), round);
        }
    }

    #[test]
    fn a_panic_gives_the_turn_back() {
        let (_runtime, graph) = graph(Duration::ZERO);
        let (panics, later) = (job(&graph), job(&graph));
        std::thread::spawn(move || {
            let _ = panics.write_group(&(), |_| Growth::NONE, |_| panic!("batch"));
        })
        .join()
        .unwrap_err();
        assert_eq!(
            later.write_group(&(), |_| Growth::NONE, |_| ()),
            Err(GroupWriteError::Unavailable)
        );
    }

    type Persisting = Arc<dyn Fn() -> Result<(), String> + Send + Sync>;

    /// A state that plans: a sum, with the values made durable.
    #[derive(Default)]
    struct Sum {
        applied: u64,
        durable: Arc<parking_lot::Mutex<Vec<u64>>>,
        /// Called at the start of [`GroupPlan::persist`], with no graph lock.
        persisting: Option<Persisting>,
        /// The most batches in one run; `0` for no limit.
        most: usize,
        finished: usize,
    }

    struct SumPlan {
        durable: Arc<parking_lot::Mutex<Vec<u64>>>,
        persisting: Option<Persisting>,
        most: usize,
        sum: u64,
        values: Vec<u64>,
    }

    impl GroupCommit for Sum {
        type Error = String;

        fn commit(&mut self) -> Result<(), String> {
            Ok(())
        }

        fn plan_group(&self) -> Option<Box<dyn GroupPlan<Self>>> {
            Some(Box::new(SumPlan {
                durable: Arc::clone(&self.durable),
                persisting: self.persisting.clone(),
                most: self.most,
                sum: self.applied,
                values: Vec::new(),
            }))
        }
    }

    impl GroupPlan<Sum> for SumPlan {
        fn persist(&mut self) -> Result<(), String> {
            if let Some(persisting) = &self.persisting {
                persisting()?;
            }
            self.durable.lock().append(&mut self.values);
            Ok(())
        }

        fn is_full(&self) -> bool {
            self.most > 0 && self.values.len() >= self.most
        }

        fn finish(&mut self, state: &mut Sum) {
            state.finished += 1;
        }

        fn diverged(&self) -> String {
            "diverged".into()
        }
    }

    /// Where a batch of [`Add`] misbehaves.
    #[derive(Clone, Copy, PartialEq)]
    enum Fault {
        None,
        PanicInPlan,
        PanicInApply,
        Diverges,
    }

    /// Adds `value` and answers the sum after it.
    struct Add {
        value: u64,
        plannable: bool,
        planned: u64,
        fault: Fault,
    }

    impl Add {
        fn of(value: u64) -> Self {
            Self {
                value,
                plannable: true,
                planned: 0,
                fault: Fault::None,
            }
        }
        fn locked(value: u64) -> Self {
            Self {
                plannable: false,
                ..Self::of(value)
            }
        }
        fn with(fault: Fault) -> Self {
            Self {
                fault,
                ..Self::of(100)
            }
        }
    }

    impl PlannedBatch<Sum> for Add {
        type Answer = u64;

        fn plannable(&self) -> bool {
            self.plannable
        }
        fn growth(&self, _: &Sum) -> Growth {
            Growth::NONE
        }
        fn run(self, state: &mut Sum) -> u64 {
            state.applied += self.value;
            state.durable.lock().push(self.value);
            state.applied
        }
        fn planned_growth(&self, _: &Sum, _: &mut dyn Any) -> Growth {
            Growth::NONE
        }
        fn plan(&mut self, state: &Sum, plan: &mut dyn Any) {
            assert!(self.fault != Fault::PanicInPlan, "plan");
            let plan: &mut SumPlan = plan.downcast_mut().unwrap();
            assert!(plan.sum >= state.applied);
            plan.sum += self.value;
            plan.values.push(self.value);
            self.planned = plan.sum;
        }
        fn apply(self, state: &mut Sum, _: &mut dyn Any) -> Option<u64> {
            assert!(self.fault != Fault::PanicInApply, "apply");
            state.applied += self.value;
            (self.fault != Fault::Diverges && state.applied == self.planned)
                .then_some(state.applied)
        }
    }

    fn sum_graph(state: Sum) -> (Runtime<Sum>, GraphHandle<Sum>) {
        let quotas = TenantQuotas::new(4, 64, 16).unwrap();
        let runtime = Runtime::new(RuntimeConfig::default().with_tenant_quotas(quotas));
        let limits = AdmissionLimits::new(64, 4, 2).unwrap();
        let graph = runtime
            .create(&TenantId::new("t").unwrap(), limits, state)
            .unwrap();
        (runtime, graph)
    }

    fn add(graph: &GraphHandle<Sum>, batch: Add) -> Result<u64, GroupWriteError<String>> {
        let job = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(graph.admit(Lane::Shared).unwrap().start());
        job.write_planned_fenced(&(), batch)
            .map_err(|error| match error {
                FencedError::Job(error) => error,
                _ => unreachable!("the graph is not fenced"),
            })
    }

    fn until(condition: impl Fn() -> bool) {
        let started = Instant::now();
        while !condition() {
            assert!(started.elapsed() < Duration::from_secs(20), "stuck");
            std::thread::yield_now();
        }
    }

    /// A state whose first `persist` stops until the sender is used, after
    /// saying that it has started.
    fn held() -> (Sum, mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (started_tx, started_rx) = mpsc::channel();
        let (go_tx, go_rx) = mpsc::channel::<()>();
        let gate = parking_lot::Mutex::new(Some((started_tx, go_rx)));
        let state = Sum {
            persisting: Some(Arc::new(move || {
                if let Some((started, go)) = gate.lock().take() {
                    started.send(()).unwrap();
                    go.recv().unwrap();
                }
                Ok(())
            })),
            ..Sum::default()
        };
        (state, started_rx, go_tx)
    }

    #[test]
    fn reads_run_during_a_planned_commit_and_other_writes_wait_for_it() {
        let (state, started, go) = held();
        let (_runtime, graph) = sum_graph(state);
        std::thread::scope(|scope| {
            let write = scope.spawn(|| add(&graph, Add::of(5)));
            started.recv().unwrap();
            assert_eq!(graph.read_now(|state| state.applied), Ok(0));
            let direct = scope.spawn(|| {
                graph.write_now(|state| {
                    state.applied *= 10;
                    state.applied
                })
            });
            std::thread::sleep(Duration::from_millis(30));
            assert!(!direct.is_finished());
            assert_eq!(graph.read_now(|state| state.applied), Ok(0));
            go.send(()).unwrap();
            assert_eq!(write.join().unwrap(), Ok(5));
            assert_eq!(direct.join().unwrap(), Ok(50));
        });
    }

    /// Planned and locked writes queued together run in admission order.
    #[test]
    fn a_mixed_queue_runs_in_order() {
        for most in [0, 1, 2] {
            let (state, started, go) = held();
            let (_runtime, graph) = sum_graph(Sum { most, ..state });
            std::thread::scope(|scope| {
                let first = scope.spawn(|| add(&graph, Add::of(1)));
                started.recv().unwrap();
                let cell = graph.cell();
                let mut rest = Vec::new();
                for (index, plannable) in [true, true, false, false, true, false, true]
                    .into_iter()
                    .enumerate()
                {
                    let graph = &graph;
                    rest.push(scope.spawn(move || {
                        add(
                            graph,
                            if plannable {
                                Add::of(1)
                            } else {
                                Add::locked(1)
                            },
                        )
                    }));
                    until(|| cell.group.queued() == index + 1);
                }
                go.send(()).unwrap();
                assert_eq!(first.join().unwrap(), Ok(1));
                for (index, write) in rest.into_iter().enumerate() {
                    assert_eq!(write.join().unwrap(), Ok(index as u64 + 2), "{most}");
                }
            });
            let (applied, durable, finished) = graph
                .read_now(|state| (state.applied, state.durable.lock().len(), state.finished))
                .unwrap();
            assert_eq!((applied, durable), (8, 8));
            assert_eq!(finished, if most == 1 { 5 } else { 4 });
            assert!(!graph.cell().group.is_planned());
        }
    }

    /// Whatever goes wrong, the graph serves nothing afterwards, no write is
    /// answered as applied, and nothing stays blocked.
    #[test]
    fn a_planned_run_that_goes_wrong_fails_the_graph() {
        let commit = |error: &str| Err(GroupWriteError::Commit(error.into()));
        for (fault, sync_fails, answer, durable) in [
            (Fault::None, true, Some(commit("disk")), 0),
            (Fault::Diverges, false, Some(commit("diverged")), 1),
            (Fault::PanicInPlan, false, None, 0),
            (Fault::PanicInApply, false, None, 1),
        ] {
            let state = Sum {
                persisting: sync_fails
                    .then(|| Arc::new(|| Err::<(), _>("disk".to_owned())) as Arc<_>),
                ..Sum::default()
            };
            let log = Arc::clone(&state.durable);
            let (_runtime, graph) = sum_graph(state);
            let later = job_of(&graph);
            let result = std::thread::scope(|scope| {
                scope.spawn(|| add(&graph, Add::with(fault))).join().ok()
            });
            assert_eq!(result, answer);
            assert_eq!(log.lock().len(), durable);
            assert!(graph.is_failed());
            assert!(graph.read_now(|_| ()).is_err());
            assert!(graph.write_now(|_| ()).is_err());
            assert!(!later.cell().group.is_planned());
            assert_eq!(
                later.write_planned_fenced(&(), Add::of(1)),
                Err(FencedError::Job(GroupWriteError::Unavailable))
            );
        }
    }

    fn job_of(graph: &GraphHandle<Sum>) -> Job<Sum> {
        tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap()
            .block_on(graph.admit(Lane::Shared).unwrap().start())
    }

    /// A graph that fails during the sync does not apply the durable run.
    #[test]
    fn a_graph_failed_during_the_sync_applies_nothing() {
        let (state, started, go) = held();
        let log = Arc::clone(&state.durable);
        let (_runtime, graph) = sum_graph(state);
        std::thread::scope(|scope| {
            let write = scope.spawn(|| add(&graph, Add::of(5)));
            started.recv().unwrap();
            graph.fail();
            go.send(()).unwrap();
            assert_eq!(
                write.join().unwrap(),
                Err(GroupWriteError::Commit("diverged".into()))
            );
        });
        assert_eq!(*log.lock(), [5]);
    }

    /// Many writers, direct writes and readers at once: every sum answered is
    /// the one after the write, and no reader sees more than is durable.
    #[test]
    fn planned_locked_and_direct_writes_interleave_safely() {
        let state = Sum::default();
        let log = Arc::clone(&state.durable);
        let (_runtime, graph) = sum_graph(state);
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for _ in 0..2 {
                scope.spawn(|| {
                    let mut last = 0;
                    while !done.load(Ordering::Relaxed) {
                        let (seen, durable) = graph
                            .read_now(|state| (state.applied, state.durable.lock().len() as u64))
                            .unwrap();
                        assert!(last <= seen && seen <= durable);
                        last = seen;
                    }
                });
            }
            let mut writers = Vec::new();
            for writer in 0..6 {
                let (graph, log) = (&graph, &log);
                writers.push(scope.spawn(move || {
                    let mut last = 0;
                    for i in 0..300 {
                        let sum = match (writer + i) % 5 {
                            0 => add(graph, Add::locked(1)).unwrap(),
                            1 => graph
                                .write_now(|state| {
                                    state.applied += 1;
                                    log.lock().push(1);
                                    state.applied
                                })
                                .unwrap(),
                            _ => add(graph, Add::of(1)).unwrap(),
                        };
                        assert!(sum > last);
                        last = sum;
                    }
                }));
            }
            for writer in writers {
                writer.join().unwrap();
            }
            done.store(true, Ordering::Relaxed);
        });
        assert_eq!(graph.read_now(|state| state.applied), Ok(1_800));
        assert_eq!(log.lock().len(), 1_800);
    }
}
