//! Group commit (ADR 0019 decision 4): the writer that takes a graph's lock
//! applies every write queued on that graph, in admission order, each as its
//! own atomic batch, then commits once for all of them.
//!
//! # Protocol
//!
//! [`Job::write_group`] pushes its write onto the graph's queue, then takes
//! the exclusive lock. Whoever holds the lock first drains the whole queue:
//! for each write it reserves the batch's growth (ADR 0023) and runs the
//! batch; then it calls [`GroupCommit::commit`] once, delivers every result,
//! settles the graph's accounted bytes and releases the reservations, all
//! before releasing the lock. A job whose write another job already ran
//! finds its result delivered when it gets the lock: deliveries happen before
//! the lock is released, so no job waits for anything but the lock. It then
//! leaves the queue alone. Every write still queued has its own job waiting
//! for the lock, so none is stranded, and the first of those jobs runs them
//! all in one group. If the served job drained the queue instead, it would
//! commit only the few writes that arrived since, once per served job, and
//! groups would shrink to about one write whatever the number of writers.
//!
//! **Invariant.** Every result is delivered under the lock that ran its
//! batch, after the commit that covers it. A write whose batch did not run
//! (graph failed or unloaded, a panic in an earlier batch of the group)
//! finds no result and answers [`GroupWriteError::Unavailable`].
//!
//! A failed commit fails the graph before the lock is released, so no later
//! job, reads included, observes the uncommitted batches (decision 5).
//!
//! **Fencing** (ADR 0026 decision 4, `fence.rs`). The writer holding the
//! lock checks the ownership fence once, before any batch of the group
//! runs; a refusal is delivered to every queued write, none of which ran.
//! [`Job::write_group_fenced`] confirms the lease after the lock is
//! released, that is after the sync: a write synced under a lease that
//! cannot be confirmed by then is reported as unconfirmed, never as not
//! applied.
//!
//! Cost: one queue push and one drain per job, `O(1)` amortized, and one
//! commit per critical section instead of one per write.

use std::any::Any;
use std::collections::VecDeque;
use std::fmt;
use std::sync::Arc;
use std::time::Instant;

use crate::budget::Reservation;
use crate::fence::{FencedError, Refusal, Ticket};
use crate::graph::{GraphCell, Job, LockObserver, PanicMarker, ReleaseNotice};
use crate::residency::{Growth, MemoryError};
use crate::switches::{self, Sample};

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

    /// Starts planning a group on this state, or `None` if its groups always
    /// commit under the exclusive lock (research prototype of ADR 0049).
    #[doc(hidden)]
    fn plan_group(&self) -> Option<Box<dyn GroupPlan<Self>>>
    where
        Self: Sized,
    {
        None
    }
}

/// What the batches of a group will do, recorded by [`PlannedBatch::plan`]
/// under the shared lock (research prototype of ADR 0049).
#[doc(hidden)]
pub trait GroupPlan<S: GroupCommit>: Any + Send {
    /// Makes every planned batch durable. Called with no graph lock, under
    /// the commit token.
    ///
    /// # Errors
    ///
    /// When the batches could not be made durable; their outcome is unknown.
    fn persist(&mut self) -> Result<(), S::Error>;

    /// The error of a group that is durable but could not be applied as
    /// planned; the graph is then failed.
    fn diverged(&self) -> S::Error;

    /// Heap bytes the plan holds, for the prototype's counters.
    fn allocated_bytes(&self) -> usize {
        0
    }
}

/// A batch that can be planned under the shared lock, made durable with no
/// lock and applied afterwards (research prototype of ADR 0049). `plan` is
/// the value of the state's [`GroupCommit::plan_group`].
#[doc(hidden)]
pub trait PlannedBatch<S: GroupCommit>: Send + 'static {
    /// What the batch answers.
    type Answer: Send + 'static;

    /// Whether this batch can be planned; if not, it commits under the
    /// exclusive lock.
    fn plannable(&self) -> bool;
    /// The growth of the batch on the state it runs on.
    fn growth(&self, state: &S) -> Growth;
    /// Runs the batch under the exclusive lock, before its commit.
    fn run(self, state: &mut S) -> Self::Answer;
    /// The growth the batch adds after the batches already in `plan`.
    fn planned_growth(&self, state: &S, plan: &mut dyn Any) -> Growth;
    /// Decides the outcome of the batch after the batches already in `plan`.
    fn plan(&mut self, state: &S, plan: &mut dyn Any);
    /// Applies the planned, durable batch; `None` if it did anything else
    /// than planned.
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

/// One ran batch of a group: its delivery and its reservation, released
/// after the graph's bytes are settled.
pub(crate) struct Applied {
    deliver: Delivery,
    _reservation: Option<Reservation>,
}

/// One write waiting in a graph's group-commit queue.
pub(crate) type Queued<S> = Box<dyn QueuedWrite<S>>;

/// What the writer that commits a group does with each queued write.
pub(crate) trait QueuedWrite<S>: Send {
    /// Runs the batch under the exclusive lock with the lease the fence check
    /// accepted, or takes the fence's refusal, in which case it does not run.
    fn run(
        self: Box<Self>,
        cell: &GraphCell<S>,
        fenced: Result<(&mut S, Ticket), Refusal>,
    ) -> Applied;

    /// Whether [`Self::plan`] can be called.
    fn plannable(&self) -> bool {
        false
    }

    /// Reserves the growth of the batch and plans it, under the shared lock.
    /// `false` if the reservation was refused: the refusal has landed and the
    /// batch is not part of the group.
    fn plan(&mut self, _cell: &GraphCell<S>, _state: &S, _plan: &mut dyn Any) -> bool {
        unreachable!("only a plannable write is planned")
    }

    /// Applies the planned batch; `false` if it did not do what was planned.
    fn apply(&mut self, _state: &mut S, _plan: &mut dyn Any) -> bool {
        unreachable!("only a plannable write is planned")
    }

    /// Gives back the reservation, once the graph's bytes are settled.
    fn release(&mut self) {}

    /// Lands the result of a planned batch, or the group's commit error.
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
    /// When the previous group ended.
    ended: Option<Instant>,
    /// The size a waiting writer asked for; `0` when none waits.
    wanted: usize,
}

impl<S> Default for GroupQueue<S> {
    fn default() -> Self {
        Self {
            items: VecDeque::new(),
            expected: 0,
            ended: None,
            wanted: 0,
        }
    }
}

impl<S> GroupQueue<S> {
    /// Writes waiting for a group.
    pub(crate) fn len(&self) -> usize {
        self.items.len()
    }
}

/// The commit token of a graph (ADR 0049), given back when dropped. It is
/// taken before the graph lock, never under it.
pub(crate) struct Turn<'a, S>(&'a GraphCell<S>);

impl<'a, S> Turn<'a, S> {
    /// Waits for the token, or for `delivered`: then another writer answered
    /// this one, which leaves without the token. Every answer is delivered
    /// before the token is given back, so none is missed.
    pub(crate) fn take(cell: &'a GraphCell<S>, delivered: impl Fn() -> bool) -> Option<Self> {
        let mut taken = cell.turn.lock();
        loop {
            if delivered() {
                return None;
            }
            if !*taken {
                *taken = true;
                return Some(Self(cell));
            }
            cell.turn_free.wait(&mut taken);
        }
    }
}

impl<S> Drop for Turn<'_, S> {
    fn drop(&mut self) {
        *self.0.turn.lock() = false;
        self.0.turn_free.notify_all();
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

/// A write given as two closures: always runs under the exclusive lock.
struct ClosureWrite<S: GroupCommit, G, W, R> {
    growth: G,
    work: W,
    landing: ResultSlot<R, S::Error>,
}

/// The delivery of a batch that did not run.
fn unrun() -> Applied {
    Applied {
        deliver: Box::new(|_| {}),
        _reservation: None,
    }
}

/// Runs one batch under the exclusive lock (the body of every
/// [`QueuedWrite::run`]).
fn run_locked<S: GroupCommit, R: Send + 'static>(
    cell: &GraphCell<S>,
    fenced: Result<(&mut S, Ticket), Refusal>,
    landing: ResultSlot<R, S::Error>,
    growth: impl FnOnce(&S) -> Growth,
    work: impl FnOnce(&mut S) -> R,
) -> Applied {
    let (state, ticket) = match fenced {
        Ok(ran) => ran,
        Err(refusal) => {
            *landing.lock() = Some(Landed::Refused(refusal));
            return unrun();
        }
    };
    let reservation = match cell.reserve_growth(|| growth(state)) {
        Ok(reservation) => reservation,
        Err(error) => {
            *landing.lock() = Some(Landed::Memory(error));
            return unrun();
        }
    };
    let result = work(state);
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

/// A group's type-erased commit error.
fn commit_error<S: GroupCommit>(error: &(dyn Any + Send + Sync)) -> S::Error {
    error
        .downcast_ref::<S::Error>()
        .expect("a group commits with its own state's error type")
        .clone()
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
        run_locked(cell, fenced, self.landing, self.growth, self.work)
    }
}

/// A write that can also be planned.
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
        // Reserved before the batch is consumed by its work.
        let batch = std::cell::RefCell::new(Some(batch));
        run_locked(
            cell,
            fenced,
            self.landing,
            |state| {
                batch
                    .borrow()
                    .as_ref()
                    .map_or(Growth::NONE, |batch| batch.growth(state))
            },
            |state| batch.take().expect("a write runs once").run(state),
        )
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
    /// The write is queued on the graph, then the lock is taken. Whoever
    /// holds the lock first runs every queued write in admission order, each
    /// as its own atomic batch, calls [`GroupCommit::commit`] once for all of
    /// them, delivers every result, settles the graph's accounted bytes and
    /// releases the reservations, all before releasing the lock. A job whose
    /// write another job already ran finds its result delivered when it gets
    /// the lock. A failed commit fails the graph before the lock is released.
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
    ) -> Result<R, FencedError<R, GroupWriteError<S::Error>>> {
        self.confirmed(self.queue_and_run(observer, growth, work))
    }

    /// [`Self::write_group_fenced`] for a batch that can be planned: with the
    /// research switch on, its group is planned under the shared lock, synced
    /// with no graph lock and applied under the exclusive lock (ADR 0049).
    ///
    /// # Errors
    ///
    /// As [`Self::write_group_fenced`].
    #[doc(hidden)]
    pub fn write_planned_fenced<B: PlannedBatch<S>>(
        &self,
        observer: &impl LockObserver,
        batch: B,
    ) -> FencedWrite<B::Answer, S::Error> {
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
        {
            let mut queue = cell.group.lock();
            queue.items.push_back(queued);
            if queue.wanted > 0 && queue.items.len() >= queue.wanted {
                cell.filled.notify_one();
            }
        }
        run_group(cell, observer, || slot.lock().is_some());
        slot.lock().take()
    }
}

/// Runs the queued writes of `cell`, unless this job's own write was
/// `delivered` by another job meanwhile.
fn run_group<S: GroupCommit + 'static>(
    cell: &GraphCell<S>,
    observer: &impl LockObserver,
    delivered: impl Fn() -> bool,
) {
    // Declared first so it runs last: after the guard is released.
    let _released = ReleaseNotice(observer);
    observer.before_lock();
    let (plan, wait) = (cell.switches.plan(), cell.switches.wait());
    let mut sample = Sample::default();
    if !plan && wait.is_none() {
        let guard = cell.slot.write();
        let started = Instant::now();
        observer.lock_acquired();
        if delivered() {
            return;
        }
        // Drained under the graph lock, so the order of the queue is the
        // order in which the batches run.
        let batch = cell.group.lock().items.drain(..).collect();
        commit_locked(cell, guard, batch, &mut sample);
        sample.exclusive = started.elapsed();
        sample.whole = sample.exclusive;
        switches::record(&sample);
        return;
    }
    let turn = Turn::take(cell, delivered);
    // The write "lock" of the server's metrics is here the token.
    observer.lock_acquired();
    let Some(turn) = turn else {
        return;
    };
    let started = Instant::now();
    // Drained under the token, so the order of the queue is the order in
    // which the batches run.
    let mut batch = {
        let mut queue = cell.group.lock();
        if let Some(wait) = wait {
            wait_for_group(cell, &mut queue, wait);
        }
        std::mem::take(&mut queue.items)
    };
    sample.waited = started.elapsed();
    let mut writes = batch.len();
    // Cleared when the state turns out not to plan.
    let mut plan = plan;
    while let Some(first) = batch.front() {
        if plan && first.plannable() {
            if commit_planned(cell, &mut batch, &mut sample) {
                continue;
            }
            plan = false;
        }
        // Today's way, for the batches up to the next one that can be
        // planned; all of them if the state cannot plan.
        let end = batch
            .iter()
            .skip(1)
            .position(|queued| plan && queued.plannable())
            .map_or(batch.len(), |next| next + 1);
        let mut locked: Vec<Queued<S>> = batch.drain(..end).collect();
        let guard = cell.slot.write();
        let held = Instant::now();
        // As on the path without a token, the group is every write queued
        // when the lock is obtained: readers may have held it for long.
        if batch.is_empty() {
            let mut queue = cell.group.lock();
            while queue
                .items
                .front()
                .is_some_and(|queued| !(plan && queued.plannable()))
            {
                locked.extend(queue.items.pop_front());
                writes += 1;
            }
        }
        commit_locked(cell, guard, locked, &mut sample);
        sample.exclusive += held.elapsed();
    }
    if wait.is_some() {
        let mut queue = cell.group.lock();
        queue.expected = writes + queue.items.len();
        queue.ended = Some(Instant::now());
    }
    drop(turn);
    sample.writes = writes;
    sample.whole = started.elapsed();
    switches::record(&sample);
}

/// Waits until as many writes are queued as writers were seen around the end
/// of the previous group, but no later than `wait` after that end.
///
/// A lone writer expects one write, its own, and never waits. Neither does a
/// writer that arrives later than `wait` after the previous group. When a
/// writer has left, one group waits in vain, and the next expects one less.
fn wait_for_group<S>(
    cell: &GraphCell<S>,
    queue: &mut parking_lot::MutexGuard<'_, GroupQueue<S>>,
    wait: std::time::Duration,
) {
    let Some(ended) = queue.ended else {
        return;
    };
    while queue.items.len() < queue.expected {
        queue.wanted = queue.expected;
        if cell.filled.wait_until(queue, ended + wait).timed_out() {
            break;
        }
    }
    queue.wanted = 0;
}

/// Plans the longest run of plannable batches at the front of `batch` under
/// the shared lock, makes it durable with no graph lock, applies it under the
/// exclusive lock, then delivers the answers (ADR 0049, option B). The caller
/// holds the token. Returns `false`, having done nothing, if the state cannot
/// plan.
fn commit_planned<S: GroupCommit + 'static>(
    cell: &GraphCell<S>,
    batch: &mut VecDeque<Queued<S>>,
    sample: &mut Sample,
) -> bool {
    // Covers the whole group: a panic in any step fails the graph.
    let _marker = PanicMarker(&cell.failed);
    let started = Instant::now();
    let mut ready: Vec<Queued<S>> = Vec::with_capacity(batch.len());
    let (mut plan, ticket) = {
        let guard = cell.slot.read();
        if guard.failed || cell.failed_flag() {
            cell.mark_failed();
            batch.clear();
            return true;
        }
        let Some(state) = guard.state.as_ref() else {
            batch.clear();
            return true;
        };
        let Some(mut plan) = state.plan_group() else {
            return false;
        };
        // Once for the whole group, before any batch is planned.
        let ticket = match cell.fence_check() {
            Ok(ticket) => ticket,
            Err(refusal) => {
                for queued in batch.drain(..) {
                    let _unrun = queued.run(cell, Err(refusal));
                }
                return true;
            }
        };
        while batch.front().is_some_and(|queued| queued.plannable()) {
            let mut queued = batch.pop_front().expect("the front was just seen");
            if queued.plan(cell, state, &mut *plan) {
                ready.push(queued);
            }
        }
        (plan, ticket)
    };
    let planned = Instant::now();
    sample.plan += planned - started;
    sample.plan_bytes = sample.plan_bytes.max(plan.allocated_bytes());
    let persisted = plan.persist();
    sample.sync += planned.elapsed();
    let committed = persisted.and_then(|()| {
        switches::after_sync();
        apply_planned(cell, &mut ready, &mut *plan, sample)
    });
    if committed.is_err() {
        // The state holds no unsynced write, but it is behind the log or
        // the log's end is unknown.
        cell.mark_failed();
    }
    for queued in ready {
        queued.deliver(
            committed
                .as_ref()
                .map(|()| ticket)
                .map_err(|error| error as &(dyn Any + Send + Sync)),
        );
    }
    true
}

/// Applies a durable group under the exclusive lock, checking that every
/// batch does what was planned.
fn apply_planned<S: GroupCommit + 'static>(
    cell: &GraphCell<S>,
    ready: &mut [Queued<S>],
    plan: &mut dyn GroupPlan<S>,
    sample: &mut Sample,
) -> Result<(), S::Error> {
    let mut guard = cell.slot.write();
    let held = Instant::now();
    // A reader may have failed the graph during the sync: the group is
    // durable but is not served.
    if guard.failed || cell.failed_flag() {
        return Err(plan.diverged());
    }
    let slot = &mut *guard;
    let Some(state) = slot.state.as_mut() else {
        return Err(plan.diverged());
    };
    slot.failed = true;
    for queued in ready.iter_mut() {
        if !queued.apply(state, &mut *plan) {
            // Before the lock is released; `slot.failed` stays set.
            cell.mark_failed();
            return Err(plan.diverged());
        }
    }
    cell.settle_from(state);
    for queued in ready.iter_mut() {
        queued.release();
    }
    slot.failed = false;
    drop(guard);
    sample.exclusive += held.elapsed();
    Ok(())
}

/// Runs `batch` under the exclusive lock, then commits once.
fn commit_locked<S: GroupCommit>(
    cell: &GraphCell<S>,
    mut guard: parking_lot::RwLockWriteGuard<'_, crate::graph::Slot<S>>,
    batch: Vec<Queued<S>>,
    sample: &mut Sample,
) {
    if guard.failed || cell.failed_flag() {
        cell.mark_failed();
        return;
    }
    // Declared after the guard so it drops first: an unwinding writer
    // publishes the failure before the lock is released.
    let _marker = PanicMarker(&cell.failed);
    let slot = &mut *guard;
    let Some(state) = slot.state.as_mut() else {
        return;
    };
    if batch.is_empty() {
        return;
    }
    // Once for the whole group, before any batch runs.
    let ticket = match cell.fence_check() {
        Ok(ticket) => ticket,
        Err(refusal) => {
            for queued in batch {
                let _unrun = queued.run(cell, Err(refusal));
            }
            return;
        }
    };
    sample.writes = batch.len();
    slot.failed = true;
    let applied: Vec<Applied> = batch
        .into_iter()
        .map(|queued| queued.run(cell, Ok((&mut *state, ticket))))
        .collect();
    let syncing = Instant::now();
    let committed = state.commit();
    sample.sync += syncing.elapsed();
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
}
