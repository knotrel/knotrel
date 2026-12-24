//! Group commit (ADR 0019 decision 4): the writer that takes a graph's lock
//! applies every write queued on that graph, in admission order, each as its
//! own atomic batch, then commits once for all of them.
//!
//! # Protocol
//!
//! [`Job::write_group`] pushes its write onto the graph's queue, then waits
//! for the graph's *turn*, which one writer has at a time. The writer that
//! gets the turn may wait briefly for a fuller group (see below), takes the
//! exclusive lock and drains the whole queue: for each write it reserves the
//! batch's growth (ADR 0023) and runs the batch; then it calls
//! [`GroupCommit::commit`] once, delivers every result, settles the graph's
//! accounted bytes and releases the reservations, all before releasing the
//! lock and then the turn. A job whose write another job already ran finds
//! its result delivered when the turn is given back, and leaves without
//! taking the turn or the lock: deliveries happen before both are released.
//! Every write still queued has its own job waiting for the turn, so none is
//! stranded, and the first of those jobs runs them all in one group.
//!
//! The queue is drained only once the lock is held. Drained earlier, writes
//! that queue while the writer waits for the lock behind a reader would need
//! a second commit.
//!
//! The turn is only for group writes. Every other job takes the lock alone,
//! as before, and nothing takes the turn while holding the lock.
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
use std::time::{Duration, Instant};

use crate::budget::Reservation;
use crate::fence::{FencedError, Refusal, Ticket};
use crate::graph::{GraphCell, Job, LockObserver, PanicMarker, ReleaseNotice};
use crate::residency::{Growth, MemoryError};

/// The longest wait for a fuller group, whatever the last commit took.
const MAX_WAIT: Duration = Duration::from_millis(1);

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

/// Delivers one write's result after the group's commit; the commit error
/// is passed type-erased and downcast by the closure that queued it.
type Delivery = Box<dyn FnOnce(Result<(), &(dyn Any + Send + Sync)>) + Send>;

/// One ran batch of a group: its delivery and its reservation, released
/// after the graph's bytes are settled.
pub(crate) struct Applied {
    deliver: Delivery,
    _reservation: Option<Reservation>,
}

/// One write waiting in a graph's group-commit queue. It is called with the
/// state and the lease the fence check accepted, or with the fence's
/// refusal, in which case it does not run.
pub(crate) type Queued<S> =
    Box<dyn FnOnce(&GraphCell<S>, Result<(&mut S, Ticket), Refusal>) -> Applied + Send>;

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
}

impl<S> Default for Group<S> {
    fn default() -> Self {
        Self {
            queue: parking_lot::Mutex::default(),
            filled: parking_lot::Condvar::new(),
            turn: parking_lot::Mutex::new(false),
            turn_free: parking_lot::Condvar::new(),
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
    fn take_turn(&self, delivered: impl Fn() -> bool) -> Option<Turn<'_, S>> {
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

    /// Notes the end of a group of `answered` writes whose commit took
    /// `commit`.
    fn ended(&self, answered: usize, commit: Duration) {
        let mut queue = self.queue.lock();
        queue.expected = answered + queue.items.len();
        queue.until = Some(Instant::now() + wait_limit(commit));
    }
}

/// The turn to run a graph's queued writes, given back when dropped.
struct Turn<'a, S>(&'a Group<S>);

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
    ) -> Result<R, FencedError<R, GroupWriteError<S::Error>>> {
        match self.queue_and_run(observer, growth, work) {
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
        let cell = self.cell();
        let slot: ResultSlot<R, S::Error> = Arc::new(parking_lot::Mutex::new(None));
        let landing = Arc::clone(&slot);
        let queued: Queued<S> = Box::new(move |cell, fenced| {
            let unrun = || Applied {
                deliver: Box::new(|_| {}),
                _reservation: None,
            };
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
                        Err(error) => Landed::Commit(
                            error
                                .downcast_ref::<S::Error>()
                                .expect("a group commits with its own state's error type")
                                .clone(),
                        ),
                    });
                }),
                _reservation: reservation,
            }
        });
        cell.group.push(queued);
        run_group(cell, observer, || slot.lock().is_some());
        slot.lock().take()
    }
}

/// Takes the turn and the lock and, unless this job's own write was
/// `delivered` by another job meanwhile, runs every queued write of `cell`,
/// then commits once.
fn run_group<S: GroupCommit>(
    cell: &GraphCell<S>,
    observer: &impl LockObserver,
    delivered: impl Fn() -> bool,
) {
    // Declared first so it runs last: after the guard is released.
    let _released = ReleaseNotice(observer);
    observer.before_lock();
    // Declared before the guard, so given back after the lock is released.
    let Some(_turn) = cell.group.take_turn(delivered) else {
        observer.lock_acquired();
        return;
    };
    cell.group.wait();
    let mut guard = cell.slot.write();
    observer.lock_acquired();
    // Drained under the graph lock, so the order of the queue is the order
    // in which the batches run, and the group is every write queued by now.
    let batch: Vec<Queued<S>> = cell.group.queue.lock().items.drain(..).collect();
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
                let _unrun = queued(cell, Err(refusal));
            }
            return;
        }
    };
    let writes = batch.len();
    slot.failed = true;
    let applied: Vec<Applied> = batch
        .into_iter()
        .map(|queued| queued(cell, Ok((&mut *state, ticket))))
        .collect();
    let committing = Instant::now();
    let committed = state.commit();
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
    drop(guard);
    cell.group.ended(writes, commit);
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
}
