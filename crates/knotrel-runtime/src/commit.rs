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
use std::fmt;
use std::sync::Arc;

use crate::budget::Reservation;
use crate::fence::{FencedError, Refusal, Ticket};
use crate::graph::{GraphCell, Job, LockObserver, PanicMarker, ReleaseNotice};
use crate::residency::{Growth, MemoryError};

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
        cell.group.lock().push_back(queued);
        run_group(cell, observer, || slot.lock().is_some());
        slot.lock().take()
    }
}

/// Takes the lock and, unless this job's own write was `delivered` by another
/// job meanwhile, runs every queued write of `cell`, then commits once.
fn run_group<S: GroupCommit>(
    cell: &GraphCell<S>,
    observer: &impl LockObserver,
    delivered: impl FnOnce() -> bool,
) {
    // Declared first so it runs last: after the guard is released.
    let _released = ReleaseNotice(observer);
    observer.before_lock();
    let mut guard = cell.slot.write();
    observer.lock_acquired();
    if delivered() {
        return;
    }
    // Drained under the graph lock, so the order of the queue is the order
    // in which the batches run.
    let batch: Vec<Queued<S>> = cell.group.lock().drain(..).collect();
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
    slot.failed = true;
    let applied: Vec<Applied> = batch
        .into_iter()
        .map(|queued| queued(cell, Ok((&mut *state, ticket))))
        .collect();
    let committed = state.commit();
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
