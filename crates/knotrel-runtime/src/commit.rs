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
//! the lock is released, so no job waits for anything but the lock.
//!
//! **Invariant.** Every result is delivered under the lock that ran its
//! batch, after the commit that covers it. A write whose batch did not run
//! (graph failed or unloaded, a panic in an earlier batch of the group)
//! finds no result and answers [`GroupWriteError::Unavailable`].
//!
//! A failed commit fails the graph before the lock is released, so no later
//! job, reads included, observes the uncommitted batches (decision 5).
//!
//! Cost: one queue push and one drain per job, `O(1)` amortized, and one
//! commit per critical section instead of one per write.

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use crate::budget::Reservation;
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

/// One write waiting in a graph's group-commit queue.
pub(crate) type Queued<S> = Box<dyn FnOnce(&GraphCell<S>, &mut S) -> Applied + Send>;

/// Where a queued write's result lands.
type ResultSlot<R, E> = Arc<parking_lot::Mutex<Option<Result<R, GroupWriteError<E>>>>>;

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
    pub fn write_group<R: Send + 'static>(
        &self,
        observer: &impl LockObserver,
        growth: impl FnOnce(&S) -> Growth + Send + 'static,
        work: impl FnOnce(&mut S) -> R + Send + 'static,
    ) -> Result<R, GroupWriteError<S::Error>> {
        let cell = self.cell();
        let slot: ResultSlot<R, S::Error> = Arc::new(parking_lot::Mutex::new(None));
        let landing = Arc::clone(&slot);
        let queued: Queued<S> = Box::new(move |cell, state| {
            let reservation = match cell.reserve_growth(|| growth(state)) {
                Ok(reservation) => reservation,
                Err(error) => {
                    *landing.lock() = Some(Err(GroupWriteError::Memory(error)));
                    return Applied {
                        deliver: Box::new(|_| {}),
                        _reservation: None,
                    };
                }
            };
            let result = work(state);
            Applied {
                deliver: Box::new(move |committed| {
                    *landing.lock() = Some(match committed {
                        Ok(()) => Ok(result),
                        Err(error) => Err(GroupWriteError::Commit(
                            error
                                .downcast_ref::<S::Error>()
                                .expect("a group commits with its own state's error type")
                                .clone(),
                        )),
                    });
                }),
                _reservation: reservation,
            }
        });
        cell.group.lock().push_back(queued);
        run_group(cell, observer);
        let result = slot.lock().take();
        result.unwrap_or(Err(GroupWriteError::Unavailable))
    }
}

/// Takes the lock and runs every queued write of `cell`, then commits once.
fn run_group<S: GroupCommit>(cell: &GraphCell<S>, observer: &impl LockObserver) {
    // Declared first so it runs last: after the guard is released.
    let _released = ReleaseNotice(observer);
    observer.before_lock();
    let mut guard = cell.slot.write();
    observer.lock_acquired();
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
    slot.failed = true;
    let applied: Vec<Applied> = batch
        .into_iter()
        .map(|queued| queued(cell, state))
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
