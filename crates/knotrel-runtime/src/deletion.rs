//! Deletion drain: waiting until a deleted graph is removed.

use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::{Condvar, Mutex};
use tokio::sync::watch;

/// Set once, when a graph is removed; observable both blocking and async.
pub(crate) struct DrainSignal {
    done: Mutex<bool>,
    condvar: Condvar,
    sender: watch::Sender<bool>,
}

impl Default for DrainSignal {
    fn default() -> Self {
        Self {
            done: Mutex::new(false),
            condvar: Condvar::new(),
            sender: watch::Sender::new(false),
        }
    }
}

impl DrainSignal {
    pub(crate) fn signal(&self) {
        *self.done.lock() = true;
        self.condvar.notify_all();
        self.sender.send_replace(true);
    }

    fn is_done(&self) -> bool {
        *self.done.lock()
    }
}

/// The outcome of waiting for a deletion's drain.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DrainOutcome {
    /// Every pin was released and the graph was removed.
    Drained,
    /// The wait ended with work still pinning the graph. The graph stays
    /// `Deleting` (refusing new work) and is removed when the last pin is
    /// released; nothing is interrupted.
    StillDraining,
}

/// A requested deletion.
///
/// Returned by [`Runtime::delete`](crate::Runtime::delete), including for a
/// second request on a graph that is already being deleted (both observe the
/// same drain). It does not pin the graph: holding or dropping it changes
/// nothing about the removal.
#[derive(Clone)]
pub struct Deletion {
    signal: Arc<DrainSignal>,
    deadline: Duration,
    already_deleting: bool,
}

impl std::fmt::Debug for Deletion {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Deletion")
            .field("drained", &self.is_drained())
            .field("deadline", &self.deadline)
            .field("already_deleting", &self.already_deleting)
            .finish()
    }
}

impl Deletion {
    pub(crate) fn new(
        signal: Arc<DrainSignal>,
        deadline: Duration,
        already_deleting: bool,
    ) -> Self {
        Self {
            signal,
            deadline,
            already_deleting,
        }
    }

    /// Whether the graph has been removed.
    pub fn is_drained(&self) -> bool {
        self.signal.is_done()
    }

    /// Whether the graph was already being deleted when this deletion was
    /// requested.
    pub fn was_already_deleting(&self) -> bool {
        self.already_deleting
    }

    /// The runtime's drain deadline
    /// ([`RuntimeConfig::deletion_drain_deadline`](crate::RuntimeConfig::deletion_drain_deadline)).
    pub fn deadline(&self) -> Duration {
        self.deadline
    }

    /// Blocks the calling thread until the graph is removed or `timeout`
    /// elapses. Never call it on an async executor thread; use
    /// [`Self::drained`] there.
    pub fn wait_timeout(&self, timeout: Duration) -> DrainOutcome {
        let deadline = Instant::now().checked_add(timeout);
        let mut done = self.signal.done.lock();
        while !*done {
            match deadline {
                None => self.signal.condvar.wait(&mut done),
                Some(deadline) => {
                    if self
                        .signal
                        .condvar
                        .wait_until(&mut done, deadline)
                        .timed_out()
                    {
                        break;
                    }
                }
            }
        }
        if *done {
            DrainOutcome::Drained
        } else {
            DrainOutcome::StillDraining
        }
    }

    /// [`Self::wait_timeout`] with the runtime's drain deadline.
    pub fn wait(&self) -> DrainOutcome {
        self.wait_timeout(self.deadline)
    }

    /// Completes when the graph is removed. It has no deadline of its own
    /// (this crate has no timer): bound it with the executor's timer and
    /// [`Self::deadline`]. Cancel-safe.
    pub async fn drained(&self) {
        let mut receiver = self.signal.sender.subscribe();
        // The sender lives in the signal, which `self` keeps alive, so the
        // channel cannot close while waiting.
        let _ = receiver.wait_for(|done| *done).await;
    }
}
