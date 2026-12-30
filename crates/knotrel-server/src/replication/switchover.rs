//! The planned switchover of a replicated graph ([ADR 0042] decision 4): the
//! protocol of a planned move ([`crate::migration`]) to a replica that is in
//! sync, which has the graph already, so nothing is copied.
//!
//! The move's destination asks the task that follows the graph
//! ([`super::follow`]), because that task owns the copy. Once the copy has the
//! final position P, the task makes a graph of this node from it, before the
//! commit: whatever can fail does so while the leader can still resume its
//! writes. It publishes and claims the graph only after the commit.
//!
//! The epoch of the handover is recorded next to the copy, as that of a
//! promotion is: a node that stops after the commit finishes from there.
//!
//! [ADR 0042]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0042-promotion-and-fencing.md

use std::collections::HashMap;

use knotrel_cluster::{Epoch, GraphId};
use knotrel_storage::wal::CommitPosition;
use parking_lot::Mutex;
use tokio::sync::{oneshot, watch};

/// How the move ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Decided {
    Committed,
    /// It did not commit, and never will.
    Aborted,
    /// The catalog will say.
    Unknown,
}

/// A graph that this node is about to lead.
#[derive(Debug)]
pub(super) struct Request {
    /// The leader's epoch.
    pub(super) epoch: Epoch,
    /// Where the leader's log ends.
    pub(super) position: CommitPosition,
    /// Whether the graph is open and ready, or why not.
    pub(super) ready: oneshot::Sender<Result<(), String>>,
    pub(super) decided: oneshot::Receiver<Decided>,
}

/// The switchovers to this node that wait for the task that has the copy.
#[derive(Debug, Default)]
pub(crate) struct Switchovers {
    asked: Mutex<HashMap<GraphId, Request>>,
    news: watch::Sender<()>,
}

/// The destination's side of a [`Request`].
#[derive(Debug)]
pub(crate) struct Asked {
    pub(crate) ready: oneshot::Receiver<Result<(), String>>,
    /// Dropped unsent, it says [`Decided::Unknown`].
    pub(crate) decided: oneshot::Sender<Decided>,
}

impl Switchovers {
    /// Asks this node's replica of `graph` to take it over at `position`, from
    /// the leader at `epoch`.
    pub(crate) fn ask(&self, graph: &GraphId, epoch: Epoch, position: CommitPosition) -> Asked {
        let (ready, is_ready) = oneshot::channel();
        let (decide, decided) = oneshot::channel();
        let request = Request {
            epoch,
            position,
            ready,
            decided,
        };
        self.asked.lock().insert(graph.clone(), request);
        self.news.send_replace(());
        Asked {
            ready: is_ready,
            decided: decide,
        }
    }

    /// Whether a copy that ends at `end` is to take the graph over now.
    pub(super) fn is_due(&self, graph: &GraphId, end: CommitPosition) -> bool {
        let asked = self.asked.lock();
        asked.get(graph).is_some_and(|asked| asked.position <= end)
    }

    pub(super) fn take(&self, graph: &GraphId, end: CommitPosition) -> Option<Request> {
        if !self.is_due(graph, end) {
            return None;
        }
        // Given up by the destination meanwhile, perhaps.
        self.asked
            .lock()
            .remove(graph)
            .filter(|asked| !asked.ready.is_closed())
    }

    /// Waits until a copy that ends at `end` is to take the graph over.
    pub(super) async fn due(&self, graph: &GraphId, end: CommitPosition) {
        let mut news = self.news.subscribe();
        while !self.is_due(graph, end) {
            // The sender is `self`: it cannot be gone.
            let _ = news.changed().await;
        }
    }
}
