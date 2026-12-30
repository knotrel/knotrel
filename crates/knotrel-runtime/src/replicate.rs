//! Commits that need more than this node ([ADR 0056]).
//!
//! A durable graph may have a [`CommitGate`], which knows when records synced
//! here are committed on enough nodes. The runtime calls it between the sync
//! of a group and the moment its writes become visible, and knows nothing
//! else about replication.
//!
//! - A **planned** group waits with no graph lock: reads answer from the last
//!   committed state.
//! - A **locked** group has changed the state already, so it waits under the
//!   exclusive lock. While its commit is [blocked](Wait::Blocked), new work on
//!   the graph is refused with [`Refusal::Unreplicated`].
//!
//! While a commit is blocked, the writes queued behind it are refused too.
//! They changed nothing.
//!
//! The wait ends with the commit, or without one when the claim is lost, the
//! graph is deleted or failed, or the gate gives up. The graph is then
//! failed: its log holds records whose outcome only a later leader decides.
//!
//! [ADR 0056]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0056-replicated-commits-and-the-turn.md
//! [`Refusal::Unreplicated`]: crate::Refusal::Unreplicated

use knotrel_storage::wal::CommitPosition;

/// What a commit is waiting for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wait {
    /// Every node it needs is expected to confirm.
    Confirming,
    /// Too few nodes are in sync: it cannot complete until one joins.
    Blocked,
}

/// Called by a waiting commit each time it looks again; `false` ends the
/// wait without a commit.
pub type Waiting<'a> = dyn FnMut(Wait) -> bool + 'a;

/// Decides when the synced records of one graph, written by one leader in one
/// epoch, are committed. Set with
/// [`DurableLog::replicate_through`](crate::DurableLog::replicate_through).
pub trait CommitGate: Send + Sync {
    /// The epoch that new records carry.
    fn epoch(&self) -> u64;

    /// Whether a new write could commit now. Called under a graph lock: it
    /// must not block.
    fn accepts_writes(&self) -> bool;

    /// Notes that this node's log is synced up to `end`, and blocks until
    /// everything up to `end` is committed. Returns whether it is.
    ///
    /// Calls `waiting` before each wait, which must be short (tens of
    /// milliseconds), and gives up as soon as that returns `false`.
    fn commit(&self, end: CommitPosition, waiting: &mut Waiting<'_>) -> bool;
}
