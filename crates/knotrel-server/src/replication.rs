//! The rules that keep the copies of a replicated graph equal
//! ([ADR 0038](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0038-per-graph-replication-protocol.md),
//! [ADR 0056](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0056-replicated-commits-and-the-turn.md)).
//!
//! Decisions only: no network, disk, clock or lock. [`leader`] decides what
//! is committed and who must confirm it, [`replica`] what a copy does with an
//! answer. Their callers send, store and apply. The simulation in the tests
//! runs these same functions over lost, late and repeated messages, crashes
//! and lost disks, and checks what its clients saw.
//!
//! The rules hold for one graph and rest on two facts from outside:
//!
//! - a leader serves only while its lease is valid, and a later claim needs
//!   that lease gone (ADR 0026 decision 4);
//! - a node claims a graph only as its last owner or as a member of the
//!   in-sync set, and only with a complete copy (ADR 0042 decision 1).
#![cfg_attr(
    not(test),
    expect(dead_code, reason = "called from step 5 of ADR 0056 on")
)]

pub(crate) mod aside;
pub(crate) mod commit;
pub(crate) mod follow;
pub(crate) mod follower;
mod lag;
mod leader;
pub(crate) mod members;
pub(crate) mod memory;
pub(crate) mod promote;
pub(crate) mod replace;
mod replica;
mod returned;
pub(crate) mod serve;
pub(crate) mod setting;
pub(crate) mod switchover;
pub(crate) mod wire;

#[cfg(test)]
mod checker;
#[cfg(test)]
mod creation_tests;
#[cfg(test)]
mod lost_leader_tests;
#[cfg(test)]
mod members_tests;
#[cfg(test)]
mod network_tests;
#[cfg(test)]
mod promote_tests;
#[cfg(test)]
mod replace_tests;
#[cfg(test)]
mod setting_tests;
#[cfg(test)]
mod simulation;
#[cfg(test)]
mod switchover_tests;

/// Identifies one copy of a graph on one node, chosen at random when the copy
/// is started and stored with it. A node that lost its disk starts another
/// copy, so a confirmation of the lost one is recognized.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct CopyId(u128);

/// When a write of the graph is committed (ADR 0039 decision 1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AckLevel {
    /// Every member of the in-sync set has synced it, and the set has at
    /// least this many members, the leader included.
    InSync {
        /// At least 2.
        min_in_sync: usize,
    },
    /// The leader has synced it.
    Leader,
}
