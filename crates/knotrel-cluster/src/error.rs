//! Errors of the control plane.

use std::fmt;

use crate::ids::{ClusterNodeId, Epoch, GraphId, LeaseId, Revision};
use crate::model::{GraphState, MigrationState};

/// Error of a [`ControlPlane`](crate::ControlPlane) operation.
///
/// The variants say whether the operation may have changed the store, which
/// is what the fencing rules depend on
/// ([ADR 0027](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0027-owner-routing-and-no-effect-answers.md)):
/// only [`OutcomeUnknown`](Self::OutcomeUnknown) leaves that open. See
/// [`may_have_applied`](Self::may_have_applied).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ControlPlaneError {
    /// A precondition of the transaction did not hold, so nothing changed.
    /// The caller re-reads and decides again.
    Conflict(Conflict),
    /// The control plane could not be reached, and the request was not
    /// delivered: nothing changed.
    Unavailable(String),
    /// The request may have been delivered, but no answer arrived: the
    /// transaction may or may not have been applied. The caller reads the
    /// store to learn the outcome before acting on it.
    OutcomeUnknown(String),
    /// A watch started at a revision the store has already compacted. The
    /// caller reads the current state and watches again from its revision.
    Compacted {
        /// The newest compacted revision.
        compact_revision: Revision,
    },
    /// An argument broke a rule of this crate (a bound or a syntax); nothing
    /// was sent.
    Invalid(String),
    /// A value in the store could not be decoded. The store was written by
    /// something other than a compatible Knotrel node.
    Corrupt {
        /// The key whose value is invalid.
        key: String,
        /// What is wrong with it.
        detail: String,
    },
}

impl ControlPlaneError {
    /// Whether the operation may have changed the store: `true` only for
    /// [`OutcomeUnknown`](Self::OutcomeUnknown).
    ///
    /// ```
    /// use knotrel_cluster::{Conflict, ControlPlaneError};
    ///
    /// assert!(!ControlPlaneError::Conflict(Conflict::GraphNotFound).may_have_applied());
    /// assert!(!ControlPlaneError::Unavailable("refused".into()).may_have_applied());
    /// assert!(ControlPlaneError::OutcomeUnknown("timeout".into()).may_have_applied());
    /// ```
    #[must_use]
    pub fn may_have_applied(&self) -> bool {
        matches!(self, Self::OutcomeUnknown(_))
    }

    /// The conflict, if this is a [`Conflict`](Self::Conflict).
    #[must_use]
    pub fn conflict(&self) -> Option<&Conflict> {
        match self {
            Self::Conflict(conflict) => Some(conflict),
            _ => None,
        }
    }
}

impl fmt::Display for ControlPlaneError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Conflict(conflict) => write!(f, "control-plane precondition failed: {conflict}"),
            Self::Unavailable(detail) => write!(f, "control plane unavailable: {detail}"),
            Self::OutcomeUnknown(detail) => {
                write!(f, "control-plane outcome unknown: {detail}")
            }
            Self::Compacted { compact_revision } => {
                write!(f, "revision compacted (through {compact_revision})")
            }
            Self::Invalid(detail) => write!(f, "invalid control-plane request: {detail}"),
            Self::Corrupt { key, detail } => {
                write!(f, "invalid control-plane value at {key}: {detail}")
            }
        }
    }
}

impl std::error::Error for ControlPlaneError {}

impl From<Conflict> for ControlPlaneError {
    fn from(conflict: Conflict) -> Self {
        Self::Conflict(conflict)
    }
}

/// A precondition of a transaction that did not hold.
///
/// Every variant guarantees that the transaction changed nothing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Conflict {
    /// The graph is not in the catalog.
    GraphNotFound,
    /// A graph with this identifier is already in the catalog.
    GraphExists,
    /// The graph is in a state that does not allow the transaction.
    GraphState {
        /// The graph's current state.
        state: GraphState,
    },
    /// The catalog names another owner.
    NotOwner {
        /// The owner the catalog names.
        owner: ClusterNodeId,
    },
    /// The catalog epoch is not the one the transaction expected.
    EpochMismatch {
        /// The current catalog epoch.
        current: Epoch,
    },
    /// The epoch counter cannot grow any more.
    EpochExhausted,
    /// An ownership claim still exists for the graph.
    ClaimHeld {
        /// The node that holds it.
        owner: ClusterNodeId,
        /// The claimed epoch.
        epoch: Epoch,
    },
    /// The caller does not hold the claim the transaction requires.
    ClaimNotHeld,
    /// A migration of the graph is in its write cutover.
    MigrationInCutover,
    /// A migration of the graph is open (neither committed nor aborted).
    MigrationOpen,
    /// The graph has no migration record.
    MigrationNotFound,
    /// The migration record is in a state that does not allow the
    /// transaction.
    MigrationState {
        /// The record's current state.
        state: MigrationState,
    },
    /// The migration was committed, so it can no longer be aborted.
    MigrationCommitted,
    /// The migration was aborted, so it can no longer be committed.
    MigrationAborted,
    /// The value changed since the caller read it.
    RevisionMismatch {
        /// The value's current revision, or `None` if it no longer exists.
        current: Option<Revision>,
    },
    /// The lease does not exist: it expired, was revoked or never existed.
    LeaseNotFound {
        /// The lease named by the request.
        lease: LeaseId,
    },
    /// The node is registered under another live lease, for example by
    /// another process using the same node identifier.
    NodeRegistered {
        /// The lease of the existing registration.
        lease: LeaseId,
    },
    /// The node is not registered under the lease named by the request.
    NodeNotRegistered,
    /// The creation key was used by this tenant for a different request
    /// within its window.
    CreationKeyReused {
        /// The graph created by the first request.
        graph: GraphId,
    },
    /// The tenant already has
    /// [`MAX_CREATION_ENTRIES_PER_TENANT`](crate::MAX_CREATION_ENTRIES_PER_TENANT)
    /// creation entries within their window.
    CreationWindowFull,
    /// The tenant already has as many graphs as the cluster-wide quota
    /// allows.
    TenantQuotaExceeded {
        /// The quota.
        limit: u64,
    },
    /// The chosen owner has no room for the graph: with the reservations it
    /// already holds, the new one would exceed the room the creation read,
    /// or [`MAX_RESERVATIONS_PER_NODE`](crate::MAX_RESERVATIONS_PER_NODE).
    CapacityExceeded {
        /// The reservations the owner already holds.
        reservations: u64,
    },
    /// The transfer request does not match an open migration of the graph to
    /// this destination, at this epoch, with this token. The cause is not
    /// told apart, so a refused caller learns nothing about the token.
    TransferRefused,
    /// A pending move request of the graph exists.
    MoveRequested {
        /// The node the request names.
        destination: ClusterNodeId,
    },
    /// The graph has no move request.
    MoveRequestNotFound,
    /// The node is being drained: it takes no new graph.
    NodeDraining,
    /// The control plane is on layout 1, which holds no replica sets.
    ReplicationUnsupported,
    /// The graph has a replica set, which the transaction does not handle.
    GraphReplicated,
    /// The node is not one of the graph's replicas.
    NotAReplica,
    /// Promoting the node could lose acknowledged writes, and the operator
    /// has not accepted that.
    NotInSync,
}

impl fmt::Display for Conflict {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::GraphNotFound => f.write_str("graph not in the catalog"),
            Self::GraphExists => f.write_str("graph already in the catalog"),
            Self::GraphState { state } => write!(f, "graph is {state:?}"),
            Self::NotOwner { owner } => write!(f, "the catalog names owner {owner}"),
            Self::EpochMismatch { current } => write!(f, "catalog epoch is {current}"),
            Self::EpochExhausted => f.write_str("epoch counter exhausted"),
            Self::ClaimHeld { owner, epoch } => {
                write!(f, "claim held by {owner} at epoch {epoch}")
            }
            Self::ClaimNotHeld => f.write_str("claim not held by the caller"),
            Self::MigrationInCutover => f.write_str("migration in cutover"),
            Self::MigrationOpen => f.write_str("migration open"),
            Self::MigrationNotFound => f.write_str("no migration record"),
            Self::MigrationState { state } => write!(f, "migration is {}", state.name()),
            Self::MigrationCommitted => f.write_str("migration committed"),
            Self::MigrationAborted => f.write_str("migration aborted"),
            Self::RevisionMismatch {
                current: Some(revision),
            } => {
                write!(f, "value changed (now at revision {revision})")
            }
            Self::RevisionMismatch { current: None } => f.write_str("value no longer exists"),
            Self::LeaseNotFound { lease } => write!(f, "lease {lease} not found"),
            Self::NodeRegistered { lease } => {
                write!(f, "node registered under lease {lease}")
            }
            Self::ReplicationUnsupported => f.write_str("replication needs control-plane layout 2"),
            Self::GraphReplicated => f.write_str("graph is replicated"),
            Self::NotAReplica => f.write_str("node is not a replica of the graph"),
            Self::NotInSync => f.write_str("node may miss acknowledged writes"),
            Self::NodeNotRegistered => f.write_str("node not registered under this lease"),
            Self::CreationKeyReused { graph } => {
                write!(f, "creation key reused (first created {graph})")
            }
            Self::CreationWindowFull => f.write_str("creation window full"),
            Self::TenantQuotaExceeded { limit } => {
                write!(f, "tenant graph quota of {limit} reached")
            }
            Self::CapacityExceeded { reservations } => {
                write!(f, "no room on the owner ({reservations} reservations held)")
            }
            Self::TransferRefused => f.write_str("transfer refused"),
            Self::MoveRequested { destination } => {
                write!(f, "a move to {destination} is requested")
            }
            Self::MoveRequestNotFound => f.write_str("no move request"),
            Self::NodeDraining => f.write_str("node is being drained"),
        }
    }
}
