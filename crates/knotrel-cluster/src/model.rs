//! The values the control plane stores.

use std::collections::BTreeSet;

use crate::error::ControlPlaneError;
use crate::ids::{
    ClusterNodeId, CreationKey, Epoch, GraphId, LeaseId, RequestDigest, Revision, TenantId,
};
use crate::token::TransferToken;

/// How long a creation entry lasts from its creation time: 24 hours, in
/// milliseconds. The 1.4 rule of
/// [ADR 0022](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0022-persistent-catalog-and-idempotent-creation.md)
/// decision 4, made cluster-wide by
/// [ADR 0030](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0030-graph-creation-in-cluster-mode.md).
pub const CREATION_WINDOW_MS: u64 = 24 * 60 * 60 * 1000;
/// Maximum number of creation entries of one tenant within their window,
/// across the whole cluster (the 1.4 per-tenant limit).
pub const MAX_CREATION_ENTRIES_PER_TENANT: usize = 256;
/// Maximum length of a creation idempotency key, in bytes (the 1.4 bound).
pub const MAX_CREATION_KEY_BYTES: usize = 256;
/// Maximum length of a graph's encoded record, in bytes.
pub const MAX_RECORD_BYTES: usize = 64 * 1024;
/// Maximum length of a node's advertised URL, in bytes.
pub const MAX_URL_BYTES: usize = 2048;
/// Maximum length of a node's advertised capacity, in bytes.
pub const MAX_ADVERTISED_BYTES: usize = 4096;
/// Maximum number of capacity reservations held on one node at a time:
/// creations placed on it that it has not confirmed yet.
pub const MAX_RESERVATIONS_PER_NODE: usize = 1024;

fn invalid(detail: &str) -> ControlPlaneError {
    ControlPlaneError::Invalid(detail.to_owned())
}

/// A value read from the store, with the revision that last changed it.
///
/// Guarded transactions take that revision back, and fail with
/// [`Conflict::RevisionMismatch`](crate::Conflict::RevisionMismatch) if the
/// value changed meanwhile.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Versioned<T> {
    /// The value.
    pub value: T,
    /// The revision of the transaction that last changed it.
    pub revision: Revision,
}

/// The lifecycle state of a catalogued graph.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum GraphState {
    /// Created in the catalog, and not yet confirmed by its owner
    /// ([ADR 0030](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0030-graph-creation-in-cluster-mode.md)
    /// decision 2).
    Loading,
    /// Confirmed by its owner.
    Active,
    /// Its deletion is marked; the owner, or any node if the owner is lost,
    /// completes it.
    Deleting,
}

/// The catalog entry of one created graph
/// ([ADR 0026](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0026-ownership-epochs-and-fencing.md)
/// decision 2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CatalogEntry {
    /// The graph.
    pub graph: GraphId,
    /// The tenant that owns it.
    pub tenant: TenantId,
    /// The graph's descriptive record, as the server encodes it. Opaque to
    /// this crate; at most [`MAX_RECORD_BYTES`] bytes.
    pub record: String,
    /// The node that owns the graph, or is about to claim it.
    pub owner: ClusterNodeId,
    /// The epoch of the newest claim, or [`Epoch::ZERO`] before the first.
    pub epoch: Epoch,
    /// The lifecycle state.
    pub state: GraphState,
    /// Creation time, in milliseconds since the Unix epoch, by the wall clock
    /// of the node that created the entry.
    pub created_at_ms: u64,
    /// The copies of a replicated graph, or `None` for a graph without
    /// replication. Always `None` on layout 1
    /// ([ADR 0056](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0056-replicated-commits-and-the-turn.md)
    /// decision 8).
    pub replica_set: Option<ReplicaSet>,
}

/// Most replicas a graph may have besides its leader
/// ([ADR 0041](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0041-replica-lifecycle-and-placement.md)
/// decision 1).
pub const MAX_REPLICAS: usize = 2;

/// When a write of a replicated graph is acknowledged
/// ([ADR 0039](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0039-replication-acknowledgement-levels.md)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReplicaAck {
    /// Once every member of the in-sync set has synced it, and the set has
    /// at least `min_in_sync` members, the leader included.
    InSync {
        /// From 1 to [`MAX_REPLICAS`] plus one.
        min_in_sync: u8,
    },
    /// Once the leader alone has synced it.
    Leader,
}

/// The copies of a replicated graph, part of its owner's record
/// ([ADR 0038](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0038-per-graph-replication-protocol.md)
/// decision 4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaSet {
    /// The nodes that hold or are building a copy, without the leader.
    pub replicas: BTreeSet<ClusterNodeId>,
    /// Those of `replicas` that go once the others are in sync: each has its
    /// replacement among them. They do not count as replicas of the graph.
    pub leaving: BTreeSet<ClusterNodeId>,
    /// The nodes that have every committed record: the leader, and some of
    /// `replicas`.
    pub in_sync: BTreeSet<ClusterNodeId>,
    /// The acknowledgement level.
    pub ack: ReplicaAck,
    /// The leader's epoch when the set was last written.
    pub epoch: Epoch,
}

impl ReplicaSet {
    /// Checks that the set is one `leader` may write.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] naming the first rule broken.
    pub fn validate(&self, leader: &ClusterNodeId) -> Result<(), ControlPlaneError> {
        if !self.leaving.is_subset(&self.replicas) {
            return Err(invalid("a node that leaves is a replica"));
        }
        if self.replicas.len() > 2 * MAX_REPLICAS || self.count() > MAX_REPLICAS {
            return Err(invalid("a graph has at most two replicas"));
        }
        if self.replicas.contains(leader) {
            return Err(invalid("the leader is not one of its replicas"));
        }
        if !self.in_sync.contains(leader) {
            return Err(invalid("the leader is always in sync"));
        }
        if self
            .in_sync
            .iter()
            .any(|node| node != leader && !self.replicas.contains(node))
        {
            return Err(invalid("a node in sync is the leader or a replica"));
        }
        if let ReplicaAck::InSync { min_in_sync } = self.ack
            && !(1..=MAX_REPLICAS + 1).contains(&usize::from(min_in_sync))
        {
            return Err(invalid("min_in_sync must be from 1 to 3"));
        }
        Ok(())
    }

    /// How many replicas the graph is to have.
    #[must_use]
    pub fn count(&self) -> usize {
        self.replicas.difference(&self.leaving).count()
    }

    /// Makes the replica `node` the leader and `before`, the old one, a
    /// replica. A node that was to leave passes that on.
    pub(crate) fn lead(&mut self, node: &ClusterNodeId, before: &ClusterNodeId) {
        self.replicas.remove(node);
        self.replicas.insert(before.clone());
        if self.leaving.remove(node) {
            self.leaving.insert(before.clone());
        }
        self.in_sync = BTreeSet::from([node.clone()]);
    }

    /// Whether promoting `node` keeps every acknowledged write: the graph
    /// acknowledges at level `in_sync` and `node` is in the in-sync set.
    #[must_use]
    pub fn has_every_acknowledged_write(&self, node: &ClusterNodeId) -> bool {
        matches!(self.ack, ReplicaAck::InSync { .. }) && self.in_sync.contains(node)
    }
}

/// A change of a graph's replica set by its leader
/// ([`ControlPlane::set_replicas`](crate::ControlPlane::set_replicas)).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplicaSetChange {
    /// The graph.
    pub graph: GraphId,
    /// The leader, which holds the graph's claim.
    pub leader: ClusterNodeId,
    /// The epoch of that claim.
    pub epoch: Epoch,
    /// The revision of the catalog entry the leader last read.
    pub expected: Revision,
    /// The new set, with `epoch` as its epoch; `None` turns replication
    /// off.
    pub set: Option<ReplicaSet>,
}

/// A promotion of a replica to leader
/// ([`ControlPlane::promote`](crate::ControlPlane::promote)).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PromotionRequest {
    /// The replica that takes the graph, with its lease and the catalog
    /// epoch it takes over from.
    pub claim: ClaimRequest,
    /// Whether the operator accepts that acknowledged writes may be lost
    /// ([ADR 0042](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0042-promotion-and-fencing.md)
    /// decision 8).
    pub accept_data_loss: bool,
}

/// The registration of a cluster node, bound to the node's lease.
///
/// It disappears when the lease expires or is revoked. Other nodes read it
/// to build hints ([ADR 0027](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0027-owner-routing-and-no-effect-answers.md)
/// decision 3) and to reach the node's internal migration listener.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeRegistration {
    /// The node.
    pub node: ClusterNodeId,
    /// The node's lease.
    pub lease: LeaseId,
    /// The client endpoint the node's operator configured
    /// (`KNOTREL_CLUSTER_ADVERTISE_URL`), returned in hints. 1 to
    /// [`MAX_URL_BYTES`] bytes.
    pub client_url: String,
    /// The node's internal migration listener, never named in a hint
    /// ([ADR 0029](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md)).
    /// 1 to [`MAX_URL_BYTES`] bytes.
    pub internal_url: String,
    /// The capacity the node advertises for placement, as the server encodes
    /// it. Opaque to this crate; at most [`MAX_ADVERTISED_BYTES`] bytes.
    pub advertised: String,
}

impl NodeRegistration {
    /// Checks the bounds of the text fields.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] naming the first field out of bounds.
    pub fn validate(&self) -> Result<(), ControlPlaneError> {
        for (name, url) in [
            ("client_url", &self.client_url),
            ("internal_url", &self.internal_url),
        ] {
            if url.is_empty() || url.len() > MAX_URL_BYTES {
                return Err(ControlPlaneError::Invalid(format!(
                    "{name} must be 1 to {MAX_URL_BYTES} bytes"
                )));
            }
        }
        if self.advertised.len() > MAX_ADVERTISED_BYTES {
            return Err(invalid("advertised capacity is too long"));
        }
        Ok(())
    }
}

/// An ownership claim of one graph, bound to its owner's node lease
/// ([ADR 0026](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0026-ownership-epochs-and-fencing.md)
/// decision 2).
///
/// It disappears in exactly two cases: its owner releases it, or the owner's
/// node lease expires (or is revoked).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Claim {
    /// The graph.
    pub graph: GraphId,
    /// The node that holds the claim.
    pub owner: ClusterNodeId,
    /// The claimed epoch.
    pub epoch: Epoch,
    /// The owner's node lease.
    pub lease: LeaseId,
}

/// The final position P of a migration
/// ([ADR 0028](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md)
/// decision 3).
///
/// For a durable graph, the final commit position of its log. For a
/// `source_managed` graph, the state version of the snapshot the source took
/// when it stopped admitting writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CutoverPosition(pub u64);

/// The state of a migration record.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum MigrationState {
    /// The destination copies the graph while the source serves.
    Copying,
    /// The source stopped admitting writes and recorded the final position.
    Cutover {
        /// The final position P.
        position: CutoverPosition,
    },
    /// The catalog names the destination as owner. Terminal.
    Committed {
        /// The final position P.
        position: CutoverPosition,
    },
    /// The move was abandoned; the source stays the owner. Terminal.
    Aborted,
}

impl MigrationState {
    /// Whether the state is terminal (committed or aborted).
    #[must_use]
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Committed { .. } | Self::Aborted)
    }

    /// The state's name: `copying`, `cutover`, `committed` or `aborted`.
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::Copying => "copying",
            Self::Cutover { .. } => "cutover",
            Self::Committed { .. } => "committed",
            Self::Aborted => "aborted",
        }
    }
}

/// The migration record of one graph
/// ([ADR 0028](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md)
/// decision 1). A graph has at most one record; a new migration replaces a
/// terminal one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MigrationRecord {
    /// The graph.
    pub graph: GraphId,
    /// The owner the graph moves from.
    pub source: ClusterNodeId,
    /// The node the graph moves to; it coordinates the move.
    pub destination: ClusterNodeId,
    /// The catalog epoch when the move began. Cutover and commit require it
    /// to be still current.
    pub epoch: Epoch,
    /// The state.
    pub state: MigrationState,
}

/// The longest failure reason a [`MoveRequestState::Failed`] keeps, in
/// bytes.
pub const MAX_MOVE_REASON_BYTES: usize = 1024;

/// The state of a [`MoveRequest`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum MoveRequestState {
    /// The destination has yet to carry the move out, or is carrying it
    /// out. Its reservation is held.
    Pending,
    /// The destination tried the move and it failed; the graph stayed where
    /// it was and the reservation was released. Terminal: a new request
    /// replaces it.
    Failed {
        /// Why, at most [`MAX_MOVE_REASON_BYTES`] bytes.
        reason: String,
    },
}

impl MoveRequestState {
    /// The state's name: `pending` or `failed`.
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Failed { .. } => "failed",
        }
    }
}

/// An operator's request to move a graph to another node. The control plane
/// records it, with capacity reserved on the destination; the destination
/// carries it out as a planned move
/// ([ADR 0028](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md)
/// decision 1) and removes it once the graph is there. A graph has at most
/// one request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MoveRequest {
    /// The graph.
    pub graph: GraphId,
    /// The owner when the move was requested.
    pub source: ClusterNodeId,
    /// The node the graph moves to.
    pub destination: ClusterNodeId,
    /// Request time, in milliseconds since the Unix epoch, by the wall clock
    /// of the node that recorded it.
    pub requested_at_ms: u64,
    /// The state.
    pub state: MoveRequestState,
}

/// Arguments of [`ControlPlane::request_move`](crate::ControlPlane::request_move).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewMoveRequest {
    /// The graph.
    pub graph: GraphId,
    /// The node the graph moves to.
    pub destination: ClusterNodeId,
    /// What the move reserves on the destination, and the room it read from
    /// the destination's registration.
    pub reservation: ReservationRequest,
    /// The request time, in milliseconds since the Unix epoch.
    pub now_ms: u64,
}

/// A node being drained: it takes no new graphs (no creation is placed on
/// it and no move goes to it), and it moves the graphs it owns to other
/// nodes. The marker has no lease: it outlives restarts of the node, until
/// an operator clears it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Drain {
    /// The node.
    pub node: ClusterNodeId,
    /// Whether graphs that cannot move are deleted instead of blocking the
    /// drain.
    pub force: bool,
    /// Request time, in milliseconds since the Unix epoch, by the wall clock
    /// of the node that recorded it.
    pub requested_at_ms: u64,
}

/// A creation idempotency entry, cluster-wide
/// ([ADR 0030](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0030-graph-creation-in-cluster-mode.md)
/// decision 1).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreationEntry {
    /// The tenant that created the graph.
    pub tenant: TenantId,
    /// The idempotency key.
    pub key: CreationKey,
    /// The digest of the creation request.
    pub digest: RequestDigest,
    /// The graph created.
    pub graph: GraphId,
    /// Creation time, in milliseconds since the Unix epoch, by the wall clock
    /// of the node that created the entry.
    pub created_at_ms: u64,
}

impl CreationEntry {
    /// Whether the entry is within its window at `now_ms`. An entry whose
    /// creation time is in the future (a clock that went back) is within its
    /// window, as in 1.4.
    ///
    /// ```
    /// use knotrel_cluster::{CREATION_WINDOW_MS, CreationEntry, CreationKey, GraphId, RequestDigest, TenantId};
    ///
    /// let entry = CreationEntry {
    ///     tenant: TenantId::local_default(),
    ///     key: CreationKey::new("k")?,
    ///     digest: RequestDigest::new([1; 32])?,
    ///     graph: GraphId::new("g_1")?,
    ///     created_at_ms: 1_000,
    /// };
    /// assert!(entry.is_live(1_000 + CREATION_WINDOW_MS - 1));
    /// assert!(!entry.is_live(1_000 + CREATION_WINDOW_MS));
    /// # Ok::<(), knotrel_cluster::ControlPlaneError>(())
    /// ```
    #[must_use]
    pub fn is_live(&self, now_ms: u64) -> bool {
        now_ms < self.created_at_ms.saturating_add(CREATION_WINDOW_MS)
    }
}

/// A creation request with an idempotency key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreationRequest {
    /// The idempotency key.
    pub key: CreationKey,
    /// The digest of the request.
    pub digest: RequestDigest,
}

/// Arguments of [`ControlPlane::create_graph`](crate::ControlPlane::create_graph).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewGraph {
    /// The new graph's identifier.
    pub graph: GraphId,
    /// The tenant that creates it.
    pub tenant: TenantId,
    /// The graph's encoded record, at most [`MAX_RECORD_BYTES`] bytes.
    pub record: String,
    /// The chosen owner.
    pub owner: ClusterNodeId,
    /// The idempotency key and request digest, if the request had a key.
    pub creation: Option<CreationRequest>,
    /// The cluster-wide graph quota of the tenant, if any: the creation is
    /// refused when the tenant already has this many catalogued graphs.
    pub tenant_max_graphs: Option<u64>,
    /// The capacity the creation reserves on `owner` until the owner
    /// confirms it.
    pub reservation: ReservationRequest,
    /// The replicas the graph starts with, if any: at epoch zero, with
    /// `owner` alone in the in-sync set. The entry holds them from its first
    /// revision, so the graph never exists without them.
    pub replica_set: Option<ReplicaSet>,
    /// The creating node's wall-clock time, in milliseconds since the Unix
    /// epoch: the entry's creation time and the time the creation window is
    /// evaluated at.
    pub now_ms: u64,
}

/// The room a node has for new graphs, as the creating node computed it from
/// the node's advertised capacity
/// ([`NodeRegistration::advertised`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Room {
    /// How many more graphs the node takes, or `None` without a bound.
    pub graphs: Option<u64>,
    /// How many more accounted bytes the node takes, or `None` without a
    /// bound.
    pub bytes: Option<u64>,
}

impl Room {
    /// Room without a bound.
    pub const UNBOUNDED: Self = Self {
        graphs: None,
        bytes: None,
    };

    /// Whether reservations of `graphs` graphs and `bytes` bytes in all fit.
    ///
    /// ```
    /// use knotrel_cluster::Room;
    ///
    /// let room = Room { graphs: Some(2), bytes: Some(100) };
    /// assert!(room.fits(2, 100));
    /// assert!(!room.fits(3, 100));
    /// assert!(!room.fits(1, 101));
    /// assert!(Room::UNBOUNDED.fits(u64::MAX, u64::MAX));
    /// ```
    #[must_use]
    pub fn fits(self, graphs: u64, bytes: u64) -> bool {
        self.graphs.is_none_or(|room| graphs <= room) && self.bytes.is_none_or(|room| bytes <= room)
    }
}

/// What a creation reserves on its chosen owner
/// ([ADR 0030](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0030-graph-creation-in-cluster-mode.md)
/// decision 1).
///
/// The room was computed from the owner's registration at `registration`;
/// the creation is refused if the registration changed since, so two
/// creations never both count on room the owner has already given away.
/// The reservations held on the owner count against the room: the new one
/// must fit with them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReservationRequest {
    /// The accounted bytes the graph takes on its owner when it is created.
    pub bytes: u64,
    /// The revision of the owner's registration the room was read from.
    pub registration: Revision,
    /// The owner's room at that revision.
    pub room: Room,
}

/// Capacity reserved on a node for a graph placed on it, from the graph's
/// creation until the node confirms the creation
/// ([`ControlPlane::activate_graph`](crate::ControlPlane::activate_graph))
/// or the graph's entry is removed; or for a graph moving to it, while its
/// [`MoveRequest`] is pending.
///
/// A node reads its reservations
/// ([`ControlPlane::reservations`](crate::ControlPlane::reservations)) to
/// find the creations it has to finish, after a restart included.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Reservation {
    /// The graph.
    pub graph: GraphId,
    /// The graph's tenant.
    pub tenant: TenantId,
    /// The accounted bytes reserved.
    pub bytes: u64,
    /// Creation time, in milliseconds since the Unix epoch, by the wall clock
    /// of the node that created the graph.
    pub created_at_ms: u64,
}

/// The outcome of [`ControlPlane::create_graph`](crate::ControlPlane::create_graph)
/// when it does not fail.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CreateOutcome {
    /// The graph's entry was created in state [`GraphState::Loading`], with
    /// its creation entry if the request had a key.
    Created(Versioned<CatalogEntry>),
    /// The same key and the same request were seen within the window, and
    /// the graph is still catalogued and not being deleted: return its
    /// identifier (once it is [`GraphState::Active`]), and create nothing.
    Replay(Versioned<CatalogEntry>),
    /// The same key and the same request were seen within the window, but
    /// the graph was deleted or is being deleted: create nothing.
    Deleted {
        /// The graph the first request created.
        graph: GraphId,
    },
}

/// Arguments of [`ControlPlane::claim`](crate::ControlPlane::claim) and
/// [`ControlPlane::adopt`](crate::ControlPlane::adopt).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClaimRequest {
    /// The graph.
    pub graph: GraphId,
    /// The claiming node.
    pub node: ClusterNodeId,
    /// The claiming node's lease, under which it is registered.
    pub lease: LeaseId,
    /// The catalog epoch the node read; the claim takes the next one.
    pub expected_epoch: Epoch,
}

/// Arguments of [`ControlPlane::begin_migration`](crate::ControlPlane::begin_migration).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewMigration {
    /// The graph.
    pub graph: GraphId,
    /// The current owner, which must hold the claim at the catalog epoch.
    pub source: ClusterNodeId,
    /// The destination, which coordinates the move.
    pub destination: ClusterNodeId,
    /// The move's transfer token
    /// ([ADR 0029](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md)
    /// decision 2).
    pub token: TransferToken,
}

/// A transfer request to verify with
/// [`ControlPlane::verify_transfer`](crate::ControlPlane::verify_transfer).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TransferRequest {
    /// The graph the request names.
    pub graph: GraphId,
    /// The epoch the request names.
    pub epoch: Epoch,
    /// The node that presents the request.
    pub destination: ClusterNodeId,
    /// The token presented, as text.
    pub token: String,
}

/// A lease granted by [`ControlPlane::grant_lease`](crate::ControlPlane::grant_lease).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LeaseGrant {
    /// The lease.
    pub lease: LeaseId,
    /// The time-to-live the control plane granted, which may differ from the
    /// requested one (etcd raises it to its minimum).
    pub ttl: crate::LeaseTtl,
}

/// One page of [`ControlPlane::list_graphs`](crate::ControlPlane::list_graphs).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GraphPage {
    /// The entries, in ascending graph identifier order.
    pub entries: Vec<Versioned<CatalogEntry>>,
    /// The identifier to pass as `after` for the next page, or `None` when
    /// the listing is complete.
    pub next_after: Option<GraphId>,
}

/// Which changes a watch delivers.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub enum WatchScope {
    /// Every change below.
    All,
    /// Catalog entries.
    Catalog,
    /// Ownership claims.
    Claims,
    /// Migration records.
    Migrations,
    /// Node registrations.
    Nodes,
    /// The catalog entry, claim and migration record of one graph.
    Graph(GraphId),
}

impl WatchScope {
    /// Whether this scope delivers `change`.
    #[must_use]
    pub fn matches(&self, change: &Change) -> bool {
        match self {
            Self::All => true,
            Self::Catalog => matches!(change, Change::Graph(_) | Change::GraphRemoved(_)),
            Self::Claims => matches!(change, Change::Claim(_) | Change::ClaimRemoved(_)),
            Self::Migrations => {
                matches!(change, Change::Migration(_) | Change::MigrationRemoved(_))
            }
            Self::Nodes => matches!(change, Change::Node(_) | Change::NodeRemoved(_)),
            Self::Graph(graph) => change.graph() == Some(graph),
        }
    }
}

/// One change delivered by a watch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Change {
    /// A catalog entry was created or changed.
    Graph(Versioned<CatalogEntry>),
    /// A catalog entry was removed.
    GraphRemoved(GraphId),
    /// A claim was created.
    Claim(Versioned<Claim>),
    /// A claim was released, or its lease ended.
    ClaimRemoved(GraphId),
    /// A migration record was created or changed.
    Migration(Versioned<MigrationRecord>),
    /// A migration record was removed.
    MigrationRemoved(GraphId),
    /// A node registered or changed its registration.
    Node(Versioned<NodeRegistration>),
    /// A registration was removed, or its lease ended.
    NodeRemoved(ClusterNodeId),
}

impl Change {
    /// The graph the change concerns, if any.
    #[must_use]
    pub fn graph(&self) -> Option<&GraphId> {
        match self {
            Self::Graph(entry) => Some(&entry.value.graph),
            Self::Claim(claim) => Some(&claim.value.graph),
            Self::Migration(record) => Some(&record.value.graph),
            Self::GraphRemoved(graph)
            | Self::ClaimRemoved(graph)
            | Self::MigrationRemoved(graph) => Some(graph),
            Self::Node(_) | Self::NodeRemoved(_) => None,
        }
    }
}

/// A change and the revision of the transaction that made it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WatchEvent {
    /// The revision of the transaction. Several events can share one
    /// revision, for example every claim removed by one lease expiry.
    pub revision: Revision,
    /// The change.
    pub change: Change,
}
