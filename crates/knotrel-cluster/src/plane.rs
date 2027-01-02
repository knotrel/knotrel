//! The `ControlPlane` trait.

use std::fmt;
use std::future::Future;
use std::pin::Pin;

use crate::auth::AuthProbe;
use crate::error::ControlPlaneError;
use crate::ids::{
    ClusterNodeId, Epoch, EtcdClusterId, GraphId, LeaseId, LeaseTtl, Revision, TenantId,
};
use crate::model::{
    CatalogEntry, Claim, ClaimRequest, CreateOutcome, CutoverPosition, Drain, GraphPage,
    LeaseGrant, MigrationRecord, MoveRequest, NewGraph, NewMigration, NewMoveRequest,
    NodeRegistration, PromotionRequest, ReplicaSetChange, Reservation, TransferRequest, Versioned,
    WatchEvent, WatchScope,
};

/// A boxed, sendable future: the return type of every [`ControlPlane`]
/// operation, so the trait can be used as `dyn ControlPlane`.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The result of a [`ControlPlane`] operation.
pub type ControlPlaneResult<T> = Result<T, ControlPlaneError>;

/// A node registration with the revision that created it, as
/// [`ControlPlane::nodes_with_creation`] answers it: `None` when the control
/// plane does not know the revision. New in 1.8.
pub type CreatedRegistration = (Versioned<NodeRegistration>, Option<Revision>);

/// The cluster's single authority
/// ([ADR 0025](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0025-etcd-control-plane.md)):
/// the graph catalog, node registrations bound to node leases, ownership
/// claims bound to those leases, migration records, creation idempotency
/// entries and transfer tokens.
///
/// # Contract
///
/// Every write is one atomic transaction: either all of its preconditions
/// hold and all of its changes are applied at one new [`Revision`], or it
/// fails with [`ControlPlaneError::Conflict`] and changes nothing. Reads are
/// linearizable. The preconditions of each operation are listed in its
/// documentation, and they are the safety rules of ADR 0026, ADR 0028,
/// ADR 0030 and ADR 0031: an implementation must check every one of them
/// inside the transaction, never by a separate read.
///
/// An error other than [`ControlPlaneError::OutcomeUnknown`] guarantees that
/// nothing changed. After `OutcomeUnknown` the caller reads the store before
/// acting on the outcome.
///
/// Arguments are owned so the returned futures borrow only `self`.
///
/// # Implementations
///
/// [`MemoryControlPlane`](crate::MemoryControlPlane) is a deterministic
/// in-memory implementation with a controllable clock and fault injection,
/// for tests. The etcd implementation follows.
pub trait ControlPlane: Send + Sync + fmt::Debug {
    /// The store's current revision.
    fn current_revision(&self) -> BoxFuture<'_, ControlPlaneResult<Revision>>;

    /// The identifier of the etcd cluster behind the store
    /// ([`EtcdClusterId`]): a rebuilt or another cluster answers another
    /// one.
    fn cluster_id(&self) -> BoxFuture<'_, ControlPlaneResult<EtcdClusterId>>;

    /// Runs one authentication probe
    /// ([ADR 0035](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0035-per-node-etcd-authentication.md)
    /// decision 1): whether authentication is on, and what the rollback
    /// record says. A node runs it every 5 seconds.
    ///
    /// After an outcome of [`AuthProbe::Disabled`], every other operation
    /// fails with [`ControlPlaneError::Unavailable`] and changes nothing,
    /// keep-alives included, until a probe finds authentication on again.
    ///
    /// The default implementation answers [`AuthProbe::NotUsed`]: a control
    /// plane without authentication has nothing to probe.
    ///
    /// For a node in [`EtcdAuthMode::None`](crate::EtcdAuthMode::None) the
    /// probe sends one request without credentials: it answers
    /// [`AuthProbe::NotUsed`] when etcd accepts it.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Unavailable`] when the probe got no answer or an
    /// unexpected one: it proves nothing either way, and the node probes
    /// again at the next interval.
    ///
    /// [`ControlPlaneError::Invalid`] for a node in
    /// [`EtcdAuthMode::None`](crate::EtcdAuthMode::None) when etcd has
    /// authentication on: etcd answers a request without credentials with
    /// "user name is empty", so the node can read and write nothing.
    fn probe_auth(&self) -> BoxFuture<'_, ControlPlaneResult<AuthProbe>> {
        Box::pin(std::future::ready(Ok(AuthProbe::NotUsed)))
    }

    // ----- Leases and membership ----------------------------------------

    /// Grants a new lease of time-to-live `ttl`. Its expiry is decided by the
    /// control plane's clock.
    fn grant_lease(&self, ttl: LeaseTtl) -> BoxFuture<'_, ControlPlaneResult<LeaseGrant>>;

    /// Renews `lease` and returns its time-to-live from now.
    ///
    /// The caller computes its local lease deadline from the time it *sent*
    /// this request ([ADR 0026](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0026-ownership-epochs-and-fencing.md)
    /// decision 4).
    ///
    /// # Errors
    ///
    /// [`Conflict::LeaseNotFound`](crate::Conflict::LeaseNotFound) if the
    /// lease expired or was revoked: an expired lease cannot be renewed, and
    /// every claim bound to it is gone.
    fn keep_alive(&self, lease: LeaseId) -> BoxFuture<'_, ControlPlaneResult<LeaseTtl>>;

    /// Revokes `lease`, removing every registration and claim bound to it in
    /// one revision. Revoking a lease that no longer exists succeeds.
    fn revoke_lease(&self, lease: LeaseId) -> BoxFuture<'_, ControlPlaneResult<()>>;

    /// Registers a node, bound to `registration.lease`, or updates the
    /// registration under the same lease.
    ///
    /// # Errors
    ///
    /// - [`ControlPlaneError::Invalid`] if a field is out of bounds;
    /// - [`Conflict::LeaseNotFound`](crate::Conflict::LeaseNotFound) if the
    ///   lease does not exist;
    /// - [`Conflict::NodeRegistered`](crate::Conflict::NodeRegistered) if the
    ///   node is registered under another lease that is still alive.
    fn register_node(
        &self,
        registration: NodeRegistration,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<NodeRegistration>>>;

    /// The registration of `node`, if it is registered.
    fn node(
        &self,
        node: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<NodeRegistration>>>>;

    /// Every registration, in node identifier order.
    fn nodes(&self) -> BoxFuture<'_, ControlPlaneResult<Vec<Versioned<NodeRegistration>>>>;

    /// Every registration, in node identifier order, each with the revision
    /// that created it: the registration's first write since its key last
    /// disappeared (an expired or revoked lease), which later updates
    /// under the same or a new lease keep. A smaller revision is an older
    /// registration. New in 1.8, for the rule of
    /// [ADR 0033](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0033-node-identity-and-certificate-binding.md)
    /// decision 3 that the older of two registrations naming one host
    /// keeps it.
    ///
    /// The default implementation answers [`Self::nodes`] with no creation
    /// revision (`None`), for a control plane that does not know it; a
    /// caller then cannot order the registrations and must not guess.
    fn nodes_with_creation(&self) -> BoxFuture<'_, ControlPlaneResult<Vec<CreatedRegistration>>> {
        Box::pin(async move {
            Ok(self
                .nodes()
                .await?
                .into_iter()
                .map(|registration| (registration, None))
                .collect())
        })
    }

    // ----- Catalog -------------------------------------------------------

    /// Creates a graph's catalog entry, in state
    /// [`Loading`](crate::GraphState::Loading) at epoch 0, together with its
    /// creation entry, the tenant quota check and a capacity
    /// [`Reservation`] on the chosen owner, in one transaction
    /// ([ADR 0030](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0030-graph-creation-in-cluster-mode.md)
    /// decision 1). The reservation lasts until the owner confirms the
    /// creation ([`activate_graph`](Self::activate_graph)) or the entry is
    /// removed ([`remove_graph`](Self::remove_graph)).
    ///
    /// With a creation key, the window rule of 1.4 applies cluster-wide at
    /// `request.now_ms`: entries outside their window are treated as absent
    /// (and removed); the same key with the same digest returns
    /// [`CreateOutcome::Replay`] or [`CreateOutcome::Deleted`].
    ///
    /// # Errors
    ///
    /// - [`ControlPlaneError::Invalid`] if the record is too long;
    /// - [`Conflict::CreationKeyReused`](crate::Conflict::CreationKeyReused)
    ///   for the same key with another digest;
    /// - [`Conflict::CreationWindowFull`](crate::Conflict::CreationWindowFull)
    ///   for a new key when the tenant's window is full;
    /// - [`Conflict::GraphExists`](crate::Conflict::GraphExists) if the
    ///   identifier is catalogued;
    /// - with a `replica_set`:
    ///   [`Conflict::ReplicationUnsupported`](crate::Conflict::ReplicationUnsupported)
    ///   on control-plane layout 1, and
    ///   [`Conflict::NodeNotRegistered`](crate::Conflict::NodeNotRegistered)
    ///   or [`Conflict::NodeDraining`](crate::Conflict::NodeDraining) for a
    ///   replica;
    /// - [`Conflict::TenantQuotaExceeded`](crate::Conflict::TenantQuotaExceeded)
    ///   if the tenant already has `tenant_max_graphs` graphs;
    /// - [`Conflict::NodeNotRegistered`](crate::Conflict::NodeNotRegistered)
    ///   if the owner is not registered;
    /// - [`Conflict::NodeDraining`](crate::Conflict::NodeDraining) if the
    ///   owner is being drained;
    /// - [`Conflict::RevisionMismatch`](crate::Conflict::RevisionMismatch)
    ///   if the owner's registration is no longer at
    ///   `reservation.registration` (its room may have changed: read it
    ///   again);
    /// - [`Conflict::CapacityExceeded`](crate::Conflict::CapacityExceeded)
    ///   if the reservation does not fit in `reservation.room` with the
    ///   reservations the owner holds.
    fn create_graph(&self, request: NewGraph) -> BoxFuture<'_, ControlPlaneResult<CreateOutcome>>;

    /// Marks a graph [`Active`](crate::GraphState::Active): the owner's
    /// confirmation of a creation (ADR 0030 decision 2). The owner's
    /// reservation for the graph ends in the same transaction.
    ///
    /// # Errors
    ///
    /// - [`Conflict::GraphNotFound`](crate::Conflict::GraphNotFound);
    /// - [`Conflict::GraphState`](crate::Conflict::GraphState) unless the
    ///   entry is still `Loading` (a creation deleted meanwhile is never
    ///   finished);
    /// - [`Conflict::NotOwner`](crate::Conflict::NotOwner) or
    ///   [`Conflict::EpochMismatch`](crate::Conflict::EpochMismatch) unless
    ///   the catalog names `owner` at `epoch`;
    /// - [`Conflict::ClaimNotHeld`](crate::Conflict::ClaimNotHeld) unless
    ///   `owner` holds the claim at `epoch`.
    fn activate_graph(
        &self,
        graph: GraphId,
        owner: ClusterNodeId,
        epoch: Epoch,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<CatalogEntry>>>;

    /// Replaces a graph's record (a record update, served by any node).
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] if the record is too long;
    /// [`Conflict::GraphNotFound`](crate::Conflict::GraphNotFound);
    /// [`Conflict::RevisionMismatch`](crate::Conflict::RevisionMismatch) if
    /// the entry is not at `expected`;
    /// [`Conflict::GraphState`](crate::Conflict::GraphState) if it is
    /// `Deleting`.
    fn update_record(
        &self,
        graph: GraphId,
        expected: Revision,
        record: String,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<CatalogEntry>>>;

    /// Marks a graph [`Deleting`](crate::GraphState::Deleting). Marking a
    /// graph already `Deleting` returns it unchanged.
    ///
    /// # Errors
    ///
    /// [`Conflict::GraphNotFound`](crate::Conflict::GraphNotFound);
    /// [`Conflict::RevisionMismatch`](crate::Conflict::RevisionMismatch);
    /// [`Conflict::MigrationOpen`](crate::Conflict::MigrationOpen) while a
    /// migration of the graph is open: a deletion aborts the move first
    /// ([ADR 0027](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0027-owner-routing-and-no-effect-answers.md)
    /// decision 6).
    fn mark_deleting(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<CatalogEntry>>>;

    /// Removes a `Deleting` graph's entry, its terminal migration record,
    /// its transfer token and its owner's reservation, and, if `by` holds
    /// the claim, the claim. The
    /// creation entry stays until it expires, so a retry learns that the
    /// graph was deleted.
    ///
    /// The owner calls it after removing its files. Any node may call it when
    /// no claim exists, which removes a graph whose owner is lost, including
    /// a creation that owner never confirmed
    /// ([ADR 0031](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0031-owner-loss-and-catalog-cleanup.md)
    /// decision 4).
    ///
    /// # Errors
    ///
    /// [`Conflict::GraphNotFound`](crate::Conflict::GraphNotFound);
    /// [`Conflict::RevisionMismatch`](crate::Conflict::RevisionMismatch);
    /// [`Conflict::GraphState`](crate::Conflict::GraphState) unless the entry
    /// is `Deleting`; [`Conflict::ClaimHeld`](crate::Conflict::ClaimHeld) if
    /// another node holds a claim.
    fn remove_graph(
        &self,
        graph: GraphId,
        expected: Revision,
        by: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<()>>;

    /// A graph's catalog entry, if it is catalogued.
    fn graph(
        &self,
        graph: GraphId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<CatalogEntry>>>>;

    /// One page of a tenant's catalog entries, in ascending graph identifier
    /// order, starting after `after`. `limit` is clamped to 1..=1000.
    fn list_graphs(
        &self,
        tenant: TenantId,
        after: Option<GraphId>,
        limit: usize,
    ) -> BoxFuture<'_, ControlPlaneResult<GraphPage>>;

    /// One page of the whole catalog, every tenant's entries, in ascending
    /// graph identifier order, starting after `after`. `limit` is clamped to
    /// 1..=1000. For the cluster administration, which sees every graph.
    fn all_graphs(
        &self,
        after: Option<GraphId>,
        limit: usize,
    ) -> BoxFuture<'_, ControlPlaneResult<GraphPage>>;

    /// The capacity reservations held on `node`, in graph identifier order:
    /// the creations placed on it that it has not confirmed yet, and the
    /// graphs whose pending [`MoveRequest`] names it.
    fn reservations(
        &self,
        node: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<Vec<Reservation>>>;

    // ----- Drains -----------------------------------------------------------

    /// Marks `drain.node` as being drained, or changes the `force` of its
    /// drain (keeping the first request time). From then on the node takes
    /// no new graph: a reservation on it, by a creation or a move request,
    /// fails with [`Conflict::NodeDraining`](crate::Conflict::NodeDraining).
    ///
    /// # Errors
    ///
    /// [`Conflict::NodeNotRegistered`](crate::Conflict::NodeNotRegistered).
    fn mark_drain(&self, drain: Drain) -> BoxFuture<'_, ControlPlaneResult<Versioned<Drain>>>;

    /// The drain of `node`, if it is being drained.
    fn drain(
        &self,
        node: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<Drain>>>>;

    /// Every drain, in node identifier order.
    fn drains(&self) -> BoxFuture<'_, ControlPlaneResult<Vec<Versioned<Drain>>>>;

    /// Ends the drain of `node`, if any: it takes new graphs again.
    fn clear_drain(&self, node: ClusterNodeId) -> BoxFuture<'_, ControlPlaneResult<()>>;

    // ----- Move requests -------------------------------------------------

    /// Records a request to move `request.graph` to `request.destination`,
    /// in state [`Pending`](crate::MoveRequestState::Pending), and reserves
    /// `request.reservation.bytes` and one graph on the destination in the
    /// same transaction, as a creation does. A failed request of the graph
    /// is replaced.
    ///
    /// # Errors
    ///
    /// - [`Conflict::GraphNotFound`](crate::Conflict::GraphNotFound);
    /// - [`Conflict::GraphState`](crate::Conflict::GraphState) unless the
    ///   graph is `Active`;
    /// - [`ControlPlaneError::Invalid`] if the catalog names the destination
    ///   as owner already;
    /// - [`Conflict::MigrationOpen`](crate::Conflict::MigrationOpen) if a
    ///   migration of the graph is open;
    /// - [`Conflict::MoveRequested`](crate::Conflict::MoveRequested) if a
    ///   pending request of the graph exists;
    /// - [`Conflict::NodeNotRegistered`](crate::Conflict::NodeNotRegistered),
    ///   [`Conflict::NodeDraining`](crate::Conflict::NodeDraining),
    ///   [`Conflict::RevisionMismatch`](crate::Conflict::RevisionMismatch) or
    ///   [`Conflict::CapacityExceeded`](crate::Conflict::CapacityExceeded)
    ///   as for the reservation of [`create_graph`](Self::create_graph).
    fn request_move(
        &self,
        request: NewMoveRequest,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MoveRequest>>>;

    /// The move request of a graph, if any.
    fn move_request(
        &self,
        graph: GraphId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<MoveRequest>>>>;

    /// The move requests naming `destination`, in graph identifier order.
    fn move_requests(
        &self,
        destination: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<Vec<Versioned<MoveRequest>>>>;

    /// Marks a pending move request
    /// [`Failed`](crate::MoveRequestState::Failed) with `reason`, and
    /// releases its reservation.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] if `reason` is longer than
    /// [`MAX_MOVE_REASON_BYTES`](crate::MAX_MOVE_REASON_BYTES);
    /// [`Conflict::MoveRequestNotFound`](crate::Conflict::MoveRequestNotFound);
    /// [`Conflict::RevisionMismatch`](crate::Conflict::RevisionMismatch).
    /// A request already failed is returned unchanged.
    fn fail_move(
        &self,
        graph: GraphId,
        expected: Revision,
        reason: String,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MoveRequest>>>;

    /// Removes a move request, pending or failed, and releases its
    /// reservation if it holds one. The destination removes a request once
    /// the graph is there; an operator withdraws one. Removing a request
    /// does not stop a migration its destination already began.
    ///
    /// # Errors
    ///
    /// [`Conflict::MoveRequestNotFound`](crate::Conflict::MoveRequestNotFound);
    /// [`Conflict::RevisionMismatch`](crate::Conflict::RevisionMismatch).
    fn remove_move(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<()>>;

    // ----- Ownership claims ----------------------------------------------

    /// Claims a graph at the next epoch, setting the catalog epoch to it
    /// ([ADR 0026](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0026-ownership-epochs-and-fencing.md)
    /// decision 3). The claim is bound to `request.lease`.
    ///
    /// Before calling it, the node records the epoch it is about to claim in
    /// its data directory; it serves only once that record and the catalog
    /// agree.
    ///
    /// # Errors
    ///
    /// - [`Conflict::GraphNotFound`](crate::Conflict::GraphNotFound);
    /// - [`Conflict::GraphState`](crate::Conflict::GraphState) if the graph
    ///   is `Deleting`;
    /// - [`Conflict::NotOwner`](crate::Conflict::NotOwner) unless the catalog
    ///   names the node as owner;
    /// - [`Conflict::EpochMismatch`](crate::Conflict::EpochMismatch) unless
    ///   the catalog epoch is `request.expected_epoch`;
    /// - [`Conflict::ClaimHeld`](crate::Conflict::ClaimHeld) while any claim
    ///   remains, the node's own included;
    /// - [`Conflict::MigrationInCutover`](crate::Conflict::MigrationInCutover)
    ///   while a migration of the graph is in cutover;
    /// - [`Conflict::NodeNotRegistered`](crate::Conflict::NodeNotRegistered)
    ///   unless the node is registered under `request.lease`;
    /// - [`Conflict::LeaseNotFound`](crate::Conflict::LeaseNotFound) if the
    ///   lease does not exist;
    /// - [`Conflict::EpochExhausted`](crate::Conflict::EpochExhausted).
    fn claim(&self, request: ClaimRequest) -> BoxFuture<'_, ControlPlaneResult<Versioned<Claim>>>;

    /// Adopts a graph whose owner is lost: the same transaction makes the
    /// node the owner and claims the next epoch
    /// ([ADR 0031](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0031-owner-loss-and-catalog-cleanup.md)
    /// decision 2). The checks on the adopted data are the caller's.
    ///
    /// A creation `previous_owner` never confirmed keeps its reservation,
    /// moved to the adopting node.
    ///
    /// # Errors
    ///
    /// As [`claim`](Self::claim), except that the catalog must name
    /// `previous_owner` as owner ([`Conflict::NotOwner`](crate::Conflict::NotOwner)
    /// otherwise).
    fn adopt(
        &self,
        request: ClaimRequest,
        previous_owner: ClusterNodeId,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<Claim>>>;

    /// Changes the replica set of a graph, as its leader
    /// ([ADR 0038](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0038-per-graph-replication-protocol.md)
    /// decision 4). A node joins `replicas` first and the in-sync set in a
    /// later change, once it has a complete copy.
    ///
    /// The caller checks that every registered node can replicate; this
    /// transaction checks only that each new replica is registered and not
    /// being drained.
    ///
    /// # Errors
    ///
    /// - [`Conflict::ReplicationUnsupported`](crate::Conflict::ReplicationUnsupported)
    ///   on layout 1;
    /// - [`ControlPlaneError::Invalid`] if the set breaks a rule of
    ///   [`ReplicaSet::validate`](crate::ReplicaSet::validate), carries
    ///   another epoch, or has a new replica in sync;
    /// - [`Conflict::GraphNotFound`](crate::Conflict::GraphNotFound);
    /// - [`Conflict::GraphState`](crate::Conflict::GraphState) unless the
    ///   graph is `Active`;
    /// - [`Conflict::NotOwner`](crate::Conflict::NotOwner),
    ///   [`Conflict::EpochMismatch`](crate::Conflict::EpochMismatch) or
    ///   [`Conflict::ClaimNotHeld`](crate::Conflict::ClaimNotHeld) unless
    ///   `change.leader` holds the claim at `change.epoch`;
    /// - [`Conflict::RevisionMismatch`](crate::Conflict::RevisionMismatch)
    ///   if the entry is not at `change.expected`;
    /// - [`Conflict::MigrationOpen`](crate::Conflict::MigrationOpen) or
    ///   [`Conflict::MoveRequested`](crate::Conflict::MoveRequested) when
    ///   replication starts during a move of the graph;
    /// - [`Conflict::NodeNotRegistered`](crate::Conflict::NodeNotRegistered)
    ///   or [`Conflict::NodeDraining`](crate::Conflict::NodeDraining) for a
    ///   new replica.
    fn set_replicas(
        &self,
        change: ReplicaSetChange,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<CatalogEntry>>>;

    /// Promotes a replica: the same transaction makes it the owner, claims
    /// the next epoch and leaves it alone in the in-sync set, with the old
    /// leader among the replicas
    /// ([ADR 0042](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0042-promotion-and-fencing.md)
    /// decision 1). On etcd it needs the operator's record that names the
    /// node at this epoch, and with it the consent to lose data.
    ///
    /// Before calling it, the node records the epoch it is about to claim,
    /// as for [`claim`](Self::claim). The claim returned may have a higher
    /// epoch, which the node records before it serves.
    ///
    /// # Errors
    ///
    /// As [`claim`](Self::claim), and:
    ///
    /// - [`Conflict::ReplicationUnsupported`](crate::Conflict::ReplicationUnsupported)
    ///   on layout 1;
    /// - [`Conflict::GraphState`](crate::Conflict::GraphState) unless the
    ///   graph is `Active`;
    /// - [`Conflict::NotAReplica`](crate::Conflict::NotAReplica);
    /// - [`Conflict::NotInSync`](crate::Conflict::NotInSync) if
    ///   acknowledged writes could be lost and
    ///   `request.accept_data_loss` is false;
    /// - [`Conflict::NotOwner`](crate::Conflict::NotOwner) if no operator
    ///   record allows this promotion.
    fn promote(
        &self,
        request: PromotionRequest,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<Claim>>>;

    /// Releases the claim that `owner` holds at `epoch`. The owner stops
    /// serving first.
    ///
    /// # Errors
    ///
    /// [`Conflict::ClaimNotHeld`](crate::Conflict::ClaimNotHeld) unless
    /// `owner` holds the claim at `epoch`.
    fn release(
        &self,
        graph: GraphId,
        owner: ClusterNodeId,
        epoch: Epoch,
    ) -> BoxFuture<'_, ControlPlaneResult<()>>;

    /// The claim of a graph, if one exists.
    fn claim_of(
        &self,
        graph: GraphId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<Claim>>>>;

    // ----- Migrations ------------------------------------------------------

    /// Opens a migration in state [`Copying`](crate::MigrationState::Copying)
    /// at the current catalog epoch, and stores its transfer token. A
    /// terminal record of an earlier migration is replaced.
    ///
    /// # Errors
    ///
    /// - [`ControlPlaneError::Invalid`] if source and destination are the
    ///   same node;
    /// - [`Conflict::GraphNotFound`](crate::Conflict::GraphNotFound);
    /// - [`Conflict::GraphState`](crate::Conflict::GraphState) unless the
    ///   graph is `Active`;
    /// - [`Conflict::NotOwner`](crate::Conflict::NotOwner) unless the catalog
    ///   names the source;
    /// - [`Conflict::ClaimNotHeld`](crate::Conflict::ClaimNotHeld) unless the
    ///   source holds the claim at the catalog epoch;
    /// - [`Conflict::MigrationOpen`](crate::Conflict::MigrationOpen) if a
    ///   migration of the graph is open.
    fn begin_migration(
        &self,
        request: NewMigration,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>>;

    /// Records the final position P and moves the record to
    /// [`Cutover`](crate::MigrationState::Cutover)
    /// ([ADR 0028](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md)
    /// decision 3). The source calls it after it stopped admitting writes and
    /// the admitted ones finished.
    ///
    /// # Errors
    ///
    /// [`Conflict::MigrationNotFound`](crate::Conflict::MigrationNotFound);
    /// [`Conflict::RevisionMismatch`](crate::Conflict::RevisionMismatch);
    /// [`Conflict::MigrationState`](crate::Conflict::MigrationState) unless
    /// the record is `Copying`; [`Conflict::GraphNotFound`](crate::Conflict::GraphNotFound)
    /// or [`Conflict::EpochMismatch`](crate::Conflict::EpochMismatch) unless
    /// the catalog still names the source at the record's epoch (a new owner
    /// always has a new epoch).
    fn enter_cutover(
        &self,
        graph: GraphId,
        expected: Revision,
        position: CutoverPosition,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>>;

    /// Commits a migration: sets the catalog owner to the destination (the
    /// epoch is unchanged; the destination claims the next one once the
    /// source released its claim) and the record to
    /// [`Committed`](crate::MigrationState::Committed)
    /// (ADR 0028 decision 4). A record already committed is returned
    /// unchanged, so a retry after [`ControlPlaneError::OutcomeUnknown`]
    /// learns the outcome.
    ///
    /// Commit and [`abort_migration`](Self::abort_migration) exclude each
    /// other: both are guarded on the record's revision, so only the first
    /// to apply succeeds.
    ///
    /// # Errors
    ///
    /// [`Conflict::MigrationNotFound`](crate::Conflict::MigrationNotFound);
    /// [`Conflict::MigrationAborted`](crate::Conflict::MigrationAborted);
    /// [`Conflict::RevisionMismatch`](crate::Conflict::RevisionMismatch);
    /// [`Conflict::MigrationState`](crate::Conflict::MigrationState) unless
    /// the record is in cutover with P; [`Conflict::GraphNotFound`](crate::Conflict::GraphNotFound)
    /// or [`Conflict::EpochMismatch`](crate::Conflict::EpochMismatch) unless
    /// the catalog still names the source at the record's epoch (a new owner
    /// always has a new epoch).
    fn commit_migration(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>>;

    /// Aborts a migration: sets the record to
    /// [`Aborted`](crate::MigrationState::Aborted). Any node may call it once
    /// the cutover bound has passed, and either party before the cutover. A
    /// record already aborted is returned unchanged.
    ///
    /// # Errors
    ///
    /// [`Conflict::MigrationNotFound`](crate::Conflict::MigrationNotFound);
    /// [`Conflict::MigrationCommitted`](crate::Conflict::MigrationCommitted);
    /// [`Conflict::RevisionMismatch`](crate::Conflict::RevisionMismatch).
    fn abort_migration(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>>;

    /// Removes a terminal migration record and its transfer token.
    ///
    /// # Errors
    ///
    /// [`Conflict::MigrationNotFound`](crate::Conflict::MigrationNotFound);
    /// [`Conflict::RevisionMismatch`](crate::Conflict::RevisionMismatch);
    /// [`Conflict::MigrationOpen`](crate::Conflict::MigrationOpen) if the
    /// record is not terminal.
    fn clear_migration(
        &self,
        graph: GraphId,
        expected: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<()>>;

    /// The migration record of a graph, if any.
    fn migration(
        &self,
        graph: GraphId,
    ) -> BoxFuture<'_, ControlPlaneResult<Option<Versioned<MigrationRecord>>>>;

    /// Checks a transfer request against the control plane
    /// ([ADR 0029](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md)
    /// decision 2): an open migration of `request.graph` at `request.epoch`
    /// to `request.destination`, whose token is `request.token`. The record
    /// and the token are read at one revision.
    ///
    /// # Errors
    ///
    /// [`Conflict::TransferRefused`](crate::Conflict::TransferRefused) if
    /// anything differs.
    fn verify_transfer(
        &self,
        request: TransferRequest,
    ) -> BoxFuture<'_, ControlPlaneResult<Versioned<MigrationRecord>>>;

    /// Signs `statement` with this node's signing key, for the source to
    /// write the step (control-plane layout 2,
    /// [ADR 0052](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0052-signed-transfer-steps-on-layout-2.md)).
    /// The statement's destination must be this node; the plane
    /// adds the layout identifier it reads from the store.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] on
    /// a plane that does not sign steps (layout 1, the in-memory plane), on
    /// a node without a signing key, or for a statement whose destination is
    /// another node; the store's error if the layout record cannot be read.
    fn sign_transfer_step(
        &self,
        statement: crate::TransferStepStatement,
    ) -> BoxFuture<'_, ControlPlaneResult<crate::TransferStepSignature>> {
        drop(statement);
        Box::pin(async {
            Err(crate::ControlPlaneError::Invalid(
                "signed transfer steps need control-plane layout 2".to_owned(),
            ))
        })
    }

    /// Checks that `signature` is the destination's signature of
    /// `statement`, made with a key whose record at
    /// `admin/keys/<destination>/<kid>` is active, under this cluster's
    /// layout identifier (layout 2, ADR 0052). Both records are read from
    /// the store; a store that cannot be read is an error, never an
    /// acceptance.
    ///
    /// # Errors
    ///
    /// [`Conflict::TransferRefused`](crate::Conflict::TransferRefused) if the
    /// key is unknown, not the destination's, retired or revoked, or the
    /// signature does not verify;
    /// [`ControlPlaneError::Unavailable`]
    /// if the store cannot be read;
    /// [`ControlPlaneError::Invalid`] on a
    /// plane that does not verify steps, or for a statement whose source is
    /// another node.
    fn verify_transfer_step(
        &self,
        statement: crate::TransferStepStatement,
        signature: crate::TransferStepSignature,
    ) -> BoxFuture<'_, ControlPlaneResult<()>> {
        drop((statement, signature));
        Box::pin(async {
            Err(crate::ControlPlaneError::Invalid(
                "signed transfer steps need control-plane layout 2".to_owned(),
            ))
        })
    }

    // ----- Watches -----------------------------------------------------------

    /// Watches the changes in `scope` made after revision `after`, in
    /// revision order.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Compacted`] if revisions after `after` were
    /// compacted: read the current state and watch from its revision.
    fn watch(
        &self,
        scope: WatchScope,
        after: Revision,
    ) -> BoxFuture<'_, ControlPlaneResult<Box<dyn Watcher>>>;
}

/// A stream of [`WatchEvent`]s from [`ControlPlane::watch`].
pub trait Watcher: Send + fmt::Debug {
    /// The next event, waiting until one exists.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Unavailable`] when the watch is broken; the
    /// caller watches again from the last revision it received.
    /// [`ControlPlaneError::Compacted`] as for [`ControlPlane::watch`].
    fn next(&mut self) -> BoxFuture<'_, ControlPlaneResult<WatchEvent>>;
}
