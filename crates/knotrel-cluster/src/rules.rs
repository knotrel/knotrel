//! The preconditions and effects of every write transaction, shared by the
//! implementations.
//!
//! Each rule reads a consistent [`View`] of the values the transaction
//! depends on and returns either a [`Conflict`] or a [`Plan`]: the writes to
//! apply atomically and how to build the result from the revision they get.
//! The in-memory implementation applies a plan under its lock; the etcd
//! implementation reads the same values at one revision, then applies the
//! plan in a transaction that compares the modification revision of every
//! value it read, and starts again if one changed. So a rule's checks hold at
//! the revision its writes are applied at, which is the [`ControlPlane`]
//! contract, and both implementations check exactly the same preconditions.
//!
//! [`ControlPlane`]: crate::ControlPlane

use std::collections::BTreeSet;

use crate::error::{Conflict, ControlPlaneError};
use crate::ids::{ClusterNodeId, Epoch, GraphId, LeaseId, Revision, TenantId};
use crate::model::{
    CatalogEntry, Claim, ClaimRequest, CreateOutcome, CreationEntry, CutoverPosition, Drain,
    GraphState, MAX_CREATION_ENTRIES_PER_TENANT, MAX_MOVE_REASON_BYTES, MAX_RECORD_BYTES,
    MAX_RESERVATIONS_PER_NODE, MigrationRecord, MigrationState, MoveRequest, MoveRequestState,
    NewGraph, NewMigration, NewMoveRequest, NodeRegistration, PromotionRequest, ReplicaSet,
    ReplicaSetChange, Reservation, TransferRequest, Versioned,
};
use crate::plane::ControlPlaneResult;
use crate::token::TransferToken;

/// The per-tenant values kept by the control plane: the number of
/// catalogued graphs and the creation entries.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct TenantState {
    /// Catalogued graphs of the tenant, in any state.
    pub(crate) graphs: u64,
    /// Creation entries; expired ones may remain until the next creation.
    pub(crate) creations: Vec<CreationEntry>,
}

/// Read access to the values a rule depends on, all at one revision.
pub(crate) trait View {
    fn entry(&self, graph: &GraphId) -> Option<&Versioned<CatalogEntry>>;
    fn claim(&self, graph: &GraphId) -> Option<&Versioned<Claim>>;
    fn migration(&self, graph: &GraphId) -> Option<&Versioned<MigrationRecord>>;
    fn token(&self, graph: &GraphId) -> Option<&TransferToken>;
    fn node(&self, node: &ClusterNodeId) -> Option<&Versioned<NodeRegistration>>;
    fn tenant(&self, tenant: &TenantId) -> Option<&TenantState>;
    /// The reservations held on `node`, in graph identifier order; empty
    /// when it holds none.
    fn reservations(&self, node: &ClusterNodeId) -> &[Reservation];
    fn move_request(&self, graph: &GraphId) -> Option<&Versioned<MoveRequest>>;
    fn drain(&self, node: &ClusterNodeId) -> Option<&Versioned<Drain>>;
    fn lease_alive(&self, lease: LeaseId) -> bool;
    /// Whether the adoption this view prepares rests on an operator record
    /// written after the previous holder's exclusion was complete, which
    /// its transaction compares (ADR 0051). Only a layout-2 adoption says
    /// so; every other view, layout 1 included, keeps the default.
    fn holder_excluded(&self) -> bool {
        false
    }
    /// A gate mutant: whether an adoption ignores a remaining claim (tests
    /// only).
    #[cfg(test)]
    fn claim_ignored(&self) -> bool {
        false
    }
}

/// One write of a plan.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Write {
    PutEntry(CatalogEntry),
    DeleteEntry(GraphId),
    /// A claim, bound to its lease.
    PutClaim(Claim),
    DeleteClaim(GraphId),
    /// A migration record, with its token when the migration is new.
    PutMigration(MigrationRecord, Option<TransferToken>),
    /// A migration record and its token.
    DeleteMigration(GraphId),
    PutTenant(TenantId, TenantState),
    /// A registration, bound to its lease.
    PutNode(NodeRegistration),
    /// The reservations held on a node, in graph identifier order; an empty
    /// list removes the value.
    PutReservations(ClusterNodeId, Vec<Reservation>),
    PutMove(MoveRequest),
    DeleteMove(GraphId),
    PutDrain(Drain),
    DeleteDrain(ClusterNodeId),
}

/// The writes of a transaction and how to build its result.
pub(crate) struct Plan<T> {
    pub(crate) writes: Vec<Write>,
    finish: Box<dyn FnOnce(Revision) -> T + Send>,
}

impl<T> Plan<T> {
    /// A plan that writes nothing and returns `value`.
    fn unchanged(value: T) -> Self
    where
        T: Send + 'static,
    {
        Self {
            writes: Vec::new(),
            finish: Box::new(move |_| value),
        }
    }

    fn apply(writes: Vec<Write>, finish: impl FnOnce(Revision) -> T + Send + 'static) -> Self {
        Self {
            writes,
            finish: Box::new(finish),
        }
    }

    /// A plan of exactly `writes`, returning `value`: for tests that check
    /// how the layout-2 adapter refuses writes no rule produces.
    #[cfg(test)]
    pub(crate) fn raw(writes: Vec<Write>, value: T) -> Self
    where
        T: Send + 'static,
    {
        Self::apply(writes, move |_| value)
    }

    /// The result, given the revision the writes were applied at (unused
    /// when there are none).
    pub(crate) fn finish(self, revision: Revision) -> T {
        (self.finish)(revision)
    }
}

fn conflict<T>(conflict: Conflict) -> ControlPlaneResult<T> {
    Err(ControlPlaneError::Conflict(conflict))
}

fn check_revision(current: Revision, expected: Revision) -> ControlPlaneResult<()> {
    if current == expected {
        Ok(())
    } else {
        conflict(Conflict::RevisionMismatch {
            current: Some(current),
        })
    }
}

pub(crate) fn check_record(record: &str) -> ControlPlaneResult<()> {
    if record.len() > MAX_RECORD_BYTES {
        return Err(ControlPlaneError::Invalid(
            "graph record is too long".to_owned(),
        ));
    }
    Ok(())
}

fn entry<'a>(
    view: &'a impl View,
    graph: &GraphId,
) -> ControlPlaneResult<&'a Versioned<CatalogEntry>> {
    view.entry(graph)
        .ok_or(ControlPlaneError::Conflict(Conflict::GraphNotFound))
}

fn open_migration<'a>(
    view: &'a impl View,
    graph: &GraphId,
) -> Option<&'a Versioned<MigrationRecord>> {
    view.migration(graph)
        .filter(|record| !record.value.state.is_terminal())
}

fn holds_claim(view: &impl View, graph: &GraphId, owner: &ClusterNodeId, epoch: Epoch) -> bool {
    view.claim(graph)
        .is_some_and(|claim| claim.value.owner == *owner && claim.value.epoch == epoch)
}

/// The reservation `node` holds for `graph`, if any.
fn held_reservation<'a>(
    view: &'a impl View,
    node: &ClusterNodeId,
    graph: &GraphId,
) -> Option<&'a Reservation> {
    view.reservations(node)
        .iter()
        .find(|reservation| reservation.graph == *graph)
}

/// The write that takes `graph`'s reservation off `node`, if it holds one.
fn release_reservation(view: &impl View, node: &ClusterNodeId, graph: &GraphId) -> Option<Write> {
    held_reservation(view, node, graph)?;
    let kept = view
        .reservations(node)
        .iter()
        .filter(|reservation| reservation.graph != *graph)
        .cloned()
        .collect();
    Some(Write::PutReservations(node.clone(), kept))
}

/// `held` with `reservation` inserted in graph identifier order.
fn with_reservation(held: &[Reservation], reservation: Reservation) -> Vec<Reservation> {
    let mut reservations = held.to_vec();
    let at = reservations.partition_point(|held| held.graph < reservation.graph);
    reservations.insert(at, reservation);
    reservations
}

/// The reservations of `node` with `reservation` added, if the node is not
/// being drained, the room the creation read is still the owner's and the
/// reservation fits in it.
fn reserve(
    view: &impl View,
    node: &ClusterNodeId,
    request: &crate::model::ReservationRequest,
    reservation: Reservation,
) -> ControlPlaneResult<Vec<Reservation>> {
    let Some(registration) = view.node(node) else {
        return conflict(Conflict::NodeNotRegistered);
    };
    if view.drain(node).is_some() {
        return conflict(Conflict::NodeDraining);
    }
    if registration.revision != request.registration {
        return conflict(Conflict::RevisionMismatch {
            current: Some(registration.revision),
        });
    }
    let held = view.reservations(node);
    let count = held.len() as u64;
    let bytes = held.iter().fold(reservation.bytes, |sum, held| {
        sum.saturating_add(held.bytes)
    });
    if held.len() >= MAX_RESERVATIONS_PER_NODE || !request.room.fits(count + 1, bytes) {
        return conflict(Conflict::CapacityExceeded {
            reservations: count,
        });
    }
    Ok(with_reservation(held, reservation))
}

fn versioned<T>(value: T) -> impl FnOnce(Revision) -> Versioned<T> {
    move |revision| Versioned { value, revision }
}

// ----- Membership ---------------------------------------------------------------

pub(crate) fn register_node(
    view: &impl View,
    registration: NodeRegistration,
) -> ControlPlaneResult<Plan<Versioned<NodeRegistration>>> {
    registration.validate()?;
    if !view.lease_alive(registration.lease) {
        return conflict(Conflict::LeaseNotFound {
            lease: registration.lease,
        });
    }
    if let Some(existing) = view.node(&registration.node)
        && existing.value.lease != registration.lease
    {
        return conflict(Conflict::NodeRegistered {
            lease: existing.value.lease,
        });
    }
    Ok(Plan::apply(
        vec![Write::PutNode(registration.clone())],
        versioned(registration),
    ))
}

pub(crate) fn mark_drain(
    view: &impl View,
    drain: Drain,
) -> ControlPlaneResult<Plan<Versioned<Drain>>> {
    if view.node(&drain.node).is_none() {
        return conflict(Conflict::NodeNotRegistered);
    }
    // Marked again, a drain keeps its first request time.
    let mut value = drain;
    if let Some(existing) = view.drain(&value.node) {
        value.requested_at_ms = existing.value.requested_at_ms;
    }
    Ok(Plan::apply(
        vec![Write::PutDrain(value.clone())],
        versioned(value),
    ))
}

pub(crate) fn clear_drain(view: &impl View, node: &ClusterNodeId) -> ControlPlaneResult<Plan<()>> {
    Ok(match view.drain(node) {
        Some(_) => Plan::apply(vec![Write::DeleteDrain(node.clone())], |_| ()),
        None => Plan::unchanged(()),
    })
}

// ----- Catalog ----------------------------------------------------------------

/// The graph a live creation entry of `request`'s key names, if any: the
/// one value besides the new graph and the tenant that
/// [`create_graph`] reads.
pub(crate) fn replayed_graph(tenant: Option<&TenantState>, request: &NewGraph) -> Option<GraphId> {
    let creation = request.creation.as_ref()?;
    tenant?
        .creations
        .iter()
        .find(|entry| entry.key == creation.key && entry.is_live(request.now_ms))
        .map(|entry| entry.graph.clone())
}

pub(crate) fn create_graph(
    view: &impl View,
    request: NewGraph,
) -> ControlPlaneResult<Plan<CreateOutcome>> {
    check_record(&request.record)?;
    let now = request.now_ms;
    let mut tenant = view.tenant(&request.tenant).cloned().unwrap_or_default();
    if let Some(creation) = &request.creation {
        let existing = tenant
            .creations
            .iter()
            .find(|entry| entry.key == creation.key && entry.is_live(now));
        if let Some(existing) = existing {
            let graph = existing.graph.clone();
            if existing.digest != creation.digest {
                return conflict(Conflict::CreationKeyReused { graph });
            }
            return Ok(Plan::unchanged(match view.entry(&graph) {
                Some(entry) if entry.value.state != GraphState::Deleting => {
                    CreateOutcome::Replay(entry.clone())
                }
                _ => CreateOutcome::Deleted { graph },
            }));
        }
        let live = tenant
            .creations
            .iter()
            .filter(|entry| entry.is_live(now))
            .count();
        if live >= MAX_CREATION_ENTRIES_PER_TENANT {
            return conflict(Conflict::CreationWindowFull);
        }
    }
    if view.entry(&request.graph).is_some() {
        return conflict(Conflict::GraphExists);
    }
    if let Some(limit) = request.tenant_max_graphs
        && tenant.graphs >= limit
    {
        return conflict(Conflict::TenantQuotaExceeded { limit });
    }
    if let Some(set) = &request.replica_set {
        set.validate(&request.owner)?;
        if set.epoch != Epoch::ZERO {
            return Err(ControlPlaneError::Invalid(
                "a new graph's replica set is at epoch zero".to_owned(),
            ));
        }
        check_new_replicas(view, set, None)?;
    }
    let reservations = reserve(
        view,
        &request.owner,
        &request.reservation,
        Reservation {
            graph: request.graph.clone(),
            tenant: request.tenant.clone(),
            bytes: request.reservation.bytes,
            created_at_ms: now,
        },
    )?;
    tenant.graphs += 1;
    tenant.creations.retain(|entry| entry.is_live(now));
    if let Some(creation) = request.creation {
        tenant.creations.push(CreationEntry {
            tenant: request.tenant.clone(),
            key: creation.key,
            digest: creation.digest,
            graph: request.graph.clone(),
            created_at_ms: now,
        });
    }
    let entry = CatalogEntry {
        graph: request.graph,
        tenant: request.tenant.clone(),
        record: request.record,
        owner: request.owner.clone(),
        epoch: Epoch::ZERO,
        state: GraphState::Loading,
        created_at_ms: now,
        replica_set: request.replica_set,
    };
    Ok(Plan::apply(
        vec![
            Write::PutTenant(request.tenant, tenant),
            Write::PutEntry(entry.clone()),
            Write::PutReservations(request.owner, reservations),
        ],
        move |revision| {
            CreateOutcome::Created(Versioned {
                value: entry,
                revision,
            })
        },
    ))
}

pub(crate) fn activate_graph(
    view: &impl View,
    graph: &GraphId,
    owner: &ClusterNodeId,
    epoch: Epoch,
) -> ControlPlaneResult<Plan<Versioned<CatalogEntry>>> {
    let entry = entry(view, graph)?;
    if entry.value.state != GraphState::Loading {
        return conflict(Conflict::GraphState {
            state: entry.value.state,
        });
    }
    if entry.value.owner != *owner {
        return conflict(Conflict::NotOwner {
            owner: entry.value.owner.clone(),
        });
    }
    if entry.value.epoch != epoch {
        return conflict(Conflict::EpochMismatch {
            current: entry.value.epoch,
        });
    }
    if !holds_claim(view, graph, owner, epoch) {
        return conflict(Conflict::ClaimNotHeld);
    }
    let mut value = entry.value.clone();
    value.state = GraphState::Active;
    let mut writes = vec![Write::PutEntry(value.clone())];
    writes.extend(release_reservation(view, owner, graph));
    Ok(Plan::apply(writes, versioned(value)))
}

pub(crate) fn update_record(
    view: &impl View,
    graph: &GraphId,
    expected: Revision,
    record: String,
) -> ControlPlaneResult<Plan<Versioned<CatalogEntry>>> {
    check_record(&record)?;
    let entry = entry(view, graph)?;
    check_revision(entry.revision, expected)?;
    if entry.value.state == GraphState::Deleting {
        return conflict(Conflict::GraphState {
            state: GraphState::Deleting,
        });
    }
    let mut value = entry.value.clone();
    value.record = record;
    Ok(Plan::apply(
        vec![Write::PutEntry(value.clone())],
        versioned(value),
    ))
}

pub(crate) fn mark_deleting(
    view: &impl View,
    graph: &GraphId,
    expected: Revision,
) -> ControlPlaneResult<Plan<Versioned<CatalogEntry>>> {
    let entry = entry(view, graph)?;
    if entry.value.state == GraphState::Deleting {
        return Ok(Plan::unchanged(entry.clone()));
    }
    check_revision(entry.revision, expected)?;
    if open_migration(view, graph).is_some() {
        return conflict(Conflict::MigrationOpen);
    }
    let mut value = entry.value.clone();
    value.state = GraphState::Deleting;
    Ok(Plan::apply(
        vec![Write::PutEntry(value.clone())],
        versioned(value),
    ))
}

pub(crate) fn remove_graph(
    view: &impl View,
    graph: &GraphId,
    expected: Revision,
    by: &ClusterNodeId,
) -> ControlPlaneResult<Plan<()>> {
    let entry = entry(view, graph)?;
    check_revision(entry.revision, expected)?;
    if entry.value.state != GraphState::Deleting {
        return conflict(Conflict::GraphState {
            state: entry.value.state,
        });
    }
    if let Some(claim) = view.claim(graph)
        && claim.value.owner != *by
    {
        return conflict(Conflict::ClaimHeld {
            owner: claim.value.owner.clone(),
            epoch: claim.value.epoch,
        });
    }
    let mut writes = Vec::new();
    if view.claim(graph).is_some() {
        writes.push(Write::DeleteClaim(graph.clone()));
    }
    if view.migration(graph).is_some() {
        writes.push(Write::DeleteMigration(graph.clone()));
    }
    writes.push(Write::DeleteEntry(graph.clone()));
    writes.extend(release_reservation(view, &entry.value.owner, graph));
    if let Some(request) = view.move_request(graph) {
        writes.push(Write::DeleteMove(graph.clone()));
        if request.value.destination != entry.value.owner {
            writes.extend(release_reservation(view, &request.value.destination, graph));
        }
    }
    let tenant = entry.value.tenant.clone();
    let mut state = view.tenant(&tenant).cloned().unwrap_or_default();
    state.graphs = state.graphs.saturating_sub(1);
    writes.push(Write::PutTenant(tenant, state));
    Ok(Plan::apply(writes, |_| ()))
}

// ----- Move requests ------------------------------------------------------------

fn move_request<'a>(
    view: &'a impl View,
    graph: &GraphId,
) -> ControlPlaneResult<&'a Versioned<MoveRequest>> {
    view.move_request(graph)
        .ok_or(ControlPlaneError::Conflict(Conflict::MoveRequestNotFound))
}

/// The write that releases what a pending `request` holds on its
/// destination, if anything.
fn release_move(view: &impl View, request: &MoveRequest) -> Option<Write> {
    if request.state != MoveRequestState::Pending {
        return None;
    }
    release_reservation(view, &request.destination, &request.graph)
}

pub(crate) fn request_move(
    view: &impl View,
    request: NewMoveRequest,
) -> ControlPlaneResult<Plan<Versioned<MoveRequest>>> {
    let entry = entry(view, &request.graph)?;
    if entry.value.state != GraphState::Active {
        return conflict(Conflict::GraphState {
            state: entry.value.state,
        });
    }
    if entry.value.owner == request.destination {
        return Err(ControlPlaneError::Invalid(
            "the graph is on the destination already".to_owned(),
        ));
    }
    check_switchover(&entry.value, &request.destination)?;
    if open_migration(view, &request.graph).is_some() {
        return conflict(Conflict::MigrationOpen);
    }
    if let Some(existing) = view.move_request(&request.graph)
        && existing.value.state == MoveRequestState::Pending
    {
        return conflict(Conflict::MoveRequested {
            destination: existing.value.destination.clone(),
        });
    }
    let reservations = reserve(
        view,
        &request.destination,
        &request.reservation,
        Reservation {
            graph: request.graph.clone(),
            tenant: entry.value.tenant.clone(),
            bytes: request.reservation.bytes,
            created_at_ms: request.now_ms,
        },
    )?;
    let value = MoveRequest {
        graph: request.graph,
        source: entry.value.owner.clone(),
        destination: request.destination.clone(),
        requested_at_ms: request.now_ms,
        state: MoveRequestState::Pending,
    };
    Ok(Plan::apply(
        vec![
            Write::PutReservations(request.destination, reservations),
            Write::PutMove(value.clone()),
        ],
        versioned(value),
    ))
}

pub(crate) fn fail_move(
    view: &impl View,
    graph: &GraphId,
    expected: Revision,
    reason: String,
) -> ControlPlaneResult<Plan<Versioned<MoveRequest>>> {
    if reason.len() > MAX_MOVE_REASON_BYTES {
        return Err(ControlPlaneError::Invalid(format!(
            "a failure reason is at most {MAX_MOVE_REASON_BYTES} bytes"
        )));
    }
    let request = move_request(view, graph)?;
    if request.value.state != MoveRequestState::Pending {
        return Ok(Plan::unchanged(request.clone()));
    }
    check_revision(request.revision, expected)?;
    let mut writes = Vec::from_iter(release_move(view, &request.value));
    let mut value = request.value.clone();
    value.state = MoveRequestState::Failed { reason };
    writes.push(Write::PutMove(value.clone()));
    Ok(Plan::apply(writes, versioned(value)))
}

pub(crate) fn remove_move(
    view: &impl View,
    graph: &GraphId,
    expected: Revision,
) -> ControlPlaneResult<Plan<()>> {
    let request = move_request(view, graph)?;
    check_revision(request.revision, expected)?;
    let mut writes = Vec::from_iter(release_move(view, &request.value));
    writes.push(Write::DeleteMove(graph.clone()));
    Ok(Plan::apply(writes, |_| ()))
}

// ----- Claims -------------------------------------------------------------------

/// [`ControlPlane::claim`](crate::ControlPlane::claim), or
/// [`ControlPlane::adopt`](crate::ControlPlane::adopt) when
/// `previous_owner` is given.
pub(crate) fn claim(
    view: &impl View,
    request: ClaimRequest,
    previous_owner: Option<&ClusterNodeId>,
) -> ControlPlaneResult<Plan<Versioned<Claim>>> {
    let entry = entry(view, &request.graph)?;
    if entry.value.state == GraphState::Deleting {
        return conflict(Conflict::GraphState {
            state: GraphState::Deleting,
        });
    }
    let expected_owner = previous_owner.unwrap_or(&request.node);
    if entry.value.owner != *expected_owner {
        return conflict(Conflict::NotOwner {
            owner: entry.value.owner.clone(),
        });
    }
    if entry.value.epoch != request.expected_epoch {
        return conflict(Conflict::EpochMismatch {
            current: entry.value.epoch,
        });
    }
    #[cfg(test)]
    let claim_ignored = previous_owner.is_some() && view.claim_ignored();
    #[cfg(not(test))]
    let claim_ignored = false;
    if let Some(claim) = view.claim(&request.graph).filter(|_| !claim_ignored) {
        return conflict(Conflict::ClaimHeld {
            owner: claim.value.owner.clone(),
            epoch: claim.value.epoch,
        });
    }
    // ADR 0051: an adoption over the previous holder's own open cutover
    // goes ahead once that holder's exclusion is complete. It can no longer
    // commit, and the adoption's transaction compares its record.
    let abandoned = |record: &Versioned<MigrationRecord>| {
        view.holder_excluded() && previous_owner.is_some_and(|owner| *owner == record.value.source)
    };
    if open_migration(view, &request.graph).is_some_and(|record| {
        matches!(record.value.state, MigrationState::Cutover { .. }) && !abandoned(record)
    }) {
        return conflict(Conflict::MigrationInCutover);
    }
    if !view.lease_alive(request.lease) {
        return conflict(Conflict::LeaseNotFound {
            lease: request.lease,
        });
    }
    if !view
        .node(&request.node)
        .is_some_and(|registration| registration.value.lease == request.lease)
    {
        return conflict(Conflict::NodeNotRegistered);
    }
    let Some(epoch) = entry.value.epoch.next() else {
        return conflict(Conflict::EpochExhausted);
    };
    let mut value = entry.value.clone();
    value.owner = request.node.clone();
    value.epoch = epoch;
    // An owner that claims its graph again keeps the in-sync set: every
    // member still has every committed record. An adopter is trusted only
    // for its own copy, so the replicas join again; the lost owner is not
    // one of them.
    if previous_owner.is_some()
        && let Some(set) = &mut value.replica_set
    {
        set.replicas.remove(&request.node);
        set.leaving.remove(&request.node);
        set.in_sync = BTreeSet::from([request.node.clone()]);
        set.epoch = epoch;
    }
    let mut writes = Vec::new();
    // An adopted creation that its lost owner never confirmed keeps its
    // reservation, now on the adopting node.
    if let Some(previous) = previous_owner.filter(|previous| **previous != request.node)
        && let Some(reservation) = held_reservation(view, previous, &request.graph)
    {
        writes.extend(release_reservation(view, previous, &request.graph));
        writes.push(Write::PutReservations(
            request.node.clone(),
            with_reservation(view.reservations(&request.node), reservation.clone()),
        ));
    }
    let claim = Claim {
        graph: request.graph,
        owner: request.node,
        epoch,
        lease: request.lease,
    };
    writes.push(Write::PutEntry(value));
    writes.push(Write::PutClaim(claim.clone()));
    Ok(Plan::apply(writes, versioned(claim)))
}

// ----- Replica sets -------------------------------------------------------------

/// The replicas of `set` that `old` does not have may be added: each is a
/// registered node that is not being drained, and not in sync yet.
fn check_new_replicas(
    view: &impl View,
    set: &ReplicaSet,
    old: Option<&ReplicaSet>,
) -> ControlPlaneResult<()> {
    let is_new = |node: &ClusterNodeId| old.is_none_or(|old| !old.replicas.contains(node));
    for node in set.replicas.iter().filter(|node| is_new(node)) {
        // ADR 0056 decision 4: a new replica has no complete copy yet.
        if set.in_sync.contains(node) {
            return Err(ControlPlaneError::Invalid(
                "a new replica is not in sync yet".to_owned(),
            ));
        }
        if view.node(node).is_none() {
            return conflict(Conflict::NodeNotRegistered);
        }
        if view.drain(node).is_some() {
            return conflict(Conflict::NodeDraining);
        }
    }
    Ok(())
}

pub(crate) fn set_replicas(
    view: &impl View,
    change: ReplicaSetChange,
) -> ControlPlaneResult<Plan<Versioned<CatalogEntry>>> {
    if let Some(set) = &change.set {
        set.validate(&change.leader)?;
        if set.epoch != change.epoch {
            return Err(ControlPlaneError::Invalid(
                "a replica set carries its leader's epoch".to_owned(),
            ));
        }
    }
    let entry = entry(view, &change.graph)?;
    // A graph created with replicas is led, and its replicas join, also
    // before its creation is confirmed.
    let created_replicated =
        entry.value.state == GraphState::Loading && entry.value.replica_set.is_some();
    if entry.value.state != GraphState::Active && !created_replicated {
        return conflict(Conflict::GraphState {
            state: entry.value.state,
        });
    }
    if entry.value.owner != change.leader {
        return conflict(Conflict::NotOwner {
            owner: entry.value.owner.clone(),
        });
    }
    if entry.value.epoch != change.epoch {
        return conflict(Conflict::EpochMismatch {
            current: entry.value.epoch,
        });
    }
    if !holds_claim(view, &change.graph, &change.leader, change.epoch) {
        return conflict(Conflict::ClaimNotHeld);
    }
    check_revision(entry.revision, change.expected)?;
    let old = entry.value.replica_set.as_ref();
    // During a switchover only the in-sync set changes: its destination stays
    // a replica.
    let same_replicas = |old: &ReplicaSet| {
        let new = change.set.as_ref();
        new.is_some_and(|new| new.replicas == old.replicas)
    };
    if old.is_some_and(|old| !same_replicas(old)) && open_migration(view, &change.graph).is_some() {
        return conflict(Conflict::MigrationOpen);
    }
    if let Some(set) = &change.set {
        if old.is_none() {
            if open_migration(view, &change.graph).is_some() {
                return conflict(Conflict::MigrationOpen);
            }
            if let Some(request) = view
                .move_request(&change.graph)
                .filter(|request| request.value.state == MoveRequestState::Pending)
            {
                return conflict(Conflict::MoveRequested {
                    destination: request.value.destination.clone(),
                });
            }
        }
        check_new_replicas(view, set, old)?;
    }
    let mut value = entry.value.clone();
    value.replica_set = change.set;
    Ok(Plan::apply(
        vec![Write::PutEntry(value.clone())],
        versioned(value),
    ))
}

/// Whether `node` may be promoted from `epoch` (ADR 0042 decisions 1 and 2),
/// for the operator tool, which writes the promotion's record, and for the
/// candidate's own transaction. Returns the entry and its replica set.
pub(crate) fn check_promotion<'a>(
    view: &'a impl View,
    graph: &GraphId,
    node: &ClusterNodeId,
    epoch: Epoch,
    accept_data_loss: bool,
) -> ControlPlaneResult<(&'a Versioned<CatalogEntry>, &'a ReplicaSet)> {
    let entry = entry(view, graph)?;
    if entry.value.state != GraphState::Active {
        return conflict(Conflict::GraphState {
            state: entry.value.state,
        });
    }
    if entry.value.epoch != epoch {
        return conflict(Conflict::EpochMismatch {
            current: entry.value.epoch,
        });
    }
    let Some(set) = entry
        .value
        .replica_set
        .as_ref()
        .filter(|set| set.replicas.contains(node))
    else {
        return conflict(Conflict::NotAReplica);
    };
    if !accept_data_loss && !set.has_every_acknowledged_write(node) {
        return conflict(Conflict::NotInSync);
    }
    if let Some(claim) = view.claim(graph) {
        return conflict(Conflict::ClaimHeld {
            owner: claim.value.owner.clone(),
            epoch: claim.value.epoch,
        });
    }
    if open_migration(view, graph)
        .is_some_and(|record| matches!(record.value.state, MigrationState::Cutover { .. }))
    {
        return conflict(Conflict::MigrationInCutover);
    }
    if view.node(node).is_none() {
        return conflict(Conflict::NodeNotRegistered);
    }
    Ok((entry, set))
}

pub(crate) fn promote(
    view: &impl View,
    request: PromotionRequest,
) -> ControlPlaneResult<Plan<Versioned<Claim>>> {
    let PromotionRequest {
        claim: request,
        accept_data_loss,
    } = request;
    let (entry, set) = check_promotion(
        view,
        &request.graph,
        &request.node,
        request.expected_epoch,
        accept_data_loss,
    )?;
    if !view.lease_alive(request.lease) {
        return conflict(Conflict::LeaseNotFound {
            lease: request.lease,
        });
    }
    if !view
        .node(&request.node)
        .is_some_and(|registration| registration.value.lease == request.lease)
    {
        return conflict(Conflict::NodeNotRegistered);
    }
    let Some(epoch) = entry.value.epoch.next() else {
        return conflict(Conflict::EpochExhausted);
    };
    let mut set = set.clone();
    set.lead(&request.node, &entry.value.owner);
    set.epoch = epoch;
    let mut value = entry.value.clone();
    value.owner = request.node.clone();
    value.epoch = epoch;
    value.replica_set = Some(set);
    let claim = Claim {
        graph: request.graph,
        owner: request.node,
        epoch,
        lease: request.lease,
    };
    Ok(Plan::apply(
        vec![Write::PutEntry(value), Write::PutClaim(claim.clone())],
        versioned(claim),
    ))
}

pub(crate) fn release(
    view: &impl View,
    graph: &GraphId,
    owner: &ClusterNodeId,
    epoch: Epoch,
) -> ControlPlaneResult<Plan<()>> {
    if !holds_claim(view, graph, owner, epoch) {
        return conflict(Conflict::ClaimNotHeld);
    }
    Ok(Plan::apply(vec![Write::DeleteClaim(graph.clone())], |_| ()))
}

// ----- Migrations ---------------------------------------------------------------

fn migration_record<'a>(
    view: &'a impl View,
    graph: &GraphId,
) -> ControlPlaneResult<&'a Versioned<MigrationRecord>> {
    view.migration(graph)
        .ok_or(ControlPlaneError::Conflict(Conflict::MigrationNotFound))
}

/// The catalog still names the record's source at the record's epoch.
fn check_source_current(view: &impl View, record: &MigrationRecord) -> ControlPlaneResult<()> {
    // Every change of owner takes a new epoch, so a changed owner always
    // shows as a changed epoch.
    let entry = entry(view, &record.graph)?;
    if entry.value.epoch != record.epoch || entry.value.owner != record.source {
        return conflict(Conflict::EpochMismatch {
            current: entry.value.epoch,
        });
    }
    Ok(())
}

/// A replicated graph moves by a switchover to a replica that is in sync
/// (ADR 0042 decision 4), not by a copy to any node.
fn check_switchover(entry: &CatalogEntry, destination: &ClusterNodeId) -> ControlPlaneResult<()> {
    match &entry.replica_set {
        Some(set) if !set.replicas.contains(destination) => conflict(Conflict::GraphReplicated),
        Some(set) if !set.in_sync.contains(destination) => conflict(Conflict::NotInSync),
        _ => Ok(()),
    }
}

pub(crate) fn begin_migration(
    view: &impl View,
    request: NewMigration,
) -> ControlPlaneResult<Plan<Versioned<MigrationRecord>>> {
    if request.source == request.destination {
        return Err(ControlPlaneError::Invalid(
            "a migration needs two different nodes".to_owned(),
        ));
    }
    let entry = entry(view, &request.graph)?;
    if entry.value.state != GraphState::Active {
        return conflict(Conflict::GraphState {
            state: entry.value.state,
        });
    }
    if entry.value.owner != request.source {
        return conflict(Conflict::NotOwner {
            owner: entry.value.owner.clone(),
        });
    }
    check_switchover(&entry.value, &request.destination)?;
    let epoch = entry.value.epoch;
    if !holds_claim(view, &request.graph, &request.source, epoch) {
        return conflict(Conflict::ClaimNotHeld);
    }
    if open_migration(view, &request.graph).is_some() {
        return conflict(Conflict::MigrationOpen);
    }
    let record = MigrationRecord {
        graph: request.graph,
        source: request.source,
        destination: request.destination,
        epoch,
        state: MigrationState::Copying,
    };
    Ok(Plan::apply(
        vec![Write::PutMigration(record.clone(), Some(request.token))],
        versioned(record),
    ))
}

pub(crate) fn enter_cutover(
    view: &impl View,
    graph: &GraphId,
    expected: Revision,
    position: CutoverPosition,
) -> ControlPlaneResult<Plan<Versioned<MigrationRecord>>> {
    let record = migration_record(view, graph)?;
    check_revision(record.revision, expected)?;
    if record.value.state != MigrationState::Copying {
        return conflict(Conflict::MigrationState {
            state: record.value.state,
        });
    }
    let mut value = record.value.clone();
    check_source_current(view, &value)?;
    if !holds_claim(view, graph, &value.source, value.epoch) {
        return conflict(Conflict::ClaimNotHeld);
    }
    value.state = MigrationState::Cutover { position };
    Ok(Plan::apply(
        vec![Write::PutMigration(value.clone(), None)],
        versioned(value),
    ))
}

pub(crate) fn commit_migration(
    view: &impl View,
    graph: &GraphId,
    expected: Revision,
) -> ControlPlaneResult<Plan<Versioned<MigrationRecord>>> {
    let record = migration_record(view, graph)?;
    match record.value.state {
        MigrationState::Committed { .. } => return Ok(Plan::unchanged(record.clone())),
        MigrationState::Aborted => return conflict(Conflict::MigrationAborted),
        MigrationState::Copying | MigrationState::Cutover { .. } => {}
    }
    check_revision(record.revision, expected)?;
    let MigrationState::Cutover { position } = record.value.state else {
        return conflict(Conflict::MigrationState {
            state: record.value.state,
        });
    };
    let mut value = record.value.clone();
    check_source_current(view, &value)?;
    let mut entry = entry(view, graph)?.value.clone();
    check_switchover(&entry, &value.destination)?;
    // The replica that takes over trusts its own copy only; the others, and
    // the source, join again, as after a promotion.
    if let Some(set) = &mut entry.replica_set {
        set.lead(&value.destination, &value.source);
    }
    entry.owner = value.destination.clone();
    value.state = MigrationState::Committed { position };
    Ok(Plan::apply(
        vec![
            Write::PutEntry(entry),
            Write::PutMigration(value.clone(), None),
        ],
        versioned(value),
    ))
}

pub(crate) fn abort_migration(
    view: &impl View,
    graph: &GraphId,
    expected: Revision,
) -> ControlPlaneResult<Plan<Versioned<MigrationRecord>>> {
    let record = migration_record(view, graph)?;
    match record.value.state {
        MigrationState::Aborted => return Ok(Plan::unchanged(record.clone())),
        MigrationState::Committed { .. } => return conflict(Conflict::MigrationCommitted),
        MigrationState::Copying | MigrationState::Cutover { .. } => {}
    }
    check_revision(record.revision, expected)?;
    let mut value = record.value.clone();
    value.state = MigrationState::Aborted;
    Ok(Plan::apply(
        vec![Write::PutMigration(value.clone(), None)],
        versioned(value),
    ))
}

pub(crate) fn clear_migration(
    view: &impl View,
    graph: &GraphId,
    expected: Revision,
) -> ControlPlaneResult<Plan<()>> {
    let record = migration_record(view, graph)?;
    check_revision(record.revision, expected)?;
    if !record.value.state.is_terminal() {
        return conflict(Conflict::MigrationOpen);
    }
    Ok(Plan::apply(
        vec![Write::DeleteMigration(graph.clone())],
        |_| (),
    ))
}

pub(crate) fn verify_transfer(
    view: &impl View,
    request: &TransferRequest,
) -> ControlPlaneResult<Versioned<MigrationRecord>> {
    let (Some(record), Some(token)) = (view.migration(&request.graph), view.token(&request.graph))
    else {
        return conflict(Conflict::TransferRefused);
    };
    // Evaluate the token check whatever the other fields say.
    let token_matches = token.matches(&request.token);
    let value = &record.value;
    if token_matches
        && !value.state.is_terminal()
        && value.epoch == request.epoch
        && value.destination == request.destination
    {
        Ok(record.clone())
    } else {
        conflict(Conflict::TransferRefused)
    }
}
