//! Each transition of the control plane as one transaction by its
//! designated layout-2 writer (ADR 0037 decision 3, as amended by ADR 0045
//! decisions 1, 5, 6 and 7).
//!
//! # How a transition is built
//!
//! A rule of `rules.rs` reads a [`LogicalView`] over a tracked [`Reader`]
//! and returns a [`Plan`] of logical writes. [`prepare`] translates those
//! writes into key operations under the writer's own prefix, and compares
//! every key the reader read: the optimistic scheme of the etcd
//! implementation. [`submit`] applies the result later, so a simulator can
//! interleave other actors between the read and the transaction; the
//! in-memory control plane applies it at once.
//!
//! # Who writes what
//!
//! | Logical write | Layout-2 write | Writer |
//! | --- | --- | --- |
//! | new catalog entry | creation mark and record (received 0), after comparing that no record or mark of the graph exists anywhere | the owner |
//! | entry changed by its holder | the holder's record | the holder |
//! | owner changed at the same epoch (commit) | the source's record turns into a handing record with a signed receipt | the source |
//! | owner changed at the next epoch, after a handing record | the destination's record (received e + 1, the receipt copied), after verifying the receipt | the destination |
//! | owner changed at the next epoch, adoption | an operator record, then the adopter's record (received e + 1) | operator, then adopter |
//! | replica set changed | the holder's record | the holder |
//! | owner changed at the next epoch, promotion | an operator record, then the promoted replica's record (received e + 1) | operator, then replica |
//! | entry deleted | the holder's record turns into a tombstone | the holder |
//! | claim | the claimer's claim key, bound to its lease | the claimer |
//! | migration | the source's migration key | the source |
//! | move request | the holder's move key; a failure or removal is the destination's reply | holder or destination |
//! | tenant state | the writer's counter (capped by the records it holds) and its creation entries | the writer |
//! | reservations | the writer's own creation reservations; a move's reservation is derived from the request | the writer |
//! | registration, drain | the node's own key | the node |
//!
//! A plan that needs a write the writer may not make under ADR 0037 is a
//! *role gap*: [`prepare`] refuses it with [`ControlPlaneError::Invalid`]
//! naming the gap, instead of writing outside the writer's prefix. The gate
//! document lists the gaps the server's call sites hit.
//!
//! # Complexity
//!
//! Preparing reads `O(N)` keys per graph for N node namespaces, and clones
//! the store once to compute the writer's tenant counter (`O(K)` in the
//! keys): test infrastructure, not tuned.

use std::collections::{BTreeMap, BTreeSet};

use crate::error::{Conflict, ControlPlaneError};
use crate::ids::{ClusterNodeId, Epoch, GraphId, Revision, TenantId};
use crate::model::{
    CatalogEntry, Claim, Drain, MigrationRecord, MigrationState, MoveRequest, MoveRequestState,
    NodeRegistration, Reservation,
};
use crate::plane::ControlPlaneResult;
use crate::rules::{self, Plan, TenantState, Write};
use crate::token::TransferToken;

use super::kv::{Cmp, Kv, Op, Principal, Txn, TxnError};
use super::reader::{Current, Justification, LogicalView, Reader};
use super::values::{
    KeyState, Keyring, Kid, LAYOUT_KEY, MigrationVal, MoveVal, OperatorKind, OperatorRecord,
    Payload, Phase, Receipt, Record, Reply, Signer, TenantVal, Value, claim_key, drain_key,
    graph_key, mark_key, migration_key, move_key, node_key, operator_record_key, reply_key,
    reservations_key, signing_key_key, tenant_key,
};

/// A deliberate protocol mutation, for checking that the gate catches it.
#[cfg(test)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mutation {
    /// Mutation 3: no transaction compares what it read.
    NoCompares,
    /// Mutation 4: the destination's claim compares only its own keys, not
    /// the records it read in other namespaces.
    ClaimWithoutRecordCompares,
    /// The rule ADR 0047 decision 6 replaced: an operator assignment takes
    /// the logical epoch plus one, even below a stored record whose
    /// justification a revocation removed.
    AssignmentAtLogicalEpoch,
    /// ADR 0051 without its condition: every adoption may ignore the
    /// previous holder's open cutover, whether or not its exclusion is
    /// complete.
    CutoverWithoutExclusion,
    /// ADR 0051 without its compares: the adopter's transaction compares
    /// only its own keys, not the previous holder's records or the
    /// operator record (the operator's own transaction keeps its compares,
    /// ADR 0047 decision 2).
    AdoptionWithoutCompares,
    /// Both of the above at once: an adoption over any open cutover, with
    /// transactions that compare only the adopter's own keys.
    CutoverWithoutExclusionOrCompares,
    /// The claim condition broken too: an adoption also ignores the
    /// previous holder's remaining claim, with no exclusion and no compares.
    AdoptionWithoutClaim,
    /// [`Self::AdoptionWithoutClaim`] with the exclusion put back.
    AdoptionWithoutClaimWithExclusion,
    /// [`Self::AdoptionWithoutClaim`] with the compares put back.
    AdoptionWithoutClaimWithCompares,
}

#[cfg(test)]
impl Mutation {
    /// Whether an adoption may ignore the open cutover of a holder whose
    /// exclusion is not complete.
    pub(crate) fn ignores_exclusion(self) -> bool {
        matches!(
            self,
            Self::CutoverWithoutExclusion
                | Self::CutoverWithoutExclusionOrCompares
                | Self::AdoptionWithoutClaim
                | Self::AdoptionWithoutClaimWithCompares
        )
    }

    /// Whether an adoption's transactions compare only the adopter's keys.
    fn drops_adoption_compares(self) -> bool {
        matches!(
            self,
            Self::AdoptionWithoutCompares
                | Self::CutoverWithoutExclusionOrCompares
                | Self::AdoptionWithoutClaim
                | Self::AdoptionWithoutClaimWithExclusion
        )
    }

    /// Whether an adoption ignores the previous holder's claim.
    pub(crate) fn ignores_claim(self) -> bool {
        matches!(
            self,
            Self::AdoptionWithoutClaim
                | Self::AdoptionWithoutClaimWithExclusion
                | Self::AdoptionWithoutClaimWithCompares
        )
    }
}

/// The layout-2 store with its signing keys.
#[derive(Clone, Debug)]
pub(crate) struct Plane {
    pub(crate) kv: Kv,
    pub(crate) ring: Keyring,
    signers: BTreeMap<ClusterNodeId, Signer>,
    generations: BTreeMap<ClusterNodeId, u64>,
    pub(crate) layout_id: u64,
    #[cfg(test)]
    pub(crate) mutation: Option<Mutation>,
}

impl Plane {
    /// An empty store whose layout record names `layout_id`.
    pub(crate) fn new(layout_id: u64) -> Self {
        let mut kv = Kv::default();
        kv.seed(
            LAYOUT_KEY.to_owned(),
            Value::Layout {
                version: 2,
                id: layout_id,
            },
        );
        Self {
            kv,
            ring: Keyring::default(),
            signers: BTreeMap::new(),
            generations: BTreeMap::new(),
            layout_id,
            #[cfg(test)]
            mutation: None,
        }
    }

    /// Provisions `node` as the operator does before it starts (ADR 0035,
    /// ADR 0045 decision 3): its etcd user and write role, and an active
    /// signing key. Provisioning is outside the revision sequence of the
    /// cluster's own transactions. Does nothing for a provisioned node.
    pub(crate) fn provision(&mut self, node: &ClusterNodeId) {
        if self.signers.contains_key(node) {
            return;
        }
        self.kv.add_user(node.clone());
        let signer = self.ring.generate(node, 1);
        self.kv.seed(
            signing_key_key(node, &signer.kid),
            Value::Key(KeyState::Active),
        );
        self.generations.insert(node.clone(), 1);
        self.signers.insert(node.clone(), signer);
    }

    /// The plane of one node's etcd snapshot: `kv` (a partial snapshot,
    /// see [`Kv::partial`]), the public keys it read, and the node's own
    /// signer, if it has one. The etcd implementation runs [`prepare`] on
    /// it and translates the transactions; nothing is applied to it.
    pub(crate) fn for_snapshot(
        kv: Kv,
        ring: Keyring,
        signer: Option<Signer>,
        layout_id: u64,
    ) -> Self {
        let signers: BTreeMap<ClusterNodeId, Signer> = signer
            .into_iter()
            .map(|signer| (signer.node.clone(), signer))
            .collect();
        Self {
            kv,
            ring,
            generations: signers.keys().map(|node| (node.clone(), 1)).collect(),
            signers,
            layout_id,
            #[cfg(test)]
            mutation: None,
        }
    }

    /// The key `node` signs with.
    pub(crate) fn signer(&self, node: &ClusterNodeId) -> Option<&Signer> {
        self.signers.get(node)
    }

    /// A new key for `node`, which the operator registers as active; the
    /// node signs with it from then on (rotation step 1 and 2). Returns the
    /// previous signer.
    #[cfg(test)]
    pub(crate) fn new_key(&mut self, node: &ClusterNodeId) -> Option<Signer> {
        let generation = self.generations.get(node).copied().unwrap_or(0) + 1;
        let signer = self.ring.generate(node, generation);
        self.kv.seed(
            signing_key_key(node, &signer.kid),
            Value::Key(KeyState::Active),
        );
        self.generations.insert(node.clone(), generation);
        self.signers.insert(node.clone(), signer)
    }

    /// A tracked reader of the current state.
    pub(crate) fn reader(&self) -> Reader<'_> {
        Reader::new(&self.kv, &self.ring)
    }
}

/// What a transition needs from the logical view besides the rule: the
/// graphs, tenants and nodes the rule may read.
#[derive(Clone, Debug, Default)]
pub(crate) struct Scope {
    pub(crate) graphs: Vec<GraphId>,
    pub(crate) tenants: Vec<TenantId>,
    pub(crate) nodes: Vec<ClusterNodeId>,
}

/// A transition ready to submit: transactions to apply in order, and how to
/// build the result from the last one's revision.
pub(crate) struct Prepared<T> {
    pub(crate) txns: Vec<Txn>,
    pub(crate) finish: Box<dyn FnOnce(Revision) -> T + Send>,
}

/// How a role gap or a refused receipt is reported.
fn gap(what: &str) -> ControlPlaneError {
    ControlPlaneError::Invalid(format!("layout 2 role gap: {what}"))
}

fn conflict(conflict: Conflict) -> ControlPlaneError {
    ControlPlaneError::Conflict(conflict)
}

/// The error a refused transaction reports.
pub(crate) fn txn_error(error: TxnError) -> ControlPlaneError {
    match error {
        TxnError::PermissionDenied(key) => gap(&format!("permission denied on {key}")),
        TxnError::CompareFailed => conflict(Conflict::RevisionMismatch { current: None }),
        TxnError::LeaseNotFound(lease) => conflict(Conflict::LeaseNotFound { lease }),
        TxnError::TooManyOps(_) => ControlPlaneError::Unavailable(
            "etcdserver: too many operations in txn request".to_owned(),
        ),
        TxnError::DuplicateKey(key) => {
            ControlPlaneError::Invalid(format!("duplicate key in transaction: {key}"))
        }
    }
}

/// The logical writes of a plan, by kind.
#[derive(Default)]
struct Writes {
    entries: BTreeMap<GraphId, Option<CatalogEntry>>,
    claims: BTreeMap<GraphId, Option<Claim>>,
    migrations: BTreeMap<GraphId, Option<(MigrationRecord, Option<TransferToken>)>>,
    tenants: BTreeMap<TenantId, TenantState>,
    nodes: Vec<NodeRegistration>,
    reservations: BTreeMap<ClusterNodeId, Vec<Reservation>>,
    moves: BTreeMap<GraphId, Option<MoveRequest>>,
    drains: BTreeMap<ClusterNodeId, Option<Drain>>,
}

impl Writes {
    fn new(writes: &[Write]) -> Self {
        let mut out = Self::default();
        for write in writes.iter().cloned() {
            match write {
                Write::PutEntry(entry) => {
                    out.entries.insert(entry.graph.clone(), Some(entry));
                }
                Write::DeleteEntry(graph) => {
                    out.entries.insert(graph, None);
                }
                Write::PutClaim(claim) => {
                    out.claims.insert(claim.graph.clone(), Some(claim));
                }
                Write::DeleteClaim(graph) => {
                    out.claims.insert(graph, None);
                }
                Write::PutMigration(record, token) => {
                    out.migrations
                        .insert(record.graph.clone(), Some((record, token)));
                }
                Write::DeleteMigration(graph) => {
                    out.migrations.insert(graph, None);
                }
                Write::PutTenant(tenant, state) => {
                    out.tenants.insert(tenant, state);
                }
                Write::PutNode(registration) => out.nodes.push(registration),
                Write::PutReservations(node, list) => {
                    out.reservations.insert(node, list);
                }
                Write::PutMove(request) => {
                    out.moves.insert(request.graph.clone(), Some(request));
                }
                Write::DeleteMove(graph) => {
                    out.moves.insert(graph, None);
                }
                Write::PutDrain(drain) => {
                    out.drains.insert(drain.node.clone(), Some(drain));
                }
                Write::DeleteDrain(node) => {
                    out.drains.insert(node, None);
                }
            }
        }
        out
    }
}

/// The key operations of one transition, by key.
#[derive(Default)]
struct Ops {
    main: BTreeMap<String, Op>,
    /// Keys to delete in a transaction of their own before the main one,
    /// so that a new value gets a new create revision (a move ID or a
    /// request ID).
    fresh: BTreeSet<String>,
    /// An operator record to write before the main transaction.
    operator: Option<(String, OperatorRecord)>,
}

impl Ops {
    fn put(&mut self, key: String, value: Value) {
        self.main.insert(
            key.clone(),
            Op::Put {
                key,
                value,
                lease: None,
            },
        );
    }

    fn put_leased(&mut self, key: String, value: Value, lease: crate::ids::LeaseId) {
        self.main.insert(
            key.clone(),
            Op::Put {
                key,
                value,
                lease: Some(lease),
            },
        );
    }

    fn delete(&mut self, key: String) {
        self.main.insert(key.clone(), Op::Delete { key });
    }
}

/// How a transition treats an adoption ([`ControlPlane::adopt`](crate::ControlPlane::adopt)).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Adoption {
    /// Not an adoption.
    No,
    /// The operator record and the adopter's record, as two transactions
    /// of one transition: the in-memory control plane and the model.
    Combined,
    /// [`Self::Combined`], once the operator has completed the previous
    /// holder's exclusion (gate section 9.1): the adoption may ignore that
    /// holder's open cutover (ADR 0051).
    #[cfg(test)]
    CombinedAfterExclusion,
    /// The adopter's side only, after the operator tool wrote the record
    /// (etcd, where only root writes `admin/`): the record (g, e) must
    /// already name the writer at e, and the adopter's transaction
    /// compares it (ADR 0047 decision 2, "the candidate"). The operator
    /// tool writes an adoption record only once the previous holder's
    /// exclusion is complete, so the record proves it (ADR 0051).
    CandidateOnly,
    /// A promotion (ADR 0042 decision 6), as [`Self::Combined`].
    Promoted { accept_data_loss: bool },
    /// A promotion, as [`Self::CandidateOnly`]. The record proves the
    /// operator's request, and its consent to lose data, but not an
    /// exclusion.
    PromotedCandidate { accept_data_loss: bool },
}

impl Adoption {
    /// The kind of the operator record that allows the transition, and
    /// whether it must accept data loss.
    fn operator(self) -> (OperatorKind, bool) {
        match self {
            Self::Promoted { accept_data_loss } | Self::PromotedCandidate { accept_data_loss } => {
                (OperatorKind::Promotion, accept_data_loss)
            }
            _ => (OperatorKind::Adoption, false),
        }
    }

    /// Whether the operator tool wrote the record already.
    fn is_candidate(self) -> bool {
        matches!(self, Self::CandidateOnly | Self::PromotedCandidate { .. })
    }
}

/// Reads the rule's view and translates its plan into transactions by
/// `writer`; `adoption` marks [`ControlPlane::adopt`](crate::ControlPlane::adopt)
/// and [`ControlPlane::promote`](crate::ControlPlane::promote).
///
/// `writer` must be provisioned ([`Plane::provision`]).
pub(crate) fn prepare<T: Send + 'static>(
    plane: &Plane,
    writer: &ClusterNodeId,
    adoption: Adoption,
    scope: &Scope,
    rule: impl FnOnce(&LogicalView<'_, '_>) -> ControlPlaneResult<Plan<T>>,
) -> ControlPlaneResult<Prepared<T>> {
    prepare_with(plane, writer, adoption, scope, rule).0
}

/// [`prepare`] for an adoption, saying whether the operator has completed
/// the previous holder's exclusion ([`Adoption::CombinedAfterExclusion`]).
#[cfg(test)]
pub(crate) fn prepare_adoption<T: Send + 'static>(
    plane: &Plane,
    writer: &ClusterNodeId,
    excluded: bool,
    scope: &Scope,
    rule: impl FnOnce(&LogicalView<'_, '_>) -> ControlPlaneResult<Plan<T>>,
) -> ControlPlaneResult<Prepared<T>> {
    let adoption = if excluded {
        Adoption::CombinedAfterExclusion
    } else {
        Adoption::Combined
    };
    prepare_with(plane, writer, adoption, scope, rule).0
}

/// [`prepare`], with the adoption mode spelled out, also returning what
/// the rule asked about outside `scope` (empty when the scope was enough).
pub(crate) fn prepare_with<T: Send + 'static>(
    plane: &Plane,
    writer: &ClusterNodeId,
    adoption: Adoption,
    scope: &Scope,
    rule: impl FnOnce(&LogicalView<'_, '_>) -> ControlPlaneResult<Plan<T>>,
) -> (ControlPlaneResult<Prepared<T>>, super::reader::OutOfScope) {
    let reader = plane.reader();
    let mut nodes = scope.nodes.clone();
    nodes.push(writer.clone());
    let excluded = adoption == Adoption::CandidateOnly;
    #[cfg(test)]
    let excluded = excluded
        || adoption == Adoption::CombinedAfterExclusion
        || (adoption != Adoption::No && plane.mutation.is_some_and(Mutation::ignores_exclusion));
    let view = LogicalView::new(&reader, &scope.graphs, &scope.tenants, &nodes).excluding(excluded);
    #[cfg(test)]
    let view = {
        let mut view = view;
        view.claim_ignored =
            adoption != Adoption::No && plane.mutation.is_some_and(Mutation::ignores_claim);
        view
    };
    let result = rule(&view);
    let out_of_scope = view.out_of_scope();
    drop(view);
    (
        result.and_then(|plan| translate(plane, &reader, writer, adoption, plan)),
        out_of_scope,
    )
}

/// The second half of [`prepare_with`]: the plan's writes as transactions.
fn translate<T: Send + 'static>(
    plane: &Plane,
    reader: &Reader<'_>,
    writer: &ClusterNodeId,
    adoption: Adoption,
    plan: Plan<T>,
) -> ControlPlaneResult<Prepared<T>> {
    let adopt = adoption != Adoption::No;
    if plan.writes.is_empty() {
        return Ok(Prepared {
            txns: Vec::new(),
            finish: Box::new(move |revision| plan.finish(revision)),
        });
    }
    let writes = Writes::new(&plan.writes);
    let mut ops = Ops::default();
    let mut tenant_of_take_over: Option<TenantId> = None;
    let mut tombstoned = BTreeSet::new();
    let mut claims = writes.claims.clone();

    // ----- Records ------------------------------------------------------
    for (g, entry) in &writes.entries {
        let current = reader.current(g);
        match (current, entry) {
            (Current::Absent, Some(entry)) => {
                if entry.owner != *writer || entry.epoch != Epoch::ZERO {
                    return Err(gap("a new catalog entry not created by its owner"));
                }
                // ADR 0045 decision 6: no record, mark or tombstone of the
                // graph in any namespace.
                for x in reader.kv.users() {
                    if reader.get(&graph_key(x, g)).is_some()
                        || reader.get(&mark_key(x, g)).is_some()
                    {
                        return Err(conflict(Conflict::GraphExists));
                    }
                }
                ops.put(mark_key(writer, g), Value::Mark);
                ops.put(
                    graph_key(writer, g),
                    Value::Record(Box::new(Record {
                        graph: g.clone(),
                        tenant: entry.tenant.clone(),
                        record: entry.record.clone(),
                        created_at_ms: entry.created_at_ms,
                        state: entry.state,
                        epoch: Epoch::ZERO,
                        received: Epoch::ZERO,
                        receipt: None,
                        phase: Phase::Holding,
                        replica_set: entry.replica_set.clone(),
                    })),
                );
            }
            (Current::Contested, _) => return Err(gap("a write to a contested graph")),
            (Current::Absent, None) => return Err(conflict(Conflict::GraphNotFound)),
            (
                Current::Holder {
                    node: h, record, ..
                },
                Some(entry),
            ) => {
                let logical_epoch = match &record.phase {
                    Phase::Handed { at, .. } => *at,
                    _ => record.epoch,
                };
                if adopt && entry.owner == *writer && logical_epoch.next() == Some(entry.epoch) {
                    // Adoption: an operator record names the adopter at the
                    // logical epoch; the adopter writes its record.
                    // A promotion is the same, with a record of its kind.
                    let (kind, accept_data_loss) = adoption.operator();
                    let key = operator_record_key(&plane.ring, kind, g, logical_epoch);
                    // The target key is compared too: a concurrent operator
                    // write at this epoch fails the transaction.
                    let existing = reader.get(&key);
                    operator_assignable(reader, g, logical_epoch, writer).map_err(gap)?;
                    if adoption.is_candidate() {
                        // The operator tool wrote the record; it must name
                        // this node at the logical epoch. Not removed from
                        // the compares below, so a rival record written
                        // meanwhile fails the transaction.
                        let named = matches!(
                            existing.map(|entry| &entry.value),
                            Some(Value::Operator(operator))
                                if operator.kind == kind
                                    && operator.node == *writer
                                    && operator.epoch == logical_epoch
                                    && (operator.accept_data_loss || !accept_data_loss)
                        );
                        if !named {
                            let owner = match &record.phase {
                                Phase::Handed { to, .. } => to.clone(),
                                _ => h.clone(),
                            };
                            return Err(conflict(Conflict::NotOwner { owner }));
                        }
                    } else {
                        ops.operator = Some((
                            key,
                            OperatorRecord {
                                kind,
                                node: writer.clone(),
                                epoch: logical_epoch,
                                accept_data_loss,
                            },
                        ));
                    }
                    let epoch = assignment_epoch(plane, reader, g, logical_epoch)?;
                    let mut mine = carried(&record, entry);
                    mine.epoch = epoch;
                    mine.received = entry.epoch;
                    mine.receipt = None;
                    // The adopter holds the graph, even when the lost owner
                    // was a destination that never took over.
                    mine.phase = Phase::Holding;
                    if let Some(set) = &mut mine.replica_set {
                        set.epoch = epoch;
                    }
                    ops.put(graph_key(writer, g), Value::Record(Box::new(mine)));
                    if let Some(Some(claim)) = claims.get_mut(g) {
                        claim.epoch = epoch;
                    }
                    tenant_of_take_over = Some(record.tenant.clone());
                    continue;
                }
                match &record.phase {
                    Phase::Tombstone => return Err(conflict(Conflict::GraphNotFound)),
                    Phase::Holding if entry.owner == h => {
                        if *writer != h {
                            return Err(gap("a change to a graph's record by another node"));
                        }
                        let mut mine = carried(&record, entry);
                        mine.epoch = entry.epoch;
                        ops.put(graph_key(writer, g), Value::Record(Box::new(mine)));
                    }
                    Phase::Holding if entry.epoch == record.epoch => {
                        // Commit: the source hands the graph over.
                        if *writer != h {
                            return Err(gap("a commit not written by the source"));
                        }
                        let Some(Some((migration, None))) = writes.migrations.get(g) else {
                            return Err(gap("a change of owner without a migration"));
                        };
                        let MigrationState::Committed { position } = migration.state else {
                            return Err(gap("a change of owner without a commit"));
                        };
                        let Some(shown) = reader.migration(g) else {
                            return Err(conflict(Conflict::MigrationNotFound));
                        };
                        let signer = plane
                            .signer(writer)
                            .ok_or_else(|| gap("a source without a signing key"))?;
                        let mut mine = carried(&record, entry);
                        mine.phase = Phase::Holding;
                        let payload = Payload {
                            layout_id: plane.layout_id,
                            layout_version: 2,
                            graph: g.clone(),
                            tenant: record.tenant.clone(),
                            source: writer.clone(),
                            destination: entry.owner.clone(),
                            handed_epoch: record.epoch,
                            source_received: record.received,
                            move_id: shown.move_id,
                            position,
                            record_digest: mine.body_digest(),
                            kid: signer.kid.clone(),
                        };
                        mine.phase = Phase::Handed {
                            to: entry.owner.clone(),
                            at: record.epoch,
                            position,
                            receipt: signer.sign(payload),
                        };
                        ops.put(graph_key(writer, g), Value::Record(Box::new(mine)));
                    }
                    Phase::Handed { to, at, .. }
                        if entry.owner == *to && entry.epoch == *at && *writer == h =>
                    {
                        // Between commit and claim the handing record is
                        // still current: its node may change what the
                        // receipt does not bind (the state), not the record.
                        if entry.record != record.record {
                            return Err(gap("a record change between commit and claim"));
                        }
                        ops.put(
                            graph_key(writer, g),
                            Value::Record(Box::new(carried(&record, entry))),
                        );
                    }
                    Phase::Handed {
                        to, at, receipt, ..
                    } if entry.owner == *to && *writer == *to && at.next() == Some(entry.epoch) => {
                        // The destination's claim (ADR 0045 decision 5).
                        let payload = &receipt.payload;
                        let shown = reader.migration(g);
                        let genuine = payload.graph == *g
                            && payload.tenant == record.tenant
                            && payload.source == h
                            && payload.destination == *writer
                            && payload.handed_epoch == *at
                            && payload.source_received == record.received
                            && payload.record_digest == record.body_digest()
                            && shown.as_ref().is_some_and(|shown| {
                                shown.move_id == payload.move_id
                                    && shown.record.value.destination == *writer
                            })
                            && reader.key_state(receipt) == Some(KeyState::Active)
                            && reader.receipt_valid(receipt);
                        if !genuine {
                            return Err(conflict(Conflict::NotOwner { owner: h }));
                        }
                        if reader.get(&claim_key(writer, g)).is_some() {
                            return Err(conflict(Conflict::ClaimHeld {
                                owner: writer.clone(),
                                epoch: *at,
                            }));
                        }
                        // max(e, the highest epoch observed) + 1.
                        let epoch = epoch_above_every_record(reader, g, *at)?;
                        let mut mine = carried(&record, entry);
                        mine.epoch = epoch;
                        mine.received = entry.epoch;
                        mine.receipt = Some(receipt.clone());
                        mine.phase = Phase::Holding;
                        ops.put(graph_key(writer, g), Value::Record(Box::new(mine)));
                        if let Some(Some(claim)) = claims.get_mut(g) {
                            claim.epoch = epoch;
                        }
                        tenant_of_take_over = Some(record.tenant.clone());
                    }
                    Phase::Holding | Phase::Handed { .. } => {
                        return Err(gap("a change to a graph between commit and claim"));
                    }
                }
            }
            (
                Current::Holder {
                    node: h, record, ..
                },
                None,
            ) => {
                if *writer != h || record.phase == Phase::Tombstone {
                    return Err(gap("a deletion not written by the holder"));
                }
                let mut mine = Record::clone(&record);
                mine.phase = Phase::Tombstone;
                ops.put(graph_key(writer, g), Value::Record(Box::new(mine)));
                tombstoned.insert(g.clone());
            }
        }
    }

    // ----- Claims -------------------------------------------------------
    for (g, claim) in &claims {
        match claim {
            Some(claim) => {
                if claim.owner != *writer {
                    return Err(gap("a claim for another node"));
                }
                ops.put_leased(claim_key(writer, g), Value::Claim(claim.epoch), claim.lease);
            }
            None => match reader.claim(g) {
                Some(held) if held.value.owner == *writer => ops.delete(claim_key(writer, g)),
                Some(_) => return Err(gap("a release of another node's claim")),
                None => {}
            },
        }
    }

    // ----- Migrations ---------------------------------------------------
    for (g, migration) in &writes.migrations {
        match migration {
            Some((record, Some(token))) => {
                if record.source != *writer {
                    return Err(gap("a migration not written by its source"));
                }
                let key = migration_key(writer, g);
                if reader.get(&key).is_some() {
                    ops.fresh.insert(key.clone());
                }
                ops.put(
                    key,
                    Value::Migration(Box::new(MigrationVal {
                        record: record.clone(),
                        token: token.clone(),
                    })),
                );
            }
            Some((record, None)) => {
                let shown = reader
                    .migration(g)
                    .ok_or_else(|| conflict(Conflict::MigrationNotFound))?;
                if shown.source != *writer || record.source != *writer {
                    return Err(gap("a migration change not written by its source"));
                }
                ops.put(
                    migration_key(writer, g),
                    Value::Migration(Box::new(MigrationVal {
                        record: record.clone(),
                        token: shown.token,
                    })),
                );
            }
            None => match reader.migration(g) {
                Some(shown) if shown.source == *writer => ops.delete(migration_key(writer, g)),
                // A tombstone hides the migration of the graph.
                Some(_) if tombstoned.contains(g) => {}
                Some(_) => return Err(gap("a migration removed by another node")),
                None => {}
            },
        }
    }

    // ----- Move requests ------------------------------------------------
    for (g, request) in &writes.moves {
        match request {
            Some(
                request @ MoveRequest {
                    state: MoveRequestState::Pending,
                    ..
                },
            ) => {
                let Some((holder, record)) = reader
                    .current(g)
                    .holder()
                    .map(|(node, record)| (node.clone(), record.clone()))
                else {
                    return Err(conflict(Conflict::GraphNotFound));
                };
                if holder != *writer || request.source != *writer {
                    return Err(gap("a move request not recorded by the holder"));
                }
                let key = move_key(writer, g);
                if reader.get(&key).is_some() {
                    ops.fresh.insert(key.clone());
                }
                let bytes = writes
                    .reservations
                    .get(&request.destination)
                    .and_then(|list| list.iter().find(|r| r.graph == *g))
                    .map_or(0, |r| r.bytes);
                ops.put(
                    key,
                    Value::Move(Box::new(MoveVal {
                        request: request.clone(),
                        tenant: record.tenant.clone(),
                        bytes,
                        tenure: record.received,
                    })),
                );
            }
            Some(MoveRequest {
                state: MoveRequestState::Failed { reason },
                ..
            }) => {
                let shown = reader
                    .move_request(g)
                    .ok_or_else(|| conflict(Conflict::MoveRequestNotFound))?;
                if shown.request.value.destination != *writer {
                    return Err(gap("a move failure not written by the destination"));
                }
                ops.put(
                    reply_key(writer, g),
                    Value::Reply(Box::new(Reply::Failed {
                        request_id: shown.request_id,
                        reason: reason.clone(),
                    })),
                );
            }
            None => {
                let Some(shown) = reader.move_request(g) else {
                    continue;
                };
                if shown.holder == *writer {
                    ops.delete(move_key(writer, g));
                } else if shown.request.value.destination == *writer {
                    ops.put(
                        reply_key(writer, g),
                        Value::Reply(Box::new(Reply::Removed {
                            request_id: shown.request_id,
                        })),
                    );
                } else {
                    return Err(gap("a move request removed by another node"));
                }
            }
        }
    }

    // ----- Reservations -------------------------------------------------
    for (x, list) in &writes.reservations {
        if x != writer {
            // Another node's reservations are derived: a move's from its
            // request, a lost owner's from the graphs it still owns.
            continue;
        }
        let derived: BTreeSet<GraphId> = {
            let bound = Reader::untracked(&plane.kv, &plane.ring);
            let mut set: BTreeSet<GraphId> = bound
                .all_graphs()
                .into_iter()
                .filter(|g| {
                    bound.move_request(g).is_some_and(|shown| {
                        shown.request.value.destination == *writer
                            && shown.request.value.state == MoveRequestState::Pending
                    })
                })
                .collect();
            set.extend(
                writes
                    .moves
                    .iter()
                    .filter(|(_, request)| {
                        request
                            .as_ref()
                            .is_some_and(|request| request.destination == *writer)
                    })
                    .map(|(g, _)| g.clone()),
            );
            set
        };
        let own: Vec<Reservation> = list
            .iter()
            .filter(|reservation| !derived.contains(&reservation.graph))
            .cloned()
            .collect();
        let key = reservations_key(writer);
        if own.is_empty() {
            if reader.get(&key).is_some() {
                ops.delete(key);
            }
        } else {
            ops.put(key, Value::Reservations(own));
        }
    }

    // ----- Registrations and drains ---------------------------------------
    for registration in &writes.nodes {
        if registration.node != *writer {
            return Err(gap("a registration of another node"));
        }
        ops.put_leased(
            node_key(writer),
            Value::Node(registration.clone()),
            registration.lease,
        );
    }
    for (x, drain) in &writes.drains {
        if x != writer {
            return Err(gap("a drain of another node"));
        }
        match drain {
            Some(drain) => ops.put(drain_key(writer), Value::Drain(drain.clone())),
            None => ops.delete(drain_key(writer)),
        }
    }

    // ----- Tenants ------------------------------------------------------
    let mut tenants: BTreeMap<TenantId, Option<TenantState>> = writes
        .tenants
        .iter()
        .map(|(t, state)| (t.clone(), Some(state.clone())))
        .collect();
    if let Some(t) = tenant_of_take_over.clone() {
        tenants.entry(t).or_insert(None);
    }
    if !tenants.is_empty() {
        let after = projected(plane, writer, &ops);
        for (t, state) in tenants {
            let held = after
                .as_ref()
                .map_or(0, |kv| held_by(kv, &plane.ring, writer, &t));
            let old_own = reader.tenant_val(writer, &t).cloned().unwrap_or_default();
            let creations = match state {
                None => old_own.creations,
                Some(state) => {
                    // The union read before, for this tenant.
                    let union_before = reader.tenant(&t).map(|t| t.creations).unwrap_or_default();
                    state
                        .creations
                        .into_iter()
                        .filter(|entry| {
                            old_own.creations.contains(entry) || !union_before.contains(entry)
                        })
                        .collect()
                }
            };
            ops.put(
                tenant_key(writer, &t),
                Value::Tenant(Box::new(TenantVal {
                    graphs: held,
                    creations,
                })),
            );
        }
    }

    // ----- Transactions -------------------------------------------------
    let cmps = reader.compares();
    #[cfg(test)]
    let cmps = mutated(
        plane.mutation,
        cmps,
        writer,
        tenant_of_take_over.is_some() && !adopt,
    );
    let mut txns = Vec::new();
    let mut pre_written = BTreeSet::new();
    if let Some((key, record)) = ops.operator.take() {
        txns.push(Txn {
            actor: Principal::Operator,
            cmps: cmps.clone(),
            ops: vec![Op::Put {
                key: key.clone(),
                value: Value::Operator(record),
                lease: None,
            }],
        });
        pre_written.insert(key);
    }
    if !ops.fresh.is_empty() {
        txns.push(Txn {
            actor: Principal::Node(writer.clone()),
            cmps: cmps.clone(),
            ops: ops
                .fresh
                .iter()
                .map(|key| Op::Delete { key: key.clone() })
                .collect(),
        });
        pre_written.extend(ops.fresh.iter().cloned());
    }
    // The main transaction expects what the earlier ones left.
    let cmps: Vec<Cmp> = cmps
        .into_iter()
        .map(|cmp| {
            if ops.fresh.contains(&cmp.key) {
                Cmp {
                    key: cmp.key,
                    mod_rev: 0,
                }
            } else {
                cmp
            }
        })
        .filter(|cmp| !pre_written.contains(&cmp.key) || ops.fresh.contains(&cmp.key))
        .collect();
    // A gate mutant: the adopter's transaction compares only its own keys
    // (the operator's record transaction keeps its compares).
    #[cfg(test)]
    let cmps = if adopt
        && plane
            .mutation
            .is_some_and(Mutation::drops_adoption_compares)
    {
        let prefix = format!("n/{writer}/");
        cmps.into_iter()
            .filter(|cmp| cmp.key.starts_with(&prefix))
            .collect()
    } else {
        cmps
    };
    txns.push(Txn {
        actor: Principal::Node(writer.clone()),
        cmps,
        ops: ops.main.into_values().collect(),
    });
    Ok(Prepared {
        txns,
        finish: Box::new(move |revision| plan.finish(revision)),
    })
}

/// ADR 0047 decision 2: the operator may name `node` at epoch `e` for `g`
/// only if no justified record of `g` was received after `e + 1`, and none
/// received at `e + 1` belongs to another node. So an operator record never
/// replaces one whose candidate completed, and a later assignment is never
/// undone; it may replace one whose candidate did not complete (retry).
///
/// The caller compares every key the reader read, so the check holds when
/// its transaction applies. Cost: one justification per node, O(nodes).
pub(crate) fn operator_assignable(
    reader: &Reader<'_>,
    g: &GraphId,
    e: Epoch,
    node: &ClusterNodeId,
) -> Result<(), &'static str> {
    let next = e.next().expect("small epochs");
    for (x, received) in reader.justified(g) {
        if received > next {
            return Err("an operator record below a later assignment");
        }
        if received == next && x != *node {
            return Err("an operator record replacing a completed assignment");
        }
    }
    Ok(())
}

/// The operator tool's transaction that writes an operator record of `kind`
/// naming `node` at epoch `e` for `g` (ADR 0047 decisions 1, 2 and 4: one
/// rule for adoptions, promotions and anchors). It compares the target key
/// and every record of `g` it read.
pub(crate) fn operator_write(
    plane: &Plane,
    kind: OperatorKind,
    g: &GraphId,
    e: Epoch,
    node: &ClusterNodeId,
) -> Result<Txn, &'static str> {
    let reader = Reader::new(&plane.kv, &plane.ring);
    operator_write_with(reader, plane, kind, g, e, node, false)
}

/// The operator tool's transaction that writes the record promoting `node`
/// from epoch `e` (ADR 0042 decisions 2 and 6), once the promotion's own
/// conditions hold in the same view. The candidate checks them again: the
/// record is a request, not a proof of them.
pub(crate) fn promotion_write(
    plane: &Plane,
    scope: &Scope,
    g: &GraphId,
    e: Epoch,
    node: &ClusterNodeId,
    accept_data_loss: bool,
) -> (ControlPlaneResult<Txn>, super::reader::OutOfScope) {
    let reader = Reader::new(&plane.kv, &plane.ring);
    let view = LogicalView::new(&reader, &scope.graphs, &scope.tenants, &scope.nodes);
    let allowed = rules::check_promotion(&view, g, node, e, accept_data_loss).map(|_| ());
    let out_of_scope = view.out_of_scope();
    drop(view);
    let txn = allowed.and_then(|()| {
        operator_write_with(
            reader,
            plane,
            OperatorKind::Promotion,
            g,
            e,
            node,
            accept_data_loss,
        )
        .map_err(|why| ControlPlaneError::Invalid(format!("operator record: {why}")))
    });
    (txn, out_of_scope)
}

/// [`operator_write`], judging the condition with `reader`: for an anchor
/// before a revocation, the reader's revocation view, in which forged
/// receipts under the key no longer count (ADR 0047 decision 6).
pub(crate) fn operator_write_with(
    reader: Reader<'_>,
    plane: &Plane,
    kind: OperatorKind,
    g: &GraphId,
    e: Epoch,
    node: &ClusterNodeId,
    accept_data_loss: bool,
) -> Result<Txn, &'static str> {
    let key = operator_record_key(&plane.ring, kind, g, e);
    let _ = reader.get(&key);
    operator_assignable(&reader, g, e, node)?;
    Ok(Txn {
        actor: Principal::Operator,
        cmps: reader.compares(),
        ops: vec![Op::Put {
            key,
            value: Value::Operator(OperatorRecord {
                kind,
                node: node.clone(),
                epoch: e,
                accept_data_loss,
            }),
            lease: None,
        }],
    })
}

/// The operator tool's cleanup of the operator record of `g` at epoch `e`
/// (ADR 0047 decision 5). It deletes the record, naming x, only when x's
/// record of `g` is absent or received at an epoch other than `e + 1`, and
/// a justified record of `g` received after `e + 1` exists or the graph is
/// tombstoned. The transaction compares every key the check read, so the
/// condition holds when it applies. `unconditional` skips the check (a
/// defect the gate must catch). Cost: one justification per node, O(nodes).
pub(crate) fn operator_cleanup(
    plane: &Plane,
    g: &GraphId,
    e: Epoch,
    unconditional: bool,
) -> Result<Txn, &'static str> {
    let reader = Reader::new(&plane.kv, &plane.ring);
    let key = operator_record_key(&plane.ring, OperatorKind::Adoption, g, e);
    let named = match reader.get(&key) {
        Some(entry) => match &entry.value {
            Value::Operator(record) => record.node.clone(),
            _ => return Err("not an operator record"),
        },
        None => return Err("no operator record"),
    };
    if !unconditional {
        let next = e.next().ok_or("epoch exhausted")?;
        if reader
            .record(&named, g)
            .is_some_and(|(record, _)| record.received == next)
        {
            return Err("the named node's record is received at e + 1");
        }
        let later = reader
            .justified(g)
            .iter()
            .any(|(_, received)| *received > next);
        let tombstoned = matches!(reader.current(g), Current::Holder { record, .. }
            if record.phase == Phase::Tombstone);
        if !later && !tombstoned {
            return Err("no justified record after e + 1");
        }
    }
    Ok(Txn {
        actor: Principal::Operator,
        cmps: reader.compares(),
        ops: vec![Op::Delete { key }],
    })
}

/// The anchors a revocation of `kid` writes first (ADR 0047 decision 6),
/// one operator transaction per graph of `graphs`: for each graph, the
/// record that will be current once the key is revoked (in the view where
/// receipts under `kid` count only if in `confirmed`, all of them if
/// `None`) is anchored when a receipt under `kid` justifies it. The write
/// condition is judged in the same view. All are built from the same
/// state; the operator tool sends them in order, then the revoked state.
pub(crate) fn anchor_writes(
    plane: &Plane,
    graphs: &[GraphId],
    kid: &Kid,
    confirmed: Option<&[Receipt]>,
) -> Vec<(GraphId, Txn)> {
    let confirmed = confirmed.map(<[Receipt]>::to_vec);
    let view = || Reader::new(&plane.kv, &plane.ring).revoking(kid.clone(), confirmed.clone());
    let mut txns = Vec::new();
    for g in graphs {
        if let Current::Holder {
            node: holder,
            record,
            justification: Justification::Receipt(receipt),
            ..
        } = view().current(g)
            && receipt.payload.kid == *kid
            && let Ok(txn) = operator_write_with(
                view(),
                plane,
                OperatorKind::Anchor,
                g,
                Epoch::new(record.received.get() - 1),
                &holder,
                false,
            )
        {
            txns.push((g.clone(), txn));
        }
    }
    txns
}

/// The largest node count whose layout-2 transactions all fit etcd's
/// `--max-txn-ops` limit. For n registered nodes the largest transactions
/// have max(compares, operations) = 3n + 3 (creating a graph), 2n + 7 (a
/// take-over) and 2n + 1 (an operator record), measured by the gate (design
/// document section 10); creation binds from a limit of 15 up. At etcd's
/// default of 128 that is 41 nodes. The preventive check this models
/// (planned for W2): a node refuses to register when the node count after
/// its registration would exceed it, and the server checks it at startup.
pub(crate) fn max_nodes_for(max_txn_ops: usize) -> usize {
    let creation = max_txn_ops.saturating_sub(3) / 3;
    let take_over = max_txn_ops.saturating_sub(7) / 2;
    let operator = max_txn_ops.saturating_sub(1) / 2;
    creation.min(take_over).min(operator)
}

/// [`max_nodes_for`] on etcd, where every layout-2 transaction also
/// compares the node list `admin/members` (one more compare): sizes
/// 3n + 4, 2n + 8 and 2n + 2, so 41 nodes at the default of 128.
pub(crate) fn max_nodes_on_etcd(max_txn_ops: usize) -> usize {
    max_nodes_for(max_txn_ops.saturating_sub(1))
}

/// The compares of a transaction under a deliberate mutation (tests only).
#[cfg(test)]
fn mutated(
    mutation: Option<Mutation>,
    mut cmps: Vec<Cmp>,
    writer: &ClusterNodeId,
    take_over: bool,
) -> Vec<Cmp> {
    match mutation {
        Some(Mutation::ClaimWithoutRecordCompares) if take_over => {
            let prefix = format!("n/{writer}/");
            cmps.retain(|cmp| cmp.key.starts_with(&prefix));
        }
        Some(Mutation::NoCompares) => cmps.clear(),
        _ => {}
    }
    cmps
}

/// The epoch of a new holder after `at`: above `at` and above every stored
/// record of `g`, justified or not (ADR 0045 decision 5 for a take-over,
/// ADR 0047 decision 6 for every operator assignment). A record whose
/// justification a revocation removed still shows the epoch its node served
/// at, so no new holder reuses it. Reads every node's record of `g`.
pub(crate) fn epoch_above_every_record(
    reader: &Reader<'_>,
    g: &GraphId,
    at: Epoch,
) -> ControlPlaneResult<Epoch> {
    reader
        .kv
        .users()
        .iter()
        .filter_map(|x| reader.record(x, g).map(|(record, _)| record.epoch))
        .fold(at, Epoch::max)
        .next()
        .ok_or_else(|| conflict(Conflict::EpochExhausted))
}

/// The epoch an operator assignment gives its candidate after `at`.
pub(crate) fn assignment_epoch(
    plane: &Plane,
    reader: &Reader<'_>,
    g: &GraphId,
    at: Epoch,
) -> ControlPlaneResult<Epoch> {
    #[cfg(test)]
    if plane.mutation == Some(Mutation::AssignmentAtLogicalEpoch) {
        return at.next().ok_or_else(|| conflict(Conflict::EpochExhausted));
    }
    let _ = plane;
    epoch_above_every_record(reader, g, at)
}

/// The record a writer keeps from the current record and a new entry.
fn carried(record: &Record, entry: &CatalogEntry) -> Record {
    Record {
        graph: record.graph.clone(),
        tenant: record.tenant.clone(),
        record: entry.record.clone(),
        created_at_ms: record.created_at_ms,
        state: entry.state,
        epoch: record.epoch,
        received: record.received,
        receipt: record.receipt.clone(),
        phase: record.phase.clone(),
        replica_set: entry.replica_set.clone(),
    }
}

/// The store after the transition's own operations (without its tenant
/// counters), or `None` if they would be refused.
fn projected(plane: &Plane, writer: &ClusterNodeId, ops: &Ops) -> Option<Kv> {
    let mut kv = plane.kv.clone();
    if !ops.fresh.is_empty() {
        kv.apply(&Txn {
            actor: Principal::Node(writer.clone()),
            cmps: Vec::new(),
            ops: ops
                .fresh
                .iter()
                .map(|key| Op::Delete { key: key.clone() })
                .collect(),
        })
        .ok()?;
    }
    if let Some((key, record)) = &ops.operator {
        kv.apply(&Txn {
            actor: Principal::Operator,
            cmps: Vec::new(),
            ops: vec![Op::Put {
                key: key.clone(),
                value: Value::Operator(record.clone()),
                lease: None,
            }],
        })
        .ok()?;
    }
    kv.apply(&Txn {
        actor: Principal::Node(writer.clone()),
        cmps: Vec::new(),
        ops: ops.main.values().cloned().collect(),
    })
    .ok()?;
    Some(kv)
}

/// The current, undeleted records `x` holds in tenant `t`.
pub(crate) fn held_by(kv: &Kv, ring: &Keyring, x: &ClusterNodeId, t: &TenantId) -> u64 {
    let reader = Reader::untracked(kv, ring);
    reader
        .all_graphs()
        .iter()
        .filter(|g| {
            matches!(reader.current(g), Current::Holder { node, record, .. }
                if node == *x && record.tenant == *t && record.phase != Phase::Tombstone)
        })
        .count() as u64
}

/// Applies a prepared transition. Returns the revision of its last
/// transaction (the current revision when it wrote nothing) and the
/// result; on a refusal, earlier transactions of the transition stay
/// applied, as they would in etcd.
pub(crate) fn submit<T>(plane: &mut Plane, prepared: Prepared<T>) -> ControlPlaneResult<(u64, T)> {
    let mut revision = plane.kv.revision();
    for txn in &prepared.txns {
        revision = plane.kv.apply(txn).map_err(txn_error)?;
    }
    Ok((revision, (prepared.finish)(Revision::new(revision))))
}

#[cfg(test)]
#[path = "ops_tests.rs"]
mod tests;
