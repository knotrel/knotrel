//! Who readers believe: the reader rule of
//! [ADR 0045](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0045-signed-handover-receipts.md)
//! decision 2, and the logical catalog it derives from layout 2.
//!
//! # The rule
//!
//! A node x's record for graph g counts only when `epoch ≥ received` and
//! one of these justifies it:
//!
//! 1. **creation:** received 0, and x's creation mark has the oldest create
//!    revision among all marks for g;
//! 2. **receipt:** the record holds a receipt that verifies under a
//!    registered, non-revoked key of its source, for this layout
//!    identifier, g and the record's tenant, naming x as destination and
//!    another node as source, with handed epoch ≥ the source's received
//!    epoch, and the record's received epoch = handed epoch + 1;
//! 3. **operator record:** an adoption, promotion or anchor names x and an
//!    epoch e, and the record's received epoch is e + 1.
//!
//! The current record is the justified record with the highest received
//! epoch; two at the same highest received epoch make the graph contested
//! (no owner). Claims count only for the current record's node at its
//! epoch.
//!
//! # Correctness sketch
//!
//! Every honest justification of received epoch r + 1 is created by the
//! node that held the graph at epoch r ≥ its own received epoch (a receipt
//! it signed, or an operator record taking over from it), so received
//! epochs strictly grow along a graph's custody. The honest current holder
//! therefore has the highest received epoch of all genuine justifications,
//! and nothing a single other node writes under its own prefix creates a
//! higher one: a receipt naming the writer needs another node's signature,
//! and a record without justification is ignored. The proof sketch of P1 to
//! P5 is in `docs/design/layout2-model-gate.md`.
//!
//! # Read tracking
//!
//! Every key the reader looks at is recorded with its modification
//! revision (0 when absent). A transaction built from a reading compares
//! all of them, so it applies only if nothing it relied on changed: the
//! etcd implementation's optimistic scheme (read at one revision, compare
//! every value read). Scans done only to bound a counter or list capacity
//! are untracked; they are documented where they happen.
//!
//! # Complexity
//!
//! The current record of one graph reads one record per node user, plus,
//! when needed, every node's creation mark, the operator records and one
//! key registration: `O(N log K)` for N nodes and K keys. Tenant counts and
//! a node's move reservations scan every graph (`O(G·N log K)`), which is
//! acceptable for test infrastructure.

use std::cell::{OnceCell, RefCell};
use std::collections::BTreeMap;

use crate::ids::{ClusterNodeId, Epoch, GraphId, LeaseId, Revision, TenantId};
use crate::model::{
    CatalogEntry, Claim, Drain, GraphState, MigrationRecord, MigrationState, MoveRequest,
    MoveRequestState, NodeRegistration, Reservation, Versioned,
};
use crate::rules::{TenantState, View};
use crate::token::TransferToken;

use super::kv::{Cmp, Entry, Kv};
use super::values::{
    KeyState, Keyring, LAYOUT_KEY, MigrationVal, MoveVal, OperatorRecord, OperatorRule, Phase,
    ReaderMutation, Receipt, Record, Reply, TenantVal, Value, claim_key, drain_key, graph_key,
    mark_key, migration_key, move_key, node_key, operator_key, reply_key, reservations_key,
    signing_key_key, tenant_key,
};

/// How the current record is justified.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Justification {
    Creation,
    Receipt(Receipt),
    Operator,
}

/// The current record of a graph.
#[derive(Clone, Debug, PartialEq, Eq)]
#[expect(
    clippy::large_enum_variant,
    reason = "the handed phase carries a receipt with its SHA-256 record digest; records are boxed in the store"
)]
pub(crate) enum Current {
    Absent,
    Contested,
    Holder {
        node: ClusterNodeId,
        record: Box<Record>,
        mod_rev: u64,
        justification: Justification,
    },
}

impl Current {
    pub(crate) fn holder(&self) -> Option<(&ClusterNodeId, &Record)> {
        match self {
            Self::Holder { node, record, .. } => Some((node, record)),
            Self::Absent | Self::Contested => None,
        }
    }
}

/// A logical migration: the record, its token, and the revision readers
/// report for it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ShownMigration {
    pub(crate) record: Versioned<MigrationRecord>,
    pub(crate) token: TransferToken,
    /// The node under which it is stored (its source).
    pub(crate) source: ClusterNodeId,
    /// The create revision of the migration key: the move ID.
    pub(crate) move_id: u64,
}

/// A logical move request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ShownMove {
    pub(crate) request: Versioned<MoveRequest>,
    pub(crate) holder: ClusterNodeId,
    pub(crate) request_id: u64,
    pub(crate) tenant: TenantId,
    pub(crate) bytes: u64,
}

/// A tracked reader over one state of the store.
pub(crate) struct Reader<'a> {
    pub(crate) kv: &'a Kv,
    pub(crate) ring: &'a Keyring,
    reads: RefCell<BTreeMap<String, u64>>,
    track: bool,
    /// The view after a planned revocation (ADR 0047 decision 6): receipts
    /// under this key count only if listed (`None`: every receipt counts,
    /// as ADR 0045 decision 3 anchors them all).
    revoking: Option<(super::values::Kid, Option<Vec<Receipt>>)>,
}

impl<'a> Reader<'a> {
    pub(crate) fn new(kv: &'a Kv, ring: &'a Keyring) -> Self {
        Self {
            kv,
            ring,
            reads: RefCell::new(BTreeMap::new()),
            track: true,
            revoking: None,
        }
    }

    /// The same reader, judging receipts as they will stand once `kid` is
    /// revoked: only those in `confirmed` (every one, if `None`) keep
    /// justifying their record. Used by the operator tool to choose and
    /// check anchors.
    pub(crate) fn revoking(
        mut self,
        kid: super::values::Kid,
        confirmed: Option<Vec<Receipt>>,
    ) -> Self {
        self.revoking = Some((kid, confirmed));
        self
    }

    /// Whether `receipt` survives the planned revocation, if any.
    fn survives_revocation(&self, receipt: &Receipt) -> bool {
        match &self.revoking {
            Some((kid, confirmed)) if receipt.payload.kid == *kid => {
                confirmed.as_ref().is_none_or(|log| log.contains(receipt))
            }
            _ => true,
        }
    }

    /// A reader whose reads are not compared: for bounds only.
    pub(crate) fn untracked(kv: &'a Kv, ring: &'a Keyring) -> Self {
        Self {
            track: false,
            ..Self::new(kv, ring)
        }
    }

    /// Reads `key`, recording its revision.
    pub(crate) fn get(&self, key: &str) -> Option<&'a Entry> {
        let entry = self.kv.get(key);
        if self.track {
            self.reads
                .borrow_mut()
                .insert(key.to_owned(), entry.map_or(0, |entry| entry.mod_rev));
        }
        entry
    }

    /// The compares of everything read so far.
    pub(crate) fn compares(&self) -> Vec<Cmp> {
        self.reads
            .borrow()
            .iter()
            .map(|(key, mod_rev)| Cmp {
                key: key.clone(),
                mod_rev: *mod_rev,
            })
            .collect()
    }

    fn users(&self) -> impl Iterator<Item = &'a ClusterNodeId> + 'a {
        self.kv.users().iter()
    }

    pub(crate) fn layout_id(&self) -> Option<u64> {
        match self.get(LAYOUT_KEY).map(|entry| &entry.value) {
            Some(Value::Layout { version: 2, id }) => Some(*id),
            _ => None,
        }
    }

    pub(crate) fn record(&self, x: &ClusterNodeId, g: &GraphId) -> Option<(&'a Record, u64)> {
        match self.get(&graph_key(x, g)) {
            Some(Entry {
                value: Value::Record(record),
                mod_rev,
                ..
            }) => Some((record, *mod_rev)),
            _ => None,
        }
    }

    /// The node whose creation mark for `g` is the oldest.
    pub(crate) fn creator(&self, g: &GraphId) -> Option<ClusterNodeId> {
        self.users()
            .filter_map(|x| match self.get(&mark_key(x, g)) {
                Some(Entry {
                    value: Value::Mark,
                    create_rev,
                    ..
                }) => Some((*create_rev, x.clone())),
                _ => None,
            })
            .min()
            .map(|(_, x)| x)
    }

    /// The state of a registered signing key.
    pub(crate) fn key_state(&self, receipt: &Receipt) -> Option<KeyState> {
        match self.get(&signing_key_key(
            &receipt.payload.source,
            &receipt.payload.kid,
        )) {
            Some(Entry {
                value: Value::Key(state),
                ..
            }) => Some(*state),
            _ => None,
        }
    }

    /// Whether `receipt` verifies for readers: a registered key of its
    /// source that is not revoked, a valid tag, this layout, and a handed
    /// epoch not below the source's received epoch.
    pub(crate) fn receipt_valid(&self, receipt: &Receipt) -> bool {
        let payload = &receipt.payload;
        payload.layout_version == 2
            && Some(payload.layout_id) == self.layout_id()
            && payload.handed_epoch >= payload.source_received
            && matches!(
                self.key_state(receipt),
                Some(KeyState::Active | KeyState::Retired)
            )
            && self.ring.verifies(receipt)
    }

    fn operator_record(&self, key: &str) -> Option<&'a OperatorRecord> {
        match self.get(key) {
            Some(Entry {
                value: Value::Operator(record),
                ..
            }) => Some(record),
            _ => None,
        }
    }

    /// The justification of `record`, stored under `x`, if any.
    fn justify(&self, x: &ClusterNodeId, g: &GraphId, record: &Record) -> Option<Justification> {
        if record.graph != *g || record.epoch < record.received {
            return None;
        }
        if record.received == Epoch::ZERO {
            return (self.creator(g).as_ref() == Some(x)).then_some(Justification::Creation);
        }
        if let Some(receipt) = &record.receipt {
            let payload = &receipt.payload;
            if payload.graph == *g
                && payload.tenant == record.tenant
                && payload.destination == *x
                && payload.source != *x
                && payload.handed_epoch.next() == Some(record.received)
                && self.receipt_valid(receipt)
                && self.survives_revocation(receipt)
            {
                return Some(Justification::Receipt(receipt.clone()));
            }
        }
        // An operator record (ADR 0047 decision 1): the record at the epoch
        // just below the received one names x.
        let taken = Epoch::new(record.received.get() - 1);
        let keys: Vec<String> = match self.ring.operator_rule {
            OperatorRule::PerEpoch => vec![operator_key(g, taken)],
            #[cfg(test)]
            OperatorRule::PerGraph => [
                super::values::OperatorKind::Adoption,
                super::values::OperatorKind::Promotion,
                super::values::OperatorKind::Anchor,
            ]
            .into_iter()
            .map(|kind| super::values::legacy_operator_key(kind, g))
            .collect(),
        };
        for key in keys {
            if self
                .operator_record(&key)
                .is_some_and(|operator| operator.node == *x && operator.epoch == taken)
            {
                return Some(Justification::Operator);
            }
        }
        None
    }

    /// Every justified record of `g`: its node and received epoch.
    pub(crate) fn justified(&self, g: &GraphId) -> Vec<(ClusterNodeId, Epoch)> {
        self.users()
            .filter_map(|x| {
                let (record, _) = self.record(x, g)?;
                self.justify(x, g, record)?;
                Some((x.clone(), record.received))
            })
            .collect()
    }

    /// The current record of `g` (ADR 0045 decision 2).
    pub(crate) fn current(&self, g: &GraphId) -> Current {
        let mut best: Option<(Epoch, ClusterNodeId, &Record, u64, Justification)> = None;
        let mut tie = false;
        for x in self.users() {
            let Some((record, mod_rev)) = self.record(x, g) else {
                continue;
            };
            let Some(justification) = self.justify(x, g, record) else {
                continue;
            };
            let rank = if self.ring.mutation == Some(ReaderMutation::HighestEpochWins) {
                record.epoch
            } else {
                record.received
            };
            match &best {
                Some((best_rank, ..)) if rank < *best_rank => {}
                Some((best_rank, ..)) if rank == *best_rank => tie = true,
                _ => {
                    tie = false;
                    best = Some((rank, x.clone(), record, mod_rev, justification));
                }
            }
        }
        match best {
            None => Current::Absent,
            Some(_) if tie => Current::Contested,
            Some((_, node, record, mod_rev, justification)) => Current::Holder {
                node,
                record: Box::new(record.clone()),
                mod_rev,
                justification,
            },
        }
    }

    /// The logical catalog entry of `g`.
    pub(crate) fn entry(&self, g: &GraphId) -> Option<Versioned<CatalogEntry>> {
        let Current::Holder {
            node,
            record,
            mod_rev,
            ..
        } = self.current(g)
        else {
            return None;
        };
        let (owner, epoch) = match &record.phase {
            Phase::Holding => (node, record.epoch),
            Phase::Handed { to, at, .. } => (to.clone(), *at),
            Phase::Tombstone => return None,
        };
        Some(Versioned {
            value: CatalogEntry {
                graph: record.graph.clone(),
                tenant: record.tenant.clone(),
                record: record.record.clone(),
                owner,
                epoch,
                state: record.state,
                created_at_ms: record.created_at_ms,
                replica_set: record.replica_set.clone(),
            },
            revision: Revision::new(mod_rev),
        })
    }

    /// The claim that counts for `g`: the current record's node's, at its
    /// epoch.
    pub(crate) fn claim(&self, g: &GraphId) -> Option<Versioned<Claim>> {
        let current = self.current(g);
        let (node, record) = current.holder()?;
        if record.phase == Phase::Tombstone {
            return None;
        }
        match self.get(&claim_key(node, g)) {
            Some(Entry {
                value: Value::Claim(epoch),
                mod_rev,
                lease: Some(lease),
                ..
            }) if *epoch == record.epoch => Some(Versioned {
                value: Claim {
                    graph: g.clone(),
                    owner: node.clone(),
                    epoch: *epoch,
                    lease: *lease,
                },
                revision: Revision::new(*mod_rev),
            }),
            _ => None,
        }
    }

    fn migration_under(
        &self,
        x: &ClusterNodeId,
        g: &GraphId,
    ) -> Option<(&'a MigrationVal, u64, u64)> {
        match self.get(&migration_key(x, g)) {
            Some(Entry {
                value: Value::Migration(migration),
                create_rev,
                mod_rev,
                ..
            }) if migration.record.source == *x && migration.record.graph == *g => {
                Some((migration, *create_rev, *mod_rev))
            }
            _ => None,
        }
    }

    /// The logical migration of `g`: the current holder's own, started
    /// during its tenure (at an epoch not below its received epoch), or,
    /// right after a handover, the committed one of the source that handed
    /// it, as the receipt names it.
    pub(crate) fn migration(&self, g: &GraphId) -> Option<ShownMigration> {
        let current = self.current(g);
        let (node, record) = current.holder()?;
        if record.phase == Phase::Tombstone {
            return None;
        }
        let own = self
            .migration_under(node, g)
            .filter(|(migration, ..)| migration.record.epoch >= record.received);
        let (migration, move_id, mod_rev, source) = if let Some((migration, move_id, mod_rev)) = own
        {
            (migration, move_id, mod_rev, node.clone())
        } else {
            let receipt = record.receipt.as_ref()?;
            let source = &receipt.payload.source;
            let (migration, move_id, mod_rev) = self.migration_under(source, g)?;
            // Only the committed record of the handover that justifies
            // the holder: anything else a former holder writes is ignored.
            let consistent = matches!(migration.record.state, MigrationState::Committed { .. })
                && migration.record.destination == *node
                && migration.record.epoch == receipt.payload.handed_epoch
                && move_id == receipt.payload.move_id;
            if !consistent {
                return None;
            }
            (migration, move_id, mod_rev, source.clone())
        };
        Some(ShownMigration {
            record: Versioned {
                value: migration.record.clone(),
                revision: Revision::new(mod_rev),
            },
            token: migration.token.clone(),
            source,
            move_id,
        })
    }

    fn move_under(&self, x: &ClusterNodeId, g: &GraphId) -> Option<(&'a MoveVal, u64, u64)> {
        match self.get(&move_key(x, g)) {
            Some(Entry {
                value: Value::Move(request),
                create_rev,
                mod_rev,
                ..
            }) if request.request.source == *x && request.request.graph == *g => {
                Some((request, *create_rev, *mod_rev))
            }
            _ => None,
        }
    }

    /// The logical move request of `g`: recorded by the holder, or by the
    /// source that handed the graph to the request's destination, with the
    /// destination's reply applied.
    pub(crate) fn move_request(&self, g: &GraphId) -> Option<ShownMove> {
        let current = self.current(g);
        let (node, record) = current.holder()?;
        if record.phase == Phase::Tombstone {
            return None;
        }
        let own = self
            .move_under(node, g)
            .filter(|(request, ..)| request.tenure == record.received);
        let (request, request_id, mod_rev, holder) = if let Some((request, id, rev)) = own {
            (request, id, rev, node.clone())
        } else {
            let payload = &record.receipt.as_ref()?.payload;
            let source = &payload.source;
            let (request, id, rev) = self.move_under(source, g)?;
            // The request of the source's tenure that ended with the
            // handover to this holder.
            if request.request.destination != *node || request.tenure != payload.source_received {
                return None;
            }
            (request, id, rev, source.clone())
        };
        let mut value = request.request.clone();
        let mut revision = mod_rev;
        if let Some(Entry {
            value: Value::Reply(reply),
            mod_rev: reply_rev,
            ..
        }) = self.get(&reply_key(&value.destination, g))
            && reply.request_id() == request_id
        {
            match reply.as_ref() {
                Reply::Removed { .. } => return None,
                Reply::Failed { reason, .. } => {
                    if value.state == MoveRequestState::Pending {
                        value.state = MoveRequestState::Failed {
                            reason: reason.clone(),
                        };
                    }
                    revision = revision.max(*reply_rev);
                }
            }
        }
        Some(ShownMove {
            request: Versioned {
                value,
                revision: Revision::new(revision),
            },
            holder,
            request_id,
            tenant: request.tenant.clone(),
            bytes: request.bytes,
        })
    }

    pub(crate) fn node(&self, x: &ClusterNodeId) -> Option<Versioned<NodeRegistration>> {
        match self.get(&node_key(x)) {
            Some(Entry {
                value: Value::Node(registration),
                mod_rev,
                ..
            }) if registration.node == *x => Some(Versioned {
                value: registration.clone(),
                revision: Revision::new(*mod_rev),
            }),
            _ => None,
        }
    }

    pub(crate) fn drain(&self, x: &ClusterNodeId) -> Option<Versioned<Drain>> {
        match self.get(&drain_key(x)) {
            Some(Entry {
                value: Value::Drain(drain),
                mod_rev,
                ..
            }) if drain.node == *x => Some(Versioned {
                value: drain.clone(),
                revision: Revision::new(*mod_rev),
            }),
            _ => None,
        }
    }

    pub(crate) fn tenant_val(&self, x: &ClusterNodeId, t: &TenantId) -> Option<&'a TenantVal> {
        match self.get(&tenant_key(x, t)) {
            Some(Entry {
                value: Value::Tenant(tenant),
                ..
            }) => Some(tenant),
            _ => None,
        }
    }

    /// Every graph that has a record under some node, in identifier order.
    pub(crate) fn all_graphs(&self) -> Vec<GraphId> {
        let mut graphs = std::collections::BTreeSet::new();
        for x in self.users() {
            for (_, entry) in self.kv.range(&format!("n/{x}/graphs/")) {
                if let Value::Record(record) = &entry.value {
                    graphs.insert(record.graph.clone());
                }
            }
        }
        graphs.into_iter().collect()
    }

    /// The logical tenant state (ADR 0045 decision 7): each node's counter
    /// counts for at most the current records it holds in the tenant; the
    /// creation entries are the union of every node's. The counters are
    /// tracked (a creation compares every node's), the bound is an
    /// untracked scan.
    pub(crate) fn tenant(&self, t: &TenantId) -> Option<TenantState> {
        let bound = Reader::untracked(self.kv, self.ring);
        let mut held: BTreeMap<ClusterNodeId, u64> = BTreeMap::new();
        for g in bound.all_graphs() {
            if let Current::Holder { node, record, .. } = bound.current(&g)
                && record.tenant == *t
                && record.phase != Phase::Tombstone
            {
                *held.entry(node).or_default() += 1;
            }
        }
        let mut state = TenantState::default();
        let mut any = false;
        for x in self.users() {
            if let Some(tenant) = self.tenant_val(x, t) {
                any = true;
                state.graphs += tenant.graphs.min(held.get(x).copied().unwrap_or(0));
                state.creations.extend(tenant.creations.iter().cloned());
            }
        }
        any.then_some(state)
    }

    /// The reservations that count on `x`: its own, for creations it still
    /// owns in state `Loading`, and the pending move requests naming it.
    /// Only `x`'s own key is tracked; the filter and the move requests are
    /// an untracked scan, so capacity is exact only for creations (the W2
    /// implementation settles move reservations, see the gate document).
    pub(crate) fn reservations(&self, x: &ClusterNodeId) -> Vec<Reservation> {
        let bound = Reader::untracked(self.kv, self.ring);
        let mut out: Vec<Reservation> = match self.get(&reservations_key(x)) {
            Some(Entry {
                value: Value::Reservations(list),
                ..
            }) => list
                .iter()
                .filter(|reservation| {
                    bound.entry(&reservation.graph).is_some_and(|entry| {
                        entry.value.owner == *x && entry.value.state == GraphState::Loading
                    })
                })
                .cloned()
                .collect(),
            _ => Vec::new(),
        };
        for g in bound.all_graphs() {
            if let Some(shown) = bound.move_request(&g)
                && shown.request.value.destination == *x
                && shown.request.value.state == MoveRequestState::Pending
                && !out.iter().any(|reservation| reservation.graph == g)
            {
                out.push(Reservation {
                    graph: g,
                    tenant: shown.tenant,
                    bytes: shown.bytes,
                    created_at_ms: shown.request.value.requested_at_ms,
                });
            }
        }
        out.sort_by(|a, b| a.graph.cmp(&b.graph));
        out
    }
}

/// The graphs, tenants and nodes a rule asked a [`LogicalView`] about that
/// were outside its scope (answered as absent). The etcd implementation
/// widens the scope and runs the rule again until there are none; the
/// in-memory control plane gives every known name, so it never sees one.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct OutOfScope {
    pub(crate) graphs: std::collections::BTreeSet<GraphId>,
    pub(crate) tenants: std::collections::BTreeSet<TenantId>,
    pub(crate) nodes: std::collections::BTreeSet<ClusterNodeId>,
}

impl OutOfScope {
    pub(crate) fn is_empty(&self) -> bool {
        self.graphs.is_empty() && self.tenants.is_empty() && self.nodes.is_empty()
    }
}

/// The logical values a rule of `rules.rs` reads, computed lazily from a
/// tracked reader so that only what the rule looks at is compared.
pub(crate) struct LogicalView<'r, 'a> {
    reader: &'r Reader<'a>,
    entries: BTreeMap<GraphId, OnceCell<Option<Versioned<CatalogEntry>>>>,
    claims: BTreeMap<GraphId, OnceCell<Option<Versioned<Claim>>>>,
    migrations: BTreeMap<GraphId, OnceCell<Option<ShownMigration>>>,
    moves: BTreeMap<GraphId, OnceCell<Option<Versioned<MoveRequest>>>>,
    nodes: BTreeMap<ClusterNodeId, OnceCell<Option<Versioned<NodeRegistration>>>>,
    drains: BTreeMap<ClusterNodeId, OnceCell<Option<Versioned<Drain>>>>,
    reservations: BTreeMap<ClusterNodeId, OnceCell<Vec<Reservation>>>,
    tenants: BTreeMap<TenantId, OnceCell<Option<TenantState>>>,
    out_of_scope: RefCell<OutOfScope>,
    /// What [`View::holder_excluded`] answers ([`Self::excluding`]).
    holder_excluded: bool,
    /// What `View::claim_ignored` answers (a gate mutant).
    #[cfg(test)]
    pub(crate) claim_ignored: bool,
}

impl<'r, 'a> LogicalView<'r, 'a> {
    /// A view of `graphs` and `tenants`, and of every node user plus
    /// `extra_nodes`.
    pub(crate) fn new(
        reader: &'r Reader<'a>,
        graphs: &[GraphId],
        tenants: &[TenantId],
        extra_nodes: &[ClusterNodeId],
    ) -> Self {
        let nodes: Vec<ClusterNodeId> = reader
            .kv
            .users()
            .iter()
            .chain(extra_nodes)
            .cloned()
            .collect();
        fn cells<K: Ord + Clone, V>(keys: &[K]) -> BTreeMap<K, OnceCell<V>> {
            keys.iter()
                .map(|key| (key.clone(), OnceCell::new()))
                .collect()
        }
        Self {
            reader,
            entries: cells(graphs),
            claims: cells(graphs),
            migrations: cells(graphs),
            moves: cells(graphs),
            nodes: cells(&nodes),
            drains: cells(&nodes),
            reservations: cells(&nodes),
            tenants: tenants
                .iter()
                .map(|t| (t.clone(), OnceCell::new()))
                .collect(),
            out_of_scope: RefCell::new(OutOfScope::default()),
            holder_excluded: false,
            #[cfg(test)]
            claim_ignored: false,
        }
    }

    /// This view, telling the adoption rule that its operator record
    /// proves the previous holder's complete exclusion (ADR 0051).
    pub(crate) fn excluding(mut self, holder_excluded: bool) -> Self {
        self.holder_excluded = holder_excluded;
        self
    }

    /// What the rule asked about outside the view's scope.
    pub(crate) fn out_of_scope(&self) -> OutOfScope {
        self.out_of_scope.borrow().clone()
    }

    fn graph_cell<'c, T>(
        &self,
        cells: &'c BTreeMap<GraphId, OnceCell<T>>,
        g: &GraphId,
    ) -> Option<&'c OnceCell<T>> {
        let cell = cells.get(g);
        if cell.is_none() {
            self.out_of_scope.borrow_mut().graphs.insert(g.clone());
        }
        cell
    }

    fn node_cell<'c, T>(
        &self,
        cells: &'c BTreeMap<ClusterNodeId, OnceCell<T>>,
        x: &ClusterNodeId,
    ) -> Option<&'c OnceCell<T>> {
        let cell = cells.get(x);
        if cell.is_none() {
            self.out_of_scope.borrow_mut().nodes.insert(x.clone());
        }
        cell
    }

    pub(crate) fn shown_migration(&self, g: &GraphId) -> Option<&ShownMigration> {
        self.graph_cell(&self.migrations, g)?
            .get_or_init(|| self.reader.migration(g))
            .as_ref()
    }
}

impl View for LogicalView<'_, '_> {
    fn entry(&self, graph: &GraphId) -> Option<&Versioned<CatalogEntry>> {
        self.graph_cell(&self.entries, graph)?
            .get_or_init(|| self.reader.entry(graph))
            .as_ref()
    }

    fn claim(&self, graph: &GraphId) -> Option<&Versioned<Claim>> {
        self.graph_cell(&self.claims, graph)?
            .get_or_init(|| self.reader.claim(graph))
            .as_ref()
    }

    fn migration(&self, graph: &GraphId) -> Option<&Versioned<MigrationRecord>> {
        self.shown_migration(graph).map(|shown| &shown.record)
    }

    fn token(&self, graph: &GraphId) -> Option<&TransferToken> {
        self.shown_migration(graph).map(|shown| &shown.token)
    }

    fn node(&self, node: &ClusterNodeId) -> Option<&Versioned<NodeRegistration>> {
        self.node_cell(&self.nodes, node)?
            .get_or_init(|| self.reader.node(node))
            .as_ref()
    }

    fn tenant(&self, tenant: &TenantId) -> Option<&TenantState> {
        let Some(cell) = self.tenants.get(tenant) else {
            self.out_of_scope
                .borrow_mut()
                .tenants
                .insert(tenant.clone());
            return None;
        };
        cell.get_or_init(|| self.reader.tenant(tenant)).as_ref()
    }

    fn reservations(&self, node: &ClusterNodeId) -> &[Reservation] {
        self.node_cell(&self.reservations, node)
            .map_or(&[], |cell| {
                cell.get_or_init(|| self.reader.reservations(node))
            })
    }

    fn move_request(&self, graph: &GraphId) -> Option<&Versioned<MoveRequest>> {
        self.graph_cell(&self.moves, graph)?
            .get_or_init(|| self.reader.move_request(graph).map(|shown| shown.request))
            .as_ref()
    }

    fn drain(&self, node: &ClusterNodeId) -> Option<&Versioned<Drain>> {
        self.node_cell(&self.drains, node)?
            .get_or_init(|| self.reader.drain(node))
            .as_ref()
    }

    fn lease_alive(&self, lease: LeaseId) -> bool {
        self.reader.kv.lease_alive(lease)
    }

    fn holder_excluded(&self) -> bool {
        self.holder_excluded
    }

    #[cfg(test)]
    fn claim_ignored(&self) -> bool {
        self.claim_ignored
    }
}
