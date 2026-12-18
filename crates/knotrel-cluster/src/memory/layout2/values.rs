//! The keys and values of layout 2, and the signed handover receipts of
//! [ADR 0045](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0045-signed-handover-receipts.md).
//!
//! Every key a node writes is under `n/<id>/`:
//!
//! | Key | Value | Written by |
//! | --- | --- | --- |
//! | `n/<x>/node` | registration, bound to x's lease | x |
//! | `n/<x>/graphs/<g>` | x's record for g: holding, handed (with the signed receipt) or tombstone | x |
//! | `n/<x>/claims/<g>` | x's claim, bound to x's lease | x |
//! | `n/<x>/created/<g>` | x's creation mark, kept for the graph's lifetime | x |
//! | `n/<x>/migrations/<g>` | x's migration record and transfer token, as source | x |
//! | `n/<x>/moves/<g>` | a move request x recorded, as the graph's holder | x |
//! | `n/<x>/replies/<g>` | x's answer to a move request, as destination | x |
//! | `n/<x>/tenants/<t>` | x's tenant counter and creation entries | x |
//! | `n/<x>/reservations` | x's capacity reservations for its creations | x |
//! | `n/<x>/drain` | x's drain | x |
//! | `n/<x>/alive` | x's liveness counter ([ADR 0043](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0043-leader-liveness-key-for-fencing.md), evaluated only) | x |
//! | `admin/operator/<g>/<e>` | operator records: adoption, promotion or anchor (ADR 0047) | operator |
//! | `admin/keys/<x>/<kid>` | x's signing key and its state | operator |
//! | `admin/layout` | layout version and layout identifier | operator |
//!
//! **Signatures are symbolic.** A receipt's tag is a keyed digest of the
//! canonical payload under a secret that only the signer's [`Signer`]
//! holds. The model gives the attacker a signer for its own key only (or a
//! leaked key in the key-compromise class), so it cannot produce another
//! node's tag; it can copy any tag it reads. This is the usual symbolic
//! (Dolev-Yao) treatment: it checks the protocol, not Ed25519, which the
//! implementation takes from `ring` (ADR 0045 decision 4).

use std::collections::BTreeMap;
use std::hash::{DefaultHasher, Hash, Hasher};

use crate::ids::{ClusterNodeId, Epoch, GraphId, TenantId};
use crate::model::{
    CreationEntry, CutoverPosition, Drain, GraphState, MigrationRecord, MoveRequest,
    NodeRegistration, Reservation,
};
use crate::token::TransferToken;

// ----- Keys -------------------------------------------------------------------

pub(crate) fn node_key(x: &ClusterNodeId) -> String {
    format!("n/{x}/node")
}
pub(crate) fn graph_key(x: &ClusterNodeId, g: &GraphId) -> String {
    format!("n/{x}/graphs/{g}")
}
pub(crate) fn claim_key(x: &ClusterNodeId, g: &GraphId) -> String {
    format!("n/{x}/claims/{g}")
}
pub(crate) fn mark_key(x: &ClusterNodeId, g: &GraphId) -> String {
    format!("n/{x}/created/{g}")
}
pub(crate) fn migration_key(x: &ClusterNodeId, g: &GraphId) -> String {
    format!("n/{x}/migrations/{g}")
}
pub(crate) fn move_key(x: &ClusterNodeId, g: &GraphId) -> String {
    format!("n/{x}/moves/{g}")
}
pub(crate) fn reply_key(x: &ClusterNodeId, g: &GraphId) -> String {
    format!("n/{x}/replies/{g}")
}
pub(crate) fn tenant_key(x: &ClusterNodeId, t: &TenantId) -> String {
    match t.name() {
        Some(name) => format!("n/{x}/tenants/t:{name}"),
        None => format!("n/{x}/tenants/default"),
    }
}
pub(crate) fn reservations_key(x: &ClusterNodeId) -> String {
    format!("n/{x}/reservations")
}
pub(crate) fn drain_key(x: &ClusterNodeId) -> String {
    format!("n/{x}/drain")
}
#[cfg(test)]
pub(crate) fn alive_key(x: &ClusterNodeId) -> String {
    format!("n/{x}/alive")
}
/// The operator record for graph `g` at epoch `e` (ADR 0047 decision 1):
/// it justifies the named node's record received at `e + 1`. The epoch is
/// zero-padded so that a range over one graph lists epochs in order; a graph
/// identifier may contain `/`, so the epoch is the last segment.
pub(crate) fn operator_key(g: &GraphId, e: Epoch) -> String {
    format!("admin/operator/{g}/{:020}", e.get())
}
/// The single operator record per graph and kind of ADR 0045 decision 2.3,
/// kept only to show that the gate catches its flaw.
#[cfg(test)]
pub(crate) fn legacy_operator_key(kind: OperatorKind, g: &GraphId) -> String {
    let family = match kind {
        OperatorKind::Adoption => "adoptions",
        OperatorKind::Promotion => "promotions",
        OperatorKind::Anchor => "anchors",
    };
    format!("admin/{family}/{g}")
}
/// The key of the operator record of `kind` for `g` at `e`, under the
/// keyring's operator rule.
pub(crate) fn operator_record_key(
    ring: &Keyring,
    kind: OperatorKind,
    g: &GraphId,
    e: Epoch,
) -> String {
    match ring.operator_rule {
        OperatorRule::PerEpoch => {
            // One rule for every kind (ADR 0047 decision 4).
            let _ = kind;
            operator_key(g, e)
        }
        #[cfg(test)]
        OperatorRule::PerGraph => legacy_operator_key(kind, g),
    }
}
pub(crate) fn signing_key_key(x: &ClusterNodeId, kid: &Kid) -> String {
    format!("admin/keys/{x}/{}", kid.0)
}
pub(crate) const LAYOUT_KEY: &str = "admin/layout";

/// The graph a key under `n/<x>/<family>/<g>` or `admin/<family>/<g>`
/// names, if any.
#[cfg(test)]
pub(crate) fn graph_of(key: &str) -> Option<&str> {
    // A graph identifier may contain `/`: it is the whole rest of the key.
    if let Some(rest) = key.strip_prefix("n/") {
        let mut parts = rest.splitn(3, '/');
        let (_, family, graph) = (parts.next()?, parts.next()?, parts.next()?);
        return matches!(
            family,
            "graphs" | "claims" | "created" | "migrations" | "moves" | "replies"
        )
        .then_some(graph);
    }
    let rest = key.strip_prefix("admin/")?;
    let (family, graph) = rest.split_once('/')?;
    match family {
        "operator" => graph.rsplit_once('/').map(|(graph, _)| graph),
        "adoptions" | "promotions" | "anchors" => Some(graph),
        _ => None,
    }
}

/// The node of a key under `n/<x>/`.
#[cfg(test)]
pub(crate) fn node_of(key: &str) -> Option<&str> {
    key.strip_prefix("n/")?.split('/').next()
}

// ----- Values -----------------------------------------------------------------

/// What a node's record says about its custody of a graph.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Phase {
    /// The node holds the graph.
    Holding,
    /// The node handed the graph to `to` at epoch `at`, with confirmed
    /// position `position`; `receipt` is the signed receipt (ADR 0045
    /// decision 1).
    Handed {
        to: ClusterNodeId,
        at: Epoch,
        position: CutoverPosition,
        receipt: Receipt,
    },
    /// The graph was deleted; the tombstone keeps its justification
    /// (ADR 0045 decision 6).
    Tombstone,
}

/// A node's record for a graph, `n/<x>/graphs/<g>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Record {
    pub(crate) graph: GraphId,
    pub(crate) tenant: TenantId,
    pub(crate) record: String,
    pub(crate) created_at_ms: u64,
    pub(crate) state: GraphState,
    pub(crate) epoch: Epoch,
    /// The epoch at which the node received the graph: 0 for its creation,
    /// e + 1 for a handover at e or an operator record at e.
    pub(crate) received: Epoch,
    /// The receipt that justifies this record, for a received graph.
    pub(crate) receipt: Option<Receipt>,
    pub(crate) phase: Phase,
}

impl Record {
    /// The digest of the record body that a receipt binds (ADR 0045
    /// decision 4, field 12): what the destination copies.
    pub(crate) fn body_digest(&self) -> u64 {
        let mut hasher = DefaultHasher::new();
        (
            self.graph.as_str(),
            self.tenant.name(),
            self.record.as_str(),
            self.created_at_ms,
        )
            .hash(&mut hasher);
        hasher.finish()
    }
}

/// A migration record and its transfer token, `n/<src>/migrations/<g>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MigrationVal {
    pub(crate) record: MigrationRecord,
    pub(crate) token: TransferToken,
}

/// A move request recorded by the graph's holder, `n/<x>/moves/<g>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct MoveVal {
    pub(crate) request: MoveRequest,
    pub(crate) tenant: TenantId,
    pub(crate) bytes: u64,
    /// The holder's received epoch when it recorded the request: a request
    /// counts only during the tenure that recorded it.
    pub(crate) tenure: Epoch,
}

/// The destination's answer to a move request, `n/<d>/replies/<g>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Reply {
    Failed { request_id: u64, reason: String },
    Removed { request_id: u64 },
}

impl Reply {
    pub(crate) fn request_id(&self) -> u64 {
        match self {
            Self::Failed { request_id, .. } | Self::Removed { request_id } => *request_id,
        }
    }
}

/// A node's tenant counter (the number of the tenant's graphs it holds)
/// and its creation entries, `n/<x>/tenants/<t>`. Its modification
/// revision is also the stamp every creation in the tenant compares.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct TenantVal {
    pub(crate) graphs: u64,
    pub(crate) creations: Vec<CreationEntry>,
}

/// An operator record for a graph: adoption, promotion or anchor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct OperatorRecord {
    /// Adoption, promotion or anchor: one rule for all three.
    pub(crate) kind: OperatorKind,
    pub(crate) node: ClusterNodeId,
    /// Adoption and promotion: the epoch e taken over (the node's record is
    /// received at e + 1). Anchor: the received epoch itself minus one, so
    /// the same rule applies.
    pub(crate) epoch: Epoch,
    pub(crate) accept_data_loss: bool,
}

/// What an operator record is for. The reader treats every kind alike
/// (ADR 0047 decision 4); the kind is kept for audit. In this crate only
/// adoption writes one; the operator tool writes the others, and the gate
/// simulator models them.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) enum OperatorKind {
    /// Adoption of a lost owner's graph (ADR 0031).
    #[default]
    Adoption,
    /// Manual promotion of a replica (ADR 0042).
    Promotion,
    /// An anchor written before a key is revoked (ADR 0045 decision 3).
    Anchor,
}

/// How operator records are keyed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) enum OperatorRule {
    /// ADR 0047: one record per graph and epoch; earlier ones are kept.
    #[default]
    PerEpoch,
    /// ADR 0045 decision 2.3: one record per graph and kind, overwritten
    /// by the next one (the flaw the gate must catch).
    #[cfg(test)]
    PerGraph,
}

/// The state of a registered signing key (ADR 0045 decision 3). Only the
/// operator tool retires or revokes a key; in this crate only the gate
/// simulator models it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) enum KeyState {
    Active,
    Retired,
    Revoked,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Value {
    Mark,
    Record(Box<Record>),
    Claim(Epoch),
    Node(NodeRegistration),
    Migration(Box<MigrationVal>),
    Move(Box<MoveVal>),
    Reply(Box<Reply>),
    Tenant(Box<TenantVal>),
    Reservations(Vec<Reservation>),
    Drain(Drain),
    /// The liveness key of ADR 0043 (modelled by the gate simulator).
    #[cfg(test)]
    Alive(u64),
    Operator(OperatorRecord),
    Key(KeyState),
    Layout {
        version: u64,
        id: u64,
    },
}

// ----- Receipts ---------------------------------------------------------------

/// A signing key identifier.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct Kid(pub(crate) String);

/// The domain tag of a handover receipt (ADR 0045 decision 4, field 1).
pub(crate) const RECEIPT_DOMAIN: &str = "knotrel/v1/handover-receipt";

/// The signed payload of a handover receipt, in the order of ADR 0045
/// decision 4.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Payload {
    pub(crate) layout_id: u64,
    pub(crate) layout_version: u64,
    pub(crate) graph: GraphId,
    pub(crate) tenant: TenantId,
    pub(crate) source: ClusterNodeId,
    pub(crate) destination: ClusterNodeId,
    pub(crate) handed_epoch: Epoch,
    pub(crate) source_received: Epoch,
    pub(crate) move_id: u64,
    pub(crate) position: CutoverPosition,
    pub(crate) record_digest: u64,
    pub(crate) kid: Kid,
}

fn put_text(out: &mut Vec<u8>, text: &str) {
    let len = u32::try_from(text.len()).expect("receipt fields are bounded");
    out.extend_from_slice(&len.to_be_bytes());
    out.extend_from_slice(text.as_bytes());
}

impl Payload {
    /// The canonical encoding: fields in order, none optional, integers as
    /// unsigned 64-bit big-endian, text as a 32-bit big-endian length and
    /// its UTF-8 bytes. The local default tenant is encoded as the empty
    /// text, which no named tenant can be.
    pub(crate) fn canonical(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(256);
        put_text(&mut out, RECEIPT_DOMAIN);
        out.extend_from_slice(&self.layout_id.to_be_bytes());
        out.extend_from_slice(&self.layout_version.to_be_bytes());
        put_text(&mut out, self.graph.as_str());
        put_text(&mut out, self.tenant.name().unwrap_or(""));
        put_text(&mut out, self.source.as_str());
        put_text(&mut out, self.destination.as_str());
        out.extend_from_slice(&self.handed_epoch.get().to_be_bytes());
        out.extend_from_slice(&self.source_received.get().to_be_bytes());
        out.extend_from_slice(&self.move_id.to_be_bytes());
        out.extend_from_slice(&self.position.0.to_be_bytes());
        out.extend_from_slice(&self.record_digest.to_be_bytes());
        put_text(&mut out, &self.kid.0);
        out
    }
}

/// A signed receipt: the payload and the signer's tag over its canonical
/// encoding.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Receipt {
    pub(crate) payload: Payload,
    pub(crate) tag: u64,
}

/// The secrets of every signing key, as the hardware of each node would
/// hold them. Honest code verifies through it (standing in for a public
/// key check); only a [`Signer`] signs.
#[derive(Clone, Debug, Default)]
pub(crate) struct Keyring {
    secrets: BTreeMap<Kid, (ClusterNodeId, u64)>,
    /// A deliberate mutation of the reader rule, for checking that the
    /// gate catches it (tests only).
    pub(crate) mutation: Option<ReaderMutation>,
    /// How operator records are keyed (ADR 0047, or ADR 0045 in tests).
    pub(crate) operator_rule: OperatorRule,
}

/// A deliberate mutation of the reader rule.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ReaderMutation {
    /// Mutation 1: receipts are accepted without checking the signature.
    AcceptAnyReceipt,
    /// Mutation 2: the justified record with the highest epoch wins,
    /// instead of the highest received epoch.
    HighestEpochWins,
}

/// The capability to sign with one key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Signer {
    pub(crate) node: ClusterNodeId,
    pub(crate) kid: Kid,
    secret: u64,
}

fn tag(secret: u64, payload: &Payload) -> u64 {
    let mut hasher = DefaultHasher::new();
    secret.hash(&mut hasher);
    payload.canonical().hash(&mut hasher);
    hasher.finish()
}

impl Keyring {
    /// Generates the key `generation` of `node`, deterministically.
    pub(crate) fn generate(&mut self, node: &ClusterNodeId, generation: u64) -> Signer {
        let kid = Kid(format!("{node}.{generation}"));
        let mut hasher = DefaultHasher::new();
        ("knotrel-model-secret", node.as_str(), generation).hash(&mut hasher);
        let secret = hasher.finish();
        self.secrets.insert(kid.clone(), (node.clone(), secret));
        Signer {
            node: node.clone(),
            kid,
            secret,
        }
    }

    /// Whether `receipt`'s tag was made with the key its payload names, and
    /// that key belongs to the payload's source.
    pub(crate) fn verifies(&self, receipt: &Receipt) -> bool {
        if self.mutation == Some(ReaderMutation::AcceptAnyReceipt) {
            return true;
        }
        self.secrets
            .get(&receipt.payload.kid)
            .is_some_and(|(node, secret)| {
                *node == receipt.payload.source && tag(*secret, &receipt.payload) == receipt.tag
            })
    }
}

impl Signer {
    pub(crate) fn sign(&self, payload: Payload) -> Receipt {
        let tag = tag(self.secret, &payload);
        Receipt { payload, tag }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn graph_of_names_the_graph_of_operator_keys_of_both_rules() {
        let g = GraphId::new("g/1").unwrap();
        assert_eq!(graph_of(&operator_key(&g, Epoch::new(3))), Some("g/1"));
        assert_eq!(
            graph_of(&legacy_operator_key(OperatorKind::Anchor, &g)),
            Some("g/1")
        );
        assert_eq!(graph_of("admin/keys/a/k1"), None);
        assert_eq!(graph_of("n/a/node"), None);
    }

    fn payload(source: &str, kid: &Kid) -> Payload {
        Payload {
            layout_id: 7,
            layout_version: 2,
            graph: GraphId::new("g").unwrap(),
            tenant: TenantId::local_default(),
            source: ClusterNodeId::new(source).unwrap(),
            destination: ClusterNodeId::new("y").unwrap(),
            handed_epoch: Epoch::new(3),
            source_received: Epoch::new(1),
            move_id: 11,
            position: CutoverPosition(5),
            record_digest: 9,
            kid: kid.clone(),
        }
    }

    #[test]
    fn only_the_named_key_of_the_source_verifies() {
        let mut ring = Keyring::default();
        let n = ring.generate(&ClusterNodeId::new("n").unwrap(), 1);
        let a = ring.generate(&ClusterNodeId::new("a").unwrap(), 1);
        let genuine = n.sign(payload("n", &n.kid));
        assert!(ring.verifies(&genuine));
        // a signs a payload that claims n as source, with a's key or n's kid.
        assert!(!ring.verifies(&a.sign(payload("n", &a.kid))));
        assert!(!ring.verifies(&a.sign(payload("n", &n.kid))));
        // Any change of a field breaks the tag.
        let mut changed = genuine.clone();
        changed.payload.handed_epoch = Epoch::new(4);
        assert!(!ring.verifies(&changed));
    }

    #[test]
    fn keys_name_their_graph_and_node() {
        let x = ClusterNodeId::new("n1").unwrap();
        let g = GraphId::new("g1").unwrap();
        assert_eq!(graph_of(&graph_key(&x, &g)), Some("g1"));
        assert_eq!(graph_of(&operator_key(&g, Epoch::new(3))), Some("g1"));
        assert_eq!(
            graph_of(&operator_key(&GraphId::new("a/b").unwrap(), Epoch::ZERO)),
            Some("a/b")
        );
        assert_eq!(graph_of(&node_key(&x)), None);
        assert_eq!(node_of(&claim_key(&x, &g)), Some("n1"));
        let slashed = GraphId::new("a/b").unwrap();
        assert_eq!(graph_of(&migration_key(&x, &slashed)), Some("a/b"));
    }
}
