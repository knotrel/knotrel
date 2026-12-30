//! Keys and values of layout 2 in etcd
//! ([ADR 0037](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0037-per-node-write-isolation.md)
//! decision 1, [ADR 0045](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0045-signed-handover-receipts.md),
//! [ADR 0047](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0047-operator-records-by-epoch.md)).
//!
//! # Keys
//!
//! The shared layout-2 code ([`crate::layout2`]) names keys without the
//! cluster prefix, as in `n/<x>/graphs/<g>`. In etcd every key is the
//! configured prefix (default `/knotrel/`) followed by that name, with the
//! graph identifier and the tenant name percent-encoded as layout 1 does
//! (bytes outside `A-Z a-z 0-9 . _ ~ -` become `%XX`). A graph identifier may
//! contain `/`; encoded, it never does, so a key names one node, one family
//! and one graph. Node identifiers need no escape: they hold only ASCII
//! letters, digits, `.`, `_` and `-` ([`ClusterNodeId::new`]).
//!
//! | Name | etcd key under the prefix |
//! | --- | --- |
//! | `n/<x>/<family>/<g>` (graphs, claims, created, migrations, moves, replies) | `n/<x>/<family>/<pct g>` |
//! | `n/<x>/tenants/t:<name>`, `n/<x>/tenants/default` | `n/<x>/tenants/t:<pct name>`, `n/<x>/tenants/default` |
//! | `n/<x>/node`, `n/<x>/reservations`, `n/<x>/drain`, `n/<x>/alive` | unchanged |
//! | `admin/operator/<g>/<e>` | `admin/operator/<pct g>/<e, 20 digits>` |
//! | `admin/keys/<x>/<kid>`, `admin/layout`, `admin/members` | unchanged |
//!
//! Node `x`'s etcd role grants `readwrite` on `<prefix>n/<x>/` and `read` on
//! `<prefix>`; only root writes `<prefix>admin/`.
//!
//! # Values
//!
//! Every value is a JSON document with the format version `v` (1) and its
//! `kind`, so a value decodes the same whatever key it is stored under. A
//! value that does not decode, or decodes to an unknown kind, is
//! [`Value::Opaque`]: it exists (a creation still refuses a graph whose key
//! holds it), but no reader rule accepts it, as the model treats a value of
//! the wrong kind. Only `admin/` values, which only root writes, fail with
//! [`ControlPlaneError::Corrupt`] instead.
//!
//! Receipts carry an Ed25519 signature (64 bytes, base64) in production.
//! The symbolic tags of the model's simulation are encoded too, so model
//! traces replay against etcd unchanged (`layout2::replay`).

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};

use crate::error::ControlPlaneError;
use crate::etcd::codec::{
    base64_decode, base64_encode, decode_drain, decode_migration, decode_move, decode_node,
    decode_reservations, encode_drain, encode_migration, encode_move, encode_node,
    encode_reservations, hex,
};
use crate::ids::{ClusterNodeId, CreationKey, Epoch, GraphId, LeaseId, RequestDigest, TenantId};
use crate::layout2::values::{
    Digest, KeyState, Kid, MigrationVal, MoveVal, OperatorKind, OperatorRecord, Payload, Phase,
    Receipt, Record, Reply, Signature, TenantVal, Value,
};
use crate::model::{CreationEntry, CutoverPosition, GraphState, ReplicaAck, ReplicaSet};
use crate::token::TransferToken;

/// The value format version written by this build.
const VERSION: u32 = 1;

const HEX: &[u8; 16] = b"0123456789ABCDEF";

fn percent_encode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'~' | b'-') {
            out.push(char::from(byte));
        } else {
            out.push('%');
            out.push(char::from(HEX[usize::from(byte >> 4)]));
            out.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
    }
    out
}

fn percent_decode(text: &str) -> Option<String> {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let pair = text.get(index + 1..index + 3)?;
            out.push(u8::from_str_radix(pair, 16).ok()?);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// The node families whose last segment is a graph identifier.
const GRAPH_FAMILIES: [&str; 6] = [
    "graphs",
    "claims",
    "created",
    "migrations",
    "moves",
    "replies",
];

/// The etcd key of the layout-2 name `name`, under `prefix`. A name the
/// layout does not define keeps its text (nothing in this crate writes
/// one; it can only be compared or ranged over).
pub(crate) fn etcd_key(prefix: &str, name: &str) -> String {
    format!("{prefix}{}", encode_name(name))
}

fn encode_name(name: &str) -> String {
    if let Some(rest) = name.strip_prefix("n/")
        && let Some((node, rest)) = rest.split_once('/')
    {
        if let Some((family, graph)) = rest.split_once('/') {
            if GRAPH_FAMILIES.contains(&family) {
                return format!("n/{node}/{family}/{}", percent_encode(graph));
            }
            if family == "tenants"
                && let Some(tenant) = graph.strip_prefix("t:")
            {
                return format!("n/{node}/tenants/t:{}", percent_encode(tenant));
            }
        }
        return name.to_owned();
    }
    if let Some(rest) = name.strip_prefix("admin/operator/") {
        // The epoch is the last segment; an empty rest is the prefix of
        // every operator record.
        return match rest.rsplit_once('/') {
            Some((graph, epoch)) => format!("admin/operator/{}/{epoch}", percent_encode(graph)),
            None => format!("admin/operator/{}", percent_encode(rest)),
        };
    }
    name.to_owned()
}

/// The layout-2 name of an etcd key under `prefix`, or `None` for a key
/// outside it or a segment that does not decode.
pub(crate) fn name_of(prefix: &str, key: &str) -> Option<String> {
    let name = key.strip_prefix(prefix)?;
    if let Some(rest) = name.strip_prefix("n/")
        && let Some((node, rest)) = rest.split_once('/')
    {
        if let Some((family, graph)) = rest.split_once('/') {
            if GRAPH_FAMILIES.contains(&family) {
                return Some(format!("n/{node}/{family}/{}", percent_decode(graph)?));
            }
            if family == "tenants"
                && let Some(tenant) = graph.strip_prefix("t:")
            {
                return Some(format!("n/{node}/tenants/t:{}", percent_decode(tenant)?));
            }
        }
        return Some(name.to_owned());
    }
    if let Some(rest) = name.strip_prefix("admin/operator/")
        && let Some((graph, epoch)) = rest.rsplit_once('/')
    {
        return Some(format!("admin/operator/{}/{epoch}", percent_decode(graph)?));
    }
    Some(name.to_owned())
}

/// The name of the operator key that lists the provisioned nodes: the
/// node namespaces a reader reads (the model's etcd users).
pub(crate) const MEMBERS_NAME: &str = "admin/members";

// ----- Values -------------------------------------------------------------------

fn corrupt(key: &str, detail: impl Into<String>) -> ControlPlaneError {
    ControlPlaneError::Corrupt {
        key: key.to_owned(),
        detail: detail.into(),
    }
}

fn state_name(state: GraphState) -> &'static str {
    match state {
        GraphState::Loading => "loading",
        GraphState::Active => "active",
        GraphState::Deleting => "deleting",
    }
}

fn state_of(name: &str) -> Option<GraphState> {
    match name {
        "loading" => Some(GraphState::Loading),
        "active" => Some(GraphState::Active),
        "deleting" => Some(GraphState::Deleting),
        _ => None,
    }
}

fn tenant_of(name: Option<String>) -> Option<TenantId> {
    match name {
        None => Some(TenantId::local_default()),
        Some(name) => TenantId::named(name).ok(),
    }
}

#[derive(Serialize, Deserialize)]
struct PayloadDoc {
    layout_id: u64,
    layout_version: u64,
    graph: String,
    tenant: Option<String>,
    source: String,
    destination: String,
    handed_epoch: u64,
    source_received: u64,
    move_id: u64,
    position: u64,
    record_digest: String,
    kid: String,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SignatureDoc {
    Ed25519(String),
    Symbolic(u64),
}

#[derive(Serialize, Deserialize)]
struct ReceiptDoc {
    payload: PayloadDoc,
    signature: SignatureDoc,
}

fn receipt_doc(receipt: &Receipt) -> ReceiptDoc {
    let payload = &receipt.payload;
    ReceiptDoc {
        payload: PayloadDoc {
            layout_id: payload.layout_id,
            layout_version: payload.layout_version,
            graph: payload.graph.as_str().to_owned(),
            tenant: payload.tenant.name().map(str::to_owned),
            source: payload.source.as_str().to_owned(),
            destination: payload.destination.as_str().to_owned(),
            handed_epoch: payload.handed_epoch.get(),
            source_received: payload.source_received.get(),
            move_id: payload.move_id,
            position: payload.position.0,
            record_digest: hex(&payload.record_digest.0),
            kid: payload.kid.0.clone(),
        },
        signature: match &receipt.signature {
            Signature::Ed25519(bytes) => SignatureDoc::Ed25519(base64_encode(bytes)),
            Signature::Symbolic(tag) => SignatureDoc::Symbolic(*tag),
        },
    }
}

fn unhex32(text: &str) -> Option<[u8; 32]> {
    if text.len() != 64 {
        return None;
    }
    let mut out = [0_u8; 32];
    for (index, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(text.get(2 * index..2 * index + 2)?, 16).ok()?;
    }
    Some(out)
}

fn receipt_of(doc: ReceiptDoc) -> Option<Receipt> {
    let p = doc.payload;
    Some(Receipt {
        payload: Payload {
            layout_id: p.layout_id,
            layout_version: p.layout_version,
            graph: GraphId::new(p.graph).ok()?,
            tenant: tenant_of(p.tenant)?,
            source: ClusterNodeId::new(p.source).ok()?,
            destination: ClusterNodeId::new(p.destination).ok()?,
            handed_epoch: Epoch::new(p.handed_epoch),
            source_received: Epoch::new(p.source_received),
            move_id: p.move_id,
            position: CutoverPosition(p.position),
            record_digest: Digest(unhex32(&p.record_digest)?),
            kid: Kid(p.kid),
        },
        signature: match doc.signature {
            SignatureDoc::Ed25519(text) => Signature::Ed25519(base64_decode(&text)?),
            SignatureDoc::Symbolic(tag) => Signature::Symbolic(tag),
        },
    })
}

#[derive(Serialize, Deserialize)]
struct RecordDoc {
    graph: String,
    tenant: Option<String>,
    record: String,
    created_at_ms: u64,
    state: String,
    epoch: u64,
    received: u64,
    receipt: Option<ReceiptDoc>,
    phase: PhaseDoc,
    /// Left out of a graph without replication, whose record then reads
    /// and compares as one written by 1.8.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replica_set: Option<ReplicaSetDoc>,
}

#[derive(Serialize, Deserialize)]
struct ReplicaSetDoc {
    replicas: Vec<String>,
    /// Left out while no replica is being replaced.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    leaving: Vec<String>,
    in_sync: Vec<String>,
    ack: String,
    /// Present at level `in_sync` only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    min_in_sync: Option<u8>,
    epoch: u64,
}

fn replica_set_doc(set: &ReplicaSet) -> ReplicaSetDoc {
    let names = |nodes: &BTreeSet<ClusterNodeId>| {
        nodes.iter().map(|node| node.as_str().to_owned()).collect()
    };
    let (ack, min_in_sync) = match set.ack {
        ReplicaAck::InSync { min_in_sync } => ("in_sync", Some(min_in_sync)),
        ReplicaAck::Leader => ("leader", None),
    };
    ReplicaSetDoc {
        replicas: names(&set.replicas),
        leaving: names(&set.leaving),
        in_sync: names(&set.in_sync),
        ack: ack.to_owned(),
        min_in_sync,
        epoch: set.epoch.get(),
    }
}

fn replica_set_of(doc: ReplicaSetDoc) -> Option<ReplicaSet> {
    let nodes = |names: Vec<String>| {
        names
            .into_iter()
            .map(|name| ClusterNodeId::new(name).ok())
            .collect::<Option<BTreeSet<_>>>()
    };
    Some(ReplicaSet {
        leaving: nodes(doc.leaving)?,
        replicas: nodes(doc.replicas)?,
        in_sync: nodes(doc.in_sync)?,
        ack: match (doc.ack.as_str(), doc.min_in_sync) {
            ("in_sync", Some(min_in_sync)) => ReplicaAck::InSync { min_in_sync },
            ("leader", None) => ReplicaAck::Leader,
            _ => return None,
        },
        epoch: Epoch::new(doc.epoch),
    })
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[expect(
    clippy::large_enum_variant,
    reason = "the handed phase carries a receipt with its SHA-256 record digest; records are boxed in the store"
)]
enum PhaseDoc {
    Holding,
    Handed {
        to: String,
        at: u64,
        position: u64,
        receipt: ReceiptDoc,
    },
    Tombstone,
}

fn record_doc(record: &Record) -> RecordDoc {
    RecordDoc {
        graph: record.graph.as_str().to_owned(),
        tenant: record.tenant.name().map(str::to_owned),
        record: record.record.clone(),
        created_at_ms: record.created_at_ms,
        state: state_name(record.state).to_owned(),
        epoch: record.epoch.get(),
        received: record.received.get(),
        receipt: record.receipt.as_ref().map(receipt_doc),
        phase: match &record.phase {
            Phase::Holding => PhaseDoc::Holding,
            Phase::Handed {
                to,
                at,
                position,
                receipt,
            } => PhaseDoc::Handed {
                to: to.as_str().to_owned(),
                at: at.get(),
                position: position.0,
                receipt: receipt_doc(receipt),
            },
            Phase::Tombstone => PhaseDoc::Tombstone,
        },
        replica_set: record.replica_set.as_ref().map(replica_set_doc),
    }
}

fn record_of(doc: RecordDoc) -> Option<Record> {
    Some(Record {
        graph: GraphId::new(doc.graph).ok()?,
        tenant: tenant_of(doc.tenant)?,
        record: doc.record,
        created_at_ms: doc.created_at_ms,
        state: state_of(&doc.state)?,
        epoch: Epoch::new(doc.epoch),
        received: Epoch::new(doc.received),
        receipt: match doc.receipt {
            Some(receipt) => Some(receipt_of(receipt)?),
            None => None,
        },
        phase: match doc.phase {
            PhaseDoc::Holding => Phase::Holding,
            PhaseDoc::Handed {
                to,
                at,
                position,
                receipt,
            } => Phase::Handed {
                to: ClusterNodeId::new(to).ok()?,
                at: Epoch::new(at),
                position: CutoverPosition(position),
                receipt: receipt_of(receipt)?,
            },
            PhaseDoc::Tombstone => Phase::Tombstone,
        },
        replica_set: match doc.replica_set {
            Some(set) => Some(replica_set_of(set)?),
            None => None,
        },
    })
}

#[derive(Serialize, Deserialize)]
struct CreationDoc {
    tenant: Option<String>,
    key: String,
    digest: String,
    graph: String,
    created_at_ms: u64,
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    if !text.len().is_multiple_of(2) {
        return None;
    }
    (0..text.len() / 2)
        .map(|index| u8::from_str_radix(text.get(2 * index..2 * index + 2)?, 16).ok())
        .collect()
}

fn creation_of(doc: CreationDoc) -> Option<CreationEntry> {
    Some(CreationEntry {
        tenant: tenant_of(doc.tenant)?,
        key: CreationKey::new(doc.key).ok()?,
        digest: RequestDigest::new(unhex(&doc.digest)?).ok()?,
        graph: GraphId::new(doc.graph).ok()?,
        created_at_ms: doc.created_at_ms,
    })
}

fn kind_name(kind: OperatorKind) -> &'static str {
    match kind {
        OperatorKind::Adoption => "adoption",
        OperatorKind::Promotion => "promotion",
        OperatorKind::Anchor => "anchor",
    }
}

fn key_state_name(state: KeyState) -> &'static str {
    match state {
        KeyState::Active => "active",
        KeyState::Retired => "retired",
        KeyState::Revoked => "revoked",
    }
}

/// A key record's public key, for the keyring: present for an Ed25519
/// key, absent for the model's symbolic keys.
pub(crate) type PublicKey = Option<Vec<u8>>;

/// Encodes `value`. `public_key` is the Ed25519 public key of a key record
/// (ignored for other values).
pub(crate) fn encode(value: &Value, public_key: Option<&[u8]>) -> Vec<u8> {
    let doc = match value {
        Value::Mark => json!({"v": VERSION, "kind": "mark"}),
        Value::Record(record) => {
            json!({"v": VERSION, "kind": "record", "record": record_doc(record)})
        }
        Value::Claim(epoch) => json!({"v": VERSION, "kind": "claim", "epoch": epoch.get()}),
        Value::Node(registration) => json!({
            "v": VERSION,
            "kind": "node",
            "lease": registration.lease.get(),
            "registration": nested(&encode_node(registration)),
        }),
        Value::Migration(migration) => json!({
            "v": VERSION,
            "kind": "migration",
            "record": nested(&encode_migration(&migration.record)),
            "token": migration.token.expose_hex(),
        }),
        Value::Move(request) => json!({
            "v": VERSION,
            "kind": "move",
            "request": nested(&encode_move(&request.request)),
            "tenant": request.tenant.name(),
            "bytes": request.bytes,
            "tenure": request.tenure.get(),
        }),
        Value::Reply(reply) => match reply.as_ref() {
            Reply::Failed { request_id, reason } => json!({
                "v": VERSION, "kind": "reply", "request_id": request_id, "failed": reason,
            }),
            Reply::Removed { request_id } => json!({
                "v": VERSION, "kind": "reply", "request_id": request_id,
            }),
        },
        Value::Tenant(tenant) => json!({
            "v": VERSION,
            "kind": "tenant",
            "graphs": tenant.graphs,
            "creations": tenant.creations.iter().map(|entry| CreationDoc {
                tenant: entry.tenant.name().map(str::to_owned),
                key: entry.key.as_str().to_owned(),
                digest: hex(entry.digest.as_bytes()),
                graph: entry.graph.as_str().to_owned(),
                created_at_ms: entry.created_at_ms,
            }).collect::<Vec<_>>(),
        }),
        Value::Reservations(list) => json!({
            "v": VERSION, "kind": "reservations", "list": nested(&encode_reservations(list)),
        }),
        Value::Drain(drain) => json!({
            "v": VERSION, "kind": "drain", "drain": nested(&encode_drain(drain)),
        }),
        #[cfg(test)]
        Value::Alive(counter) => json!({"v": VERSION, "kind": "alive", "counter": counter}),
        Value::Operator(record) => json!({
            "v": VERSION,
            "kind": "operator",
            "op": kind_name(record.kind),
            "node": record.node.as_str(),
            "epoch": record.epoch.get(),
            "accept_data_loss": record.accept_data_loss,
        }),
        Value::Key(state) => match public_key {
            Some(public_key) => json!({
                "v": VERSION,
                "kind": "key",
                "alg": "ed25519",
                "public_key": base64_encode(public_key),
                "state": key_state_name(*state),
            }),
            None => json!({
                "v": VERSION, "kind": "key", "alg": "symbolic", "state": key_state_name(*state),
            }),
        },
        Value::Layout { version, id } => json!({
            "v": VERSION, "kind": "layout", "version": version, "id": id.to_string(),
        }),
        Value::Opaque(bytes) => return bytes.clone(),
    };
    serde_json::to_vec(&doc).expect("a JSON value always encodes")
}

/// A document produced by a layout-1 encoder, as a JSON value to nest.
fn nested(bytes: &[u8]) -> Json {
    serde_json::from_slice(bytes).expect("layout-1 encoders write JSON")
}

/// Decodes a value stored under `key` (for messages only). Never fails: a
/// value that does not decode is [`Value::Opaque`]. The second element is
/// the public key of an Ed25519 key record.
pub(crate) fn decode(key: &str, bytes: &[u8]) -> (Value, PublicKey) {
    match decode_doc(key, bytes) {
        Some(decoded) => decoded,
        None => (Value::Opaque(bytes.to_vec()), None),
    }
}

fn u64_of(doc: &Json, field: &str) -> Option<u64> {
    match doc.get(field)? {
        Json::String(text) => text.parse().ok(),
        other => other.as_u64(),
    }
}

fn bytes_of(doc: &Json, field: &str) -> Option<Vec<u8>> {
    serde_json::to_vec(doc.get(field)?).ok()
}

fn decode_doc(key: &str, bytes: &[u8]) -> Option<(Value, PublicKey)> {
    let doc: Json = serde_json::from_slice(bytes).ok()?;
    if u64_of(&doc, "v")? != u64::from(VERSION) {
        return None;
    }
    let value = match doc.get("kind")?.as_str()? {
        "mark" => Value::Mark,
        "record" => Value::Record(Box::new(record_of(
            serde_json::from_value(doc.get("record")?.clone()).ok()?,
        )?)),
        "claim" => Value::Claim(Epoch::new(u64_of(&doc, "epoch")?)),
        "node" => {
            let lease = LeaseId::new(u64_of(&doc, "lease")?);
            Value::Node(decode_node(key, &bytes_of(&doc, "registration")?, lease).ok()?)
        }
        "migration" => Value::Migration(Box::new(MigrationVal {
            record: decode_migration(key, &bytes_of(&doc, "record")?).ok()?,
            token: TransferToken::from_hex(doc.get("token")?.as_str()?).ok()?,
        })),
        "move" => Value::Move(Box::new(MoveVal {
            request: decode_move(key, &bytes_of(&doc, "request")?).ok()?,
            tenant: tenant_of(doc.get("tenant")?.as_str().map(str::to_owned))?,
            bytes: u64_of(&doc, "bytes")?,
            tenure: Epoch::new(u64_of(&doc, "tenure")?),
        })),
        "reply" => {
            let request_id = u64_of(&doc, "request_id")?;
            Value::Reply(Box::new(match doc.get("failed") {
                Some(reason) => Reply::Failed {
                    request_id,
                    reason: reason.as_str()?.to_owned(),
                },
                None => Reply::Removed { request_id },
            }))
        }
        "tenant" => {
            let creations: Vec<CreationDoc> =
                serde_json::from_value(doc.get("creations")?.clone()).ok()?;
            Value::Tenant(Box::new(TenantVal {
                graphs: u64_of(&doc, "graphs")?,
                creations: creations
                    .into_iter()
                    .map(creation_of)
                    .collect::<Option<_>>()?,
            }))
        }
        "reservations" => {
            Value::Reservations(decode_reservations(key, &bytes_of(&doc, "list")?).ok()?)
        }
        "drain" => Value::Drain(decode_drain(key, &bytes_of(&doc, "drain")?).ok()?),
        #[cfg(test)]
        "alive" => Value::Alive(u64_of(&doc, "counter")?),
        "operator" => Value::Operator(OperatorRecord {
            kind: match doc.get("op")?.as_str()? {
                "adoption" => OperatorKind::Adoption,
                "promotion" => OperatorKind::Promotion,
                "anchor" => OperatorKind::Anchor,
                _ => return None,
            },
            node: ClusterNodeId::new(doc.get("node")?.as_str()?).ok()?,
            epoch: Epoch::new(u64_of(&doc, "epoch")?),
            accept_data_loss: doc.get("accept_data_loss")?.as_bool()?,
        }),
        "key" => {
            let state = match doc.get("state")?.as_str()? {
                "active" => KeyState::Active,
                "retired" => KeyState::Retired,
                "revoked" => KeyState::Revoked,
                _ => return None,
            };
            let public_key = match doc.get("alg")?.as_str()? {
                "ed25519" => Some(base64_decode(doc.get("public_key")?.as_str()?)?),
                "symbolic" => None,
                _ => return None,
            };
            return Some((Value::Key(state), public_key));
        }
        "layout" => Value::Layout {
            version: u64_of(&doc, "version")?,
            id: u64_of(&doc, "id")?,
        },
        _ => return None,
    };
    Some((value, None))
}

/// The provisioned nodes listed by the members record.
pub(crate) fn encode_members(nodes: &[ClusterNodeId]) -> Vec<u8> {
    let nodes: Vec<&str> = nodes.iter().map(ClusterNodeId::as_str).collect();
    serde_json::to_vec(&json!({"v": VERSION, "kind": "members", "nodes": nodes}))
        .expect("a JSON value always encodes")
}

/// Decodes the members record; only root writes it, so a value that does
/// not decode is corrupt.
pub(crate) fn decode_members(
    key: &str,
    bytes: &[u8],
) -> Result<Vec<ClusterNodeId>, ControlPlaneError> {
    let doc: Json =
        serde_json::from_slice(bytes).map_err(|error| corrupt(key, error.to_string()))?;
    if u64_of(&doc, "v") != Some(u64::from(VERSION))
        || doc.get("kind").and_then(Json::as_str) != Some("members")
    {
        return Err(corrupt(key, "not a members record of version 1"));
    }
    let nodes = doc
        .get("nodes")
        .and_then(Json::as_array)
        .ok_or_else(|| corrupt(key, "missing node list"))?;
    let mut out = Vec::with_capacity(nodes.len());
    for node in nodes {
        let text = node
            .as_str()
            .ok_or_else(|| corrupt(key, "node is not text"))?;
        out.push(ClusterNodeId::new(text).map_err(|error| corrupt(key, error.to_string()))?);
    }
    out.sort();
    out.dedup();
    Ok(out)
}

/// The layout record's version and identifier. A value that is not a
/// layout record is corrupt (only root writes it).
pub(crate) fn decode_layout(key: &str, bytes: &[u8]) -> Result<(u64, u64), ControlPlaneError> {
    match decode_doc(key, bytes) {
        Some((Value::Layout { version, id }, _)) => Ok((version, id)),
        _ => Err(corrupt(key, "not a layout record of version 1")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_round_trip_through_etcd_keys() {
        let prefix = "/knotrel/";
        for name in [
            "n/n1/graphs/g",
            "n/n1/graphs/a/b c%",
            "n/n1/claims/g",
            "n/n1/created/g/x",
            "n/n1/migrations/g",
            "n/n1/moves/g",
            "n/n1/replies/g",
            "n/n1/tenants/t:acme/x",
            "n/n1/tenants/default",
            "n/n1/node",
            "n/n1/reservations",
            "n/n1/drain",
            "admin/operator/a/b/00000000000000000003",
            "admin/keys/n1/abc",
            "admin/layout",
            MEMBERS_NAME,
        ] {
            let key = etcd_key(prefix, name);
            assert_eq!(name_of(prefix, &key).as_deref(), Some(name), "{key}");
        }
        // An encoded graph never adds a `/`: the key names one graph.
        assert_eq!(
            etcd_key(prefix, "n/n1/graphs/a/b"),
            "/knotrel/n/n1/graphs/a%2Fb"
        );
        // Prefixes map to prefixes.
        assert_eq!(etcd_key(prefix, "n/n1/graphs/"), "/knotrel/n/n1/graphs/");
        assert_eq!(
            etcd_key(prefix, "admin/operator/"),
            "/knotrel/admin/operator/"
        );
        assert_eq!(name_of(prefix, "/other/n/n1/node"), None);
    }

    #[test]
    fn values_that_do_not_decode_are_opaque() {
        for bytes in [
            &b""[..],
            b"garbage",
            br#"{"v":2,"kind":"mark"}"#,
            br#"{"v":1,"kind":"x"}"#,
        ] {
            assert_eq!(decode("k", bytes).0, Value::Opaque(bytes.to_vec()));
        }
        assert_eq!(decode("k", br#"{"v":1,"kind":"mark"}"#).0, Value::Mark);
    }

    /// A graph without replication is stored as 1.8 stores it.
    #[test]
    fn a_replica_set_is_stored_only_for_a_replicated_graph() {
        let node = |name: &str| ClusterNodeId::new(name).unwrap();
        let mut record = Record {
            graph: GraphId::new("g").unwrap(),
            tenant: TenantId::local_default(),
            record: "{}".into(),
            created_at_ms: 5,
            state: GraphState::Active,
            epoch: Epoch::new(3),
            received: Epoch::new(1),
            receipt: None,
            phase: Phase::Holding,
            replica_set: None,
        };
        let plain = encode(&Value::Record(Box::new(record.clone())), None);
        assert!(!String::from_utf8(plain).unwrap().contains("replica_set"));
        for ack in [ReplicaAck::InSync { min_in_sync: 2 }, ReplicaAck::Leader] {
            record.replica_set = Some(ReplicaSet {
                leaving: BTreeSet::from([node("c")]),
                replicas: BTreeSet::from([node("b"), node("c")]),
                in_sync: BTreeSet::from([node("a"), node("b")]),
                ack,
                epoch: Epoch::new(3),
            });
            let value = Value::Record(Box::new(record.clone()));
            let bytes = encode(&value, None);
            assert_eq!(decode("k", &bytes).0, value);
            // An unknown level is not read as another one.
            let unknown = String::from_utf8(bytes)
                .unwrap()
                .replace("\"ack\":\"", "\"ack\":\"x");
            assert!(matches!(
                decode("k", unknown.as_bytes()).0,
                Value::Opaque(_)
            ));
        }
    }

    #[test]
    fn members_and_layout_records_decode_or_are_corrupt() {
        let a = ClusterNodeId::new("a").unwrap();
        let b = ClusterNodeId::new("b").unwrap();
        let bytes = encode_members(&[b.clone(), a.clone(), a.clone()]);
        assert_eq!(decode_members("m", &bytes).unwrap(), vec![a, b]);
        assert!(decode_members("m", b"{}").is_err());
        let layout = encode(
            &Value::Layout {
                version: 2,
                id: u64::MAX,
            },
            None,
        );
        assert_eq!(decode_layout("l", &layout).unwrap(), (2, u64::MAX));
        assert!(decode_layout("l", b"{\"v\":1,\"kind\":\"mark\"}").is_err());
    }
}
