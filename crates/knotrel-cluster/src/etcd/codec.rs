//! Key layout and value encoding of the etcd implementation.
//!
//! Every key starts with the configured prefix (default `/knotrel/`):
//!
//! | Key | Value | Lease |
//! | --- | --- | --- |
//! | `graphs/<graph>` | catalog entry | none |
//! | `index/<tenant hex>/<graph hex>` | empty: the tenant's listing index | none |
//! | `tenants/<tenant>` | graph count and creation entries | none |
//! | `claims/<graph>` | ownership claim | the owner's node lease |
//! | `migrations/<graph>` | migration record | none |
//! | `tokens/<graph>` | transfer token, 64 hex digits | none |
//! | `nodes/<node>` | node registration | the node's lease |
//! | `reservations/<node>` | capacity reservations held on the node | none |
//! | `moves/<graph>` | move request | none |
//! | `drains/<node>` | drain marker | none |
//!
//! `<graph>` is the graph identifier percent-encoded (bytes outside
//! `A-Z a-z 0-9 . _ ~ -` become `%XX`), so keys stay readable with
//! `etcdctl`; generated identifiers need no escape. `<tenant>` is `l` for the
//! local default tenant and `n` followed by the percent-encoded name for a
//! named one. The index uses lowercase hexadecimal instead, because hex
//! preserves byte order and the listing must follow identifier order.
//! Values are JSON documents with a format version field `v`, so a future
//! layout can be told apart.

use serde::{Deserialize, Serialize};

use crate::error::ControlPlaneError;
use crate::ids::{ClusterNodeId, CreationKey, Epoch, GraphId, LeaseId, RequestDigest, TenantId};
use crate::model::{
    CatalogEntry, Claim, CreationEntry, CutoverPosition, Drain, GraphState, MigrationRecord,
    MigrationState, MoveRequest, MoveRequestState, NodeRegistration, Reservation,
};
use crate::rules::TenantState;
use crate::token::TransferToken;

/// The value format version written by this build.
const VERSION: u32 = 1;

const HEX: &[u8; 16] = b"0123456789abcdef";

pub(crate) fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(char::from(HEX[usize::from(byte >> 4)]));
        out.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    out
}

fn unhex(text: &str) -> Option<Vec<u8>> {
    let digit = |byte: u8| match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    };
    let (pairs, rest) = text.as_bytes().as_chunks::<2>();
    if !rest.is_empty() {
        return None;
    }
    pairs
        .iter()
        .map(|[high, low]| Some((digit(*high)? << 4) | digit(*low)?))
        .collect()
}

fn percent_encode(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'~' | b'-') {
            out.push(char::from(byte));
        } else {
            out.push('%');
            out.push(char::from(HEX[usize::from(byte >> 4)].to_ascii_uppercase()));
            out.push(char::from(
                HEX[usize::from(byte & 0x0f)].to_ascii_uppercase(),
            ));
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
            let pair = text.get(index + 1..index + 3)?.to_ascii_lowercase();
            out.extend(unhex(&pair)?);
            index += 3;
        } else {
            out.push(bytes[index]);
            index += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// The base64 alphabet of RFC 4648, used by etcd's JSON gateway for bytes.
const BASE64: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

/// Standard base64 with padding (RFC 4648, section 4).
pub(crate) fn base64_encode(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b = [
            chunk[0],
            *chunk.get(1).unwrap_or(&0),
            *chunk.get(2).unwrap_or(&0),
        ];
        let n = (u32::from(b[0]) << 16) | (u32::from(b[1]) << 8) | u32::from(b[2]);
        for (position, shift) in [18, 12, 6, 0].into_iter().enumerate() {
            if position <= chunk.len() {
                out.push(char::from(BASE64[((n >> shift) & 0x3f) as usize]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// Decodes standard base64, with or without padding.
pub(crate) fn base64_decode(text: &str) -> Option<Vec<u8>> {
    let text = text.trim_end_matches('=');
    let mut out = Vec::with_capacity(text.len() * 3 / 4);
    let mut buffer = 0_u32;
    let mut bits = 0;
    for byte in text.bytes() {
        let value = BASE64.iter().position(|&c| c == byte)?;
        buffer = (buffer << 6) | u32::try_from(value).ok()?;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(u8::try_from((buffer >> bits) & 0xff).ok()?);
        }
    }
    Some(out)
}

/// The kinds of keys this crate stores.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) enum Key {
    Entry(GraphId),
    Claim(GraphId),
    Migration(GraphId),
    Token(GraphId),
    Node(ClusterNodeId),
    Tenant(TenantId),
    Index(TenantId, GraphId),
    Reservations(ClusterNodeId),
    Move(GraphId),
    Drain(ClusterNodeId),
}

/// The key layout under one prefix.
#[derive(Clone, Debug)]
pub(crate) struct Layout {
    prefix: String,
}

fn tenant_segment(tenant: &TenantId) -> String {
    match tenant.name() {
        None => "l".to_owned(),
        Some(name) => format!("n{}", percent_encode(name)),
    }
}

fn tenant_hex(tenant: &TenantId) -> String {
    match tenant.name() {
        None => "l".to_owned(),
        Some(name) => format!("n{}", hex(name.as_bytes())),
    }
}

impl Layout {
    /// A layout under `prefix`, which ends with `/`.
    pub(crate) fn new(prefix: &str) -> Self {
        Self {
            prefix: prefix.to_owned(),
        }
    }

    pub(crate) fn prefix(&self) -> &str {
        &self.prefix
    }

    pub(crate) fn key(&self, key: &Key) -> String {
        let p = &self.prefix;
        match key {
            Key::Entry(graph) => format!("{p}graphs/{}", percent_encode(graph.as_str())),
            Key::Claim(graph) => format!("{p}claims/{}", percent_encode(graph.as_str())),
            Key::Migration(graph) => format!("{p}migrations/{}", percent_encode(graph.as_str())),
            Key::Token(graph) => format!("{p}tokens/{}", percent_encode(graph.as_str())),
            Key::Node(node) => format!("{p}nodes/{node}"),
            Key::Tenant(tenant) => format!("{p}tenants/{}", tenant_segment(tenant)),
            Key::Reservations(node) => format!("{p}reservations/{node}"),
            Key::Move(graph) => format!("{p}moves/{}", percent_encode(graph.as_str())),
            Key::Drain(node) => format!("{p}drains/{node}"),
            Key::Index(tenant, graph) => format!(
                "{p}index/{}/{}",
                tenant_hex(tenant),
                hex(graph.as_str().as_bytes())
            ),
        }
    }

    /// The prefix of a tenant's index keys.
    pub(crate) fn index_prefix(&self, tenant: &TenantId) -> String {
        format!("{}index/{}/", self.prefix, tenant_hex(tenant))
    }

    /// The graph of an index key under `index_prefix`.
    pub(crate) fn index_graph(&self, index_prefix: &str, key: &str) -> Option<GraphId> {
        let bytes = unhex(key.strip_prefix(index_prefix)?)?;
        GraphId::new(String::from_utf8(bytes).ok()?).ok()
    }

    /// The prefix of every key of one kind, for watches: `graphs/`,
    /// `claims/`, `migrations/` or `nodes/`.
    pub(crate) fn kind_prefix(&self, kind: &str) -> String {
        format!("{}{kind}/", self.prefix)
    }

    /// Parses a watched key into the kind of value it holds. Keys of other
    /// kinds (tenants, index, tokens, reservations, moves, drains) give
    /// `None`.
    pub(crate) fn parse(&self, key: &str) -> Option<Key> {
        let rest = key.strip_prefix(&self.prefix)?;
        let (kind, name) = rest.split_once('/')?;
        match kind {
            "graphs" => Some(Key::Entry(GraphId::new(percent_decode(name)?).ok()?)),
            "claims" => Some(Key::Claim(GraphId::new(percent_decode(name)?).ok()?)),
            "migrations" => Some(Key::Migration(GraphId::new(percent_decode(name)?).ok()?)),
            "nodes" => Some(Key::Node(ClusterNodeId::new(name).ok()?)),
            _ => None,
        }
    }

    /// Parses any key of this layout into its kind, the inverse of
    /// [`Self::key`]; `None` for a key outside the prefix, of no kind this
    /// layout stores, or whose segments do not decode (the layout upgrade of
    /// ADR 0037 decision 9 refuses such keys).
    pub(crate) fn parse_any(&self, key: &str) -> Option<Key> {
        let rest = key.strip_prefix(&self.prefix)?;
        let (kind, name) = rest.split_once('/')?;
        let graph = || GraphId::new(percent_decode(name)?).ok();
        let node = || ClusterNodeId::new(name).ok();
        match kind {
            "graphs" => Some(Key::Entry(graph()?)),
            "claims" => Some(Key::Claim(graph()?)),
            "migrations" => Some(Key::Migration(graph()?)),
            "tokens" => Some(Key::Token(graph()?)),
            "moves" => Some(Key::Move(graph()?)),
            "nodes" => Some(Key::Node(node()?)),
            "reservations" => Some(Key::Reservations(node()?)),
            "drains" => Some(Key::Drain(node()?)),
            "tenants" => Some(Key::Tenant(tenant_of_segment(name, percent_decode)?)),
            "index" => {
                let (tenant, graph) = name.split_once('/')?;
                let tenant = tenant_of_segment(tenant, |hex| String::from_utf8(unhex(hex)?).ok())?;
                let graph = GraphId::new(String::from_utf8(unhex(graph)?).ok()?).ok()?;
                Some(Key::Index(tenant, graph))
            }
            _ => None,
        }
    }
}

/// The tenant of a key segment: `l` for the local default tenant, `n` and
/// the name, encoded with `decode`, for a named one.
fn tenant_of_segment(segment: &str, decode: impl Fn(&str) -> Option<String>) -> Option<TenantId> {
    if segment == "l" {
        return Some(TenantId::local_default());
    }
    TenantId::named(decode(segment.strip_prefix('n')?)?).ok()
}

/// The smallest key after every key that starts with `prefix` (etcd's
/// `range_end` for a prefix).
///
/// UTF-8 text never holds the byte `0xff`, so incrementing the last byte
/// never overflows. Prefixes are never empty: [`EtcdControlPlane::connect`](super::EtcdControlPlane::connect)
/// requires them to start with `/`.
pub(crate) fn prefix_end(prefix: &str) -> Vec<u8> {
    let mut end = prefix.as_bytes().to_vec();
    let last = end.len() - 1;
    end[last] += 1;
    end
}

// ----- Values -------------------------------------------------------------------

fn corrupt(key: &str, detail: impl Into<String>) -> ControlPlaneError {
    ControlPlaneError::Corrupt {
        key: key.to_owned(),
        detail: detail.into(),
    }
}

fn check_version(key: &str, version: u32) -> Result<(), ControlPlaneError> {
    if version == VERSION {
        Ok(())
    } else {
        Err(corrupt(key, format!("unsupported value version {version}")))
    }
}

fn parse<'a, T: Deserialize<'a>>(key: &str, value: &'a [u8]) -> Result<T, ControlPlaneError> {
    serde_json::from_slice(value).map_err(|error| corrupt(key, error.to_string()))
}

fn field<T>(key: &str, result: Result<T, ControlPlaneError>) -> Result<T, ControlPlaneError> {
    // The identifier constructors fail only with `Invalid`.
    result.map_err(|error| corrupt(key, error.to_string()))
}

#[derive(Serialize, Deserialize)]
struct EntryDoc {
    v: u32,
    graph: String,
    tenant: Option<String>,
    record: String,
    owner: String,
    epoch: u64,
    state: String,
    created_at_ms: u64,
}

pub(crate) fn encode_entry(entry: &CatalogEntry) -> Vec<u8> {
    let doc = EntryDoc {
        v: VERSION,
        graph: entry.graph.as_str().to_owned(),
        tenant: entry.tenant.name().map(str::to_owned),
        record: entry.record.clone(),
        owner: entry.owner.as_str().to_owned(),
        epoch: entry.epoch.get(),
        state: match entry.state {
            GraphState::Loading => "loading",
            GraphState::Active => "active",
            GraphState::Deleting => "deleting",
        }
        .to_owned(),
        created_at_ms: entry.created_at_ms,
    };
    serde_json::to_vec(&doc).expect("a catalog entry always encodes")
}

fn tenant_of(key: &str, name: Option<String>) -> Result<TenantId, ControlPlaneError> {
    match name {
        None => Ok(TenantId::local_default()),
        Some(name) => field(key, TenantId::named(name)),
    }
}

pub(crate) fn decode_entry(key: &str, value: &[u8]) -> Result<CatalogEntry, ControlPlaneError> {
    let doc: EntryDoc = parse(key, value)?;
    check_version(key, doc.v)?;
    Ok(CatalogEntry {
        graph: field(key, GraphId::new(doc.graph))?,
        tenant: tenant_of(key, doc.tenant)?,
        record: doc.record,
        owner: field(key, ClusterNodeId::new(doc.owner))?,
        epoch: Epoch::new(doc.epoch),
        state: match doc.state.as_str() {
            "loading" => GraphState::Loading,
            "active" => GraphState::Active,
            "deleting" => GraphState::Deleting,
            other => return Err(corrupt(key, format!("unknown graph state {other:?}"))),
        },
        created_at_ms: doc.created_at_ms,
        replica_set: None,
    })
}

#[derive(Serialize, Deserialize)]
struct ClaimDoc {
    v: u32,
    graph: String,
    owner: String,
    epoch: u64,
}

pub(crate) fn encode_claim(claim: &Claim) -> Vec<u8> {
    let doc = ClaimDoc {
        v: VERSION,
        graph: claim.graph.as_str().to_owned(),
        owner: claim.owner.as_str().to_owned(),
        epoch: claim.epoch.get(),
    };
    serde_json::to_vec(&doc).expect("a claim always encodes")
}

/// A claim; its lease is the key's lease.
pub(crate) fn decode_claim(
    key: &str,
    value: &[u8],
    lease: LeaseId,
) -> Result<Claim, ControlPlaneError> {
    let doc: ClaimDoc = parse(key, value)?;
    check_version(key, doc.v)?;
    Ok(Claim {
        graph: field(key, GraphId::new(doc.graph))?,
        owner: field(key, ClusterNodeId::new(doc.owner))?,
        epoch: Epoch::new(doc.epoch),
        lease,
    })
}

#[derive(Serialize, Deserialize)]
struct MigrationDoc {
    v: u32,
    graph: String,
    source: String,
    destination: String,
    epoch: u64,
    state: String,
    position: Option<u64>,
}

pub(crate) fn encode_migration(record: &MigrationRecord) -> Vec<u8> {
    let (state, position) = match record.state {
        MigrationState::Copying => ("copying", None),
        MigrationState::Cutover { position } => ("cutover", Some(position.0)),
        MigrationState::Committed { position } => ("committed", Some(position.0)),
        MigrationState::Aborted => ("aborted", None),
    };
    let doc = MigrationDoc {
        v: VERSION,
        graph: record.graph.as_str().to_owned(),
        source: record.source.as_str().to_owned(),
        destination: record.destination.as_str().to_owned(),
        epoch: record.epoch.get(),
        state: state.to_owned(),
        position,
    };
    serde_json::to_vec(&doc).expect("a migration record always encodes")
}

pub(crate) fn decode_migration(
    key: &str,
    value: &[u8],
) -> Result<MigrationRecord, ControlPlaneError> {
    let doc: MigrationDoc = parse(key, value)?;
    check_version(key, doc.v)?;
    let position = || {
        doc.position
            .map(CutoverPosition)
            .ok_or_else(|| corrupt(key, "missing cutover position"))
    };
    let state = match doc.state.as_str() {
        "copying" => MigrationState::Copying,
        "cutover" => MigrationState::Cutover {
            position: position()?,
        },
        "committed" => MigrationState::Committed {
            position: position()?,
        },
        "aborted" => MigrationState::Aborted,
        other => return Err(corrupt(key, format!("unknown migration state {other:?}"))),
    };
    Ok(MigrationRecord {
        graph: field(key, GraphId::new(doc.graph.clone()))?,
        source: field(key, ClusterNodeId::new(doc.source.clone()))?,
        destination: field(key, ClusterNodeId::new(doc.destination.clone()))?,
        epoch: Epoch::new(doc.epoch),
        state,
    })
}

pub(crate) fn decode_token(key: &str, value: &[u8]) -> Result<TransferToken, ControlPlaneError> {
    let text = std::str::from_utf8(value).map_err(|_| corrupt(key, "token is not text"))?;
    field(key, TransferToken::from_hex(text))
}

#[derive(Serialize, Deserialize)]
struct NodeDoc {
    v: u32,
    node: String,
    client_url: String,
    internal_url: String,
    advertised: String,
}

pub(crate) fn encode_node(registration: &NodeRegistration) -> Vec<u8> {
    let doc = NodeDoc {
        v: VERSION,
        node: registration.node.as_str().to_owned(),
        client_url: registration.client_url.clone(),
        internal_url: registration.internal_url.clone(),
        advertised: registration.advertised.clone(),
    };
    serde_json::to_vec(&doc).expect("a registration always encodes")
}

/// A registration; its lease is the key's lease.
pub(crate) fn decode_node(
    key: &str,
    value: &[u8],
    lease: LeaseId,
) -> Result<NodeRegistration, ControlPlaneError> {
    let doc: NodeDoc = parse(key, value)?;
    check_version(key, doc.v)?;
    Ok(NodeRegistration {
        node: field(key, ClusterNodeId::new(doc.node))?,
        lease,
        client_url: doc.client_url,
        internal_url: doc.internal_url,
        advertised: doc.advertised,
    })
}

#[derive(Serialize, Deserialize)]
struct CreationDoc {
    key: String,
    digest: String,
    graph: String,
    created_at_ms: u64,
}

#[derive(Serialize, Deserialize)]
struct TenantDoc {
    v: u32,
    graphs: u64,
    creations: Vec<CreationDoc>,
}

pub(crate) fn encode_tenant(state: &TenantState) -> Vec<u8> {
    let doc = TenantDoc {
        v: VERSION,
        graphs: state.graphs,
        creations: state
            .creations
            .iter()
            .map(|entry| CreationDoc {
                key: entry.key.as_str().to_owned(),
                digest: hex(entry.digest.as_bytes()),
                graph: entry.graph.as_str().to_owned(),
                created_at_ms: entry.created_at_ms,
            })
            .collect(),
    };
    serde_json::to_vec(&doc).expect("a tenant state always encodes")
}

pub(crate) fn decode_tenant(
    key: &str,
    value: &[u8],
    tenant: &TenantId,
) -> Result<TenantState, ControlPlaneError> {
    let doc: TenantDoc = parse(key, value)?;
    check_version(key, doc.v)?;
    let creations = doc
        .creations
        .into_iter()
        .map(|entry| {
            let digest = unhex(&entry.digest).ok_or_else(|| corrupt(key, "digest is not hex"))?;
            Ok(CreationEntry {
                tenant: tenant.clone(),
                key: field(key, CreationKey::new(entry.key))?,
                digest: field(key, RequestDigest::new(digest))?,
                graph: field(key, GraphId::new(entry.graph))?,
                created_at_ms: entry.created_at_ms,
            })
        })
        .collect::<Result<_, ControlPlaneError>>()?;
    Ok(TenantState {
        graphs: doc.graphs,
        creations,
    })
}

#[derive(Serialize, Deserialize)]
struct ReservationDoc {
    graph: String,
    tenant: Option<String>,
    bytes: u64,
    created_at_ms: u64,
}

#[derive(Serialize, Deserialize)]
struct ReservationsDoc {
    v: u32,
    reservations: Vec<ReservationDoc>,
}

pub(crate) fn encode_reservations(reservations: &[Reservation]) -> Vec<u8> {
    let doc = ReservationsDoc {
        v: VERSION,
        reservations: reservations
            .iter()
            .map(|reservation| ReservationDoc {
                graph: reservation.graph.as_str().to_owned(),
                tenant: reservation.tenant.name().map(str::to_owned),
                bytes: reservation.bytes,
                created_at_ms: reservation.created_at_ms,
            })
            .collect(),
    };
    serde_json::to_vec(&doc).expect("reservations always encode")
}

pub(crate) fn decode_reservations(
    key: &str,
    value: &[u8],
) -> Result<Vec<Reservation>, ControlPlaneError> {
    let doc: ReservationsDoc = parse(key, value)?;
    check_version(key, doc.v)?;
    doc.reservations
        .into_iter()
        .map(|reservation| {
            Ok(Reservation {
                graph: field(key, GraphId::new(reservation.graph))?,
                tenant: tenant_of(key, reservation.tenant)?,
                bytes: reservation.bytes,
                created_at_ms: reservation.created_at_ms,
            })
        })
        .collect()
}

#[derive(Serialize, Deserialize)]
struct MoveDoc {
    v: u32,
    graph: String,
    source: String,
    destination: String,
    requested_at_ms: u64,
    state: String,
    reason: Option<String>,
}

pub(crate) fn encode_move(request: &MoveRequest) -> Vec<u8> {
    let reason = match &request.state {
        MoveRequestState::Pending => None,
        MoveRequestState::Failed { reason } => Some(reason.clone()),
    };
    let doc = MoveDoc {
        v: VERSION,
        graph: request.graph.as_str().to_owned(),
        source: request.source.as_str().to_owned(),
        destination: request.destination.as_str().to_owned(),
        requested_at_ms: request.requested_at_ms,
        state: request.state.name().to_owned(),
        reason,
    };
    serde_json::to_vec(&doc).expect("a move request always encodes")
}

pub(crate) fn decode_move(key: &str, value: &[u8]) -> Result<MoveRequest, ControlPlaneError> {
    let doc: MoveDoc = parse(key, value)?;
    check_version(key, doc.v)?;
    let state = match (doc.state.as_str(), doc.reason) {
        ("pending", None) => MoveRequestState::Pending,
        ("failed", Some(reason)) => MoveRequestState::Failed { reason },
        (other, _) => {
            return Err(corrupt(
                key,
                format!("invalid move request state {other:?}"),
            ));
        }
    };
    Ok(MoveRequest {
        graph: field(key, GraphId::new(doc.graph))?,
        source: field(key, ClusterNodeId::new(doc.source))?,
        destination: field(key, ClusterNodeId::new(doc.destination))?,
        requested_at_ms: doc.requested_at_ms,
        state,
    })
}

#[derive(Serialize, Deserialize)]
struct DrainDoc {
    v: u32,
    node: String,
    force: bool,
    requested_at_ms: u64,
}

pub(crate) fn encode_drain(drain: &Drain) -> Vec<u8> {
    let doc = DrainDoc {
        v: VERSION,
        node: drain.node.as_str().to_owned(),
        force: drain.force,
        requested_at_ms: drain.requested_at_ms,
    };
    serde_json::to_vec(&doc).expect("a drain always encodes")
}

pub(crate) fn decode_drain(key: &str, value: &[u8]) -> Result<Drain, ControlPlaneError> {
    let doc: DrainDoc = parse(key, value)?;
    check_version(key, doc.v)?;
    Ok(Drain {
        node: field(key, ClusterNodeId::new(doc.node))?,
        force: doc.force,
        requested_at_ms: doc.requested_at_ms,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_round_trips_and_matches_rfc_4648_vectors() {
        for (plain, encoded) in [
            ("", ""),
            ("f", "Zg=="),
            ("fo", "Zm8="),
            ("foo", "Zm9v"),
            ("foob", "Zm9vYg=="),
            ("fooba", "Zm9vYmE="),
            ("foobar", "Zm9vYmFy"),
        ] {
            assert_eq!(base64_encode(plain.as_bytes()), encoded);
            assert_eq!(base64_decode(encoded).unwrap(), plain.as_bytes());
        }
        let bytes: Vec<u8> = (0..=255).collect();
        assert_eq!(base64_decode(&base64_encode(&bytes)).unwrap(), bytes);
        assert_eq!(
            base64_decode("Zm9vYg").unwrap(),
            b"foob",
            "padding is optional"
        );
        assert_eq!(base64_decode("Zm9v!"), None);
    }

    #[test]
    fn keys_are_readable_parse_back_and_escape_separators() {
        let layout = Layout::new("/knotrel/");
        let graph = GraphId::new("g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90").unwrap();
        let key = layout.key(&Key::Entry(graph.clone()));
        assert_eq!(
            key,
            "/knotrel/graphs/g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90"
        );
        assert_eq!(layout.parse(&key), Some(Key::Entry(graph)));
        let odd = GraphId::new("a/b%c é").unwrap();
        let key = layout.key(&Key::Claim(odd.clone()));
        assert_eq!(key, "/knotrel/claims/a%2Fb%25c%20%C3%A9");
        assert_eq!(layout.parse(&key), Some(Key::Claim(odd)));
        let node = ClusterNodeId::new("n-1").unwrap();
        assert_eq!(
            layout.parse(&layout.key(&Key::Node(node.clone()))),
            Some(Key::Node(node))
        );
        assert_eq!(layout.parse("/knotrel/tenants/l"), None);
        let reservations = layout.key(&Key::Reservations(ClusterNodeId::new("n-1").unwrap()));
        assert_eq!(reservations, "/knotrel/reservations/n-1");
        assert_eq!(layout.parse(&reservations), None);
        let moves = layout.key(&Key::Move(GraphId::new("g/1").unwrap()));
        assert_eq!(moves, "/knotrel/moves/g%2F1");
        assert_eq!(layout.parse(&moves), None);
        let drains = layout.key(&Key::Drain(ClusterNodeId::new("n-1").unwrap()));
        assert_eq!(drains, "/knotrel/drains/n-1");
        assert_eq!(layout.parse(&drains), None);
        assert_eq!(layout.parse("/other/graphs/g"), None);
        assert_eq!(
            layout.key(&Key::Tenant(TenantId::local_default())),
            "/knotrel/tenants/l"
        );
        assert_eq!(
            layout.key(&Key::Tenant(TenantId::named("a b").unwrap())),
            "/knotrel/tenants/na%20b"
        );
    }

    #[test]
    fn index_keys_follow_identifier_order_and_parse_back() {
        let layout = Layout::new("/k/");
        let tenant = TenantId::named("acme").unwrap();
        let mut ids = ["g_b", "g_a/x", "g_a", "g_a%", "g_~"].map(|id| GraphId::new(id).unwrap());
        let mut keys: Vec<String> = ids
            .iter()
            .map(|graph| layout.key(&Key::Index(tenant.clone(), graph.clone())))
            .collect();
        ids.sort();
        keys.sort();
        let prefix = layout.index_prefix(&tenant);
        let parsed: Vec<GraphId> = keys
            .iter()
            .map(|key| layout.index_graph(&prefix, key).unwrap())
            .collect();
        assert_eq!(parsed, ids);
        assert_ne!(
            layout.index_prefix(&TenantId::local_default()),
            layout.index_prefix(&TenantId::named("l").unwrap())
        );
    }

    #[test]
    fn every_kind_of_key_parses_back() {
        let layout = Layout::new("/knotrel/");
        let graph = GraphId::new("a/b%c é").unwrap();
        let node = ClusterNodeId::new("n-1").unwrap();
        let named = TenantId::named("acme corp/é").unwrap();
        for key in [
            Key::Entry(graph.clone()),
            Key::Claim(graph.clone()),
            Key::Migration(graph.clone()),
            Key::Token(graph.clone()),
            Key::Move(graph.clone()),
            Key::Node(node.clone()),
            Key::Reservations(node.clone()),
            Key::Drain(node.clone()),
            Key::Tenant(TenantId::local_default()),
            Key::Tenant(named.clone()),
            Key::Index(TenantId::local_default(), graph.clone()),
            Key::Index(named.clone(), graph.clone()),
        ] {
            assert_eq!(layout.parse_any(&layout.key(&key)), Some(key));
        }
        for unknown in [
            "/knotrel/admin/etcd-auth",
            "/knotrel/n/n1/graphs/g",
            "/knotrel/graphs",
            "/knotrel/tenants/x",
            "/knotrel/index/l/zz",
            "/knotrel/nodes/not valid",
            "/other/graphs/g",
        ] {
            assert_eq!(layout.parse_any(unknown), None, "{unknown}");
        }
    }

    #[test]
    fn prefix_end_is_the_next_key() {
        assert_eq!(prefix_end("/k/"), b"/k0");
        assert_eq!(prefix_end("a\u{7f}"), b"a\x80");
    }

    #[test]
    fn values_round_trip() {
        let graph = GraphId::new("g_1").unwrap();
        let node = ClusterNodeId::new("n1").unwrap();
        let entry = CatalogEntry {
            graph: graph.clone(),
            tenant: TenantId::named("acme").unwrap(),
            record: "{\"name\":\"x\"}".into(),
            owner: node.clone(),
            epoch: Epoch::new(u64::MAX),
            state: GraphState::Deleting,
            created_at_ms: 7,
            replica_set: None,
        };
        assert_eq!(decode_entry("k", &encode_entry(&entry)).unwrap(), entry);
        for state in [GraphState::Loading, GraphState::Active] {
            let entry = CatalogEntry {
                state,
                ..entry.clone()
            };
            assert_eq!(decode_entry("k", &encode_entry(&entry)).unwrap(), entry);
        }
        let claim = Claim {
            graph: graph.clone(),
            owner: node.clone(),
            epoch: Epoch::new(3),
            lease: LeaseId::new(99),
        };
        assert_eq!(
            decode_claim("k", &encode_claim(&claim), LeaseId::new(99)).unwrap(),
            claim
        );
        for state in [
            MigrationState::Copying,
            MigrationState::Cutover {
                position: CutoverPosition(5),
            },
            MigrationState::Committed {
                position: CutoverPosition(u64::MAX),
            },
            MigrationState::Aborted,
        ] {
            let record = MigrationRecord {
                graph: graph.clone(),
                source: node.clone(),
                destination: ClusterNodeId::new("n2").unwrap(),
                epoch: Epoch::new(1),
                state,
            };
            assert_eq!(
                decode_migration("k", &encode_migration(&record)).unwrap(),
                record
            );
        }
        let registration = NodeRegistration {
            node: node.clone(),
            lease: LeaseId::new(4),
            client_url: "https://n1:8080".into(),
            internal_url: "http://n1:9090".into(),
            advertised: "{}".into(),
        };
        assert_eq!(
            decode_node("k", &encode_node(&registration), LeaseId::new(4)).unwrap(),
            registration
        );
        let tenant = TenantId::local_default();
        let state = TenantState {
            graphs: 2,
            creations: vec![CreationEntry {
                tenant: tenant.clone(),
                key: CreationKey::new("k1").unwrap(),
                digest: RequestDigest::new([0xab; 32]).unwrap(),
                graph,
                created_at_ms: 11,
            }],
        };
        assert_eq!(
            decode_tenant("k", &encode_tenant(&state), &tenant).unwrap(),
            state
        );
        let reservations = vec![
            Reservation {
                graph: GraphId::new("g_1").unwrap(),
                tenant: TenantId::local_default(),
                bytes: 0,
                created_at_ms: 3,
            },
            Reservation {
                graph: GraphId::new("g_2").unwrap(),
                tenant: TenantId::named("acme").unwrap(),
                bytes: u64::MAX,
                created_at_ms: 4,
            },
        ];
        assert_eq!(
            decode_reservations("k", &encode_reservations(&reservations)).unwrap(),
            reservations
        );
        let mut request = MoveRequest {
            graph: GraphId::new("g_1").unwrap(),
            source: node.clone(),
            destination: ClusterNodeId::new("n2").unwrap(),
            requested_at_ms: 5,
            state: MoveRequestState::Pending,
        };
        assert_eq!(decode_move("k", &encode_move(&request)).unwrap(), request);
        request.state = MoveRequestState::Failed {
            reason: "no room".into(),
        };
        assert_eq!(decode_move("k", &encode_move(&request)).unwrap(), request);
        let drain = Drain {
            node: node.clone(),
            force: true,
            requested_at_ms: 9,
        };
        assert_eq!(decode_drain("k", &encode_drain(&drain)).unwrap(), drain);
    }

    #[test]
    fn invalid_values_are_reported_as_corrupt() {
        assert!(matches!(
            decode_entry("k", b"not json"),
            Err(ControlPlaneError::Corrupt { .. })
        ));
        let future = br#"{"v":2,"graph":"g","tenant":null,"record":"","owner":"n","epoch":0,"state":"active","created_at_ms":0}"#;
        assert!(matches!(
            decode_entry("k", future),
            Err(ControlPlaneError::Corrupt { .. })
        ));
        let bad_owner = br#"{"v":1,"graph":"g","tenant":null,"record":"","owner":"n/1","epoch":0,"state":"active","created_at_ms":0}"#;
        assert!(matches!(
            decode_entry("k", bad_owner),
            Err(ControlPlaneError::Corrupt { .. })
        ));
        let no_position = br#"{"v":1,"graph":"g","source":"a","destination":"b","epoch":0,"state":"cutover","position":null}"#;
        assert!(matches!(
            decode_migration("k", no_position),
            Err(ControlPlaneError::Corrupt { .. })
        ));
        assert!(matches!(
            decode_token("k", b"zz"),
            Err(ControlPlaneError::Corrupt { .. })
        ));
        let unknown_state = br#"{"v":1,"graph":"g","tenant":null,"record":"","owner":"n","epoch":0,"state":"gone","created_at_ms":0}"#;
        assert!(matches!(
            decode_entry("k", unknown_state),
            Err(ControlPlaneError::Corrupt { .. })
        ));
        let unknown_move = br#"{"v":1,"graph":"g","source":"a","destination":"b","epoch":0,"state":"lost","position":null}"#;
        assert!(matches!(
            decode_migration("k", unknown_move),
            Err(ControlPlaneError::Corrupt { .. })
        ));
        let tenant = TenantId::local_default();
        for creation in [
            r#"{"key":"k","digest":"0g","graph":"g","created_at_ms":0}"#,
            r#"{"key":"k","digest":"abc","graph":"g","created_at_ms":0}"#,
            r#"{"key":"","digest":"ab","graph":"g","created_at_ms":0}"#,
        ] {
            let value = format!(r#"{{"v":1,"graphs":1,"creations":[{creation}]}}"#);
            assert!(matches!(
                decode_tenant("k", value.as_bytes(), &tenant),
                Err(ControlPlaneError::Corrupt { .. })
            ));
        }
        for value in [
            r#"{"v":2,"reservations":[]}"#,
            r#"{"v":1,"reservations":[{"graph":"","tenant":null,"bytes":0,"created_at_ms":0}]}"#,
            r#"{"v":1,"reservations":[{"graph":"g","tenant":"","bytes":0,"created_at_ms":0}]}"#,
            r#"{"v":1}"#,
        ] {
            assert!(matches!(
                decode_reservations("k", value.as_bytes()),
                Err(ControlPlaneError::Corrupt { .. })
            ));
        }
        for value in [
            r#"{"v":1,"graph":"g","source":"a","destination":"b","requested_at_ms":0,"state":"failed","reason":null}"#,
            r#"{"v":1,"graph":"g","source":"a","destination":"b","requested_at_ms":0,"state":"pending","reason":"x"}"#,
            r#"{"v":1,"graph":"g","source":"a/","destination":"b","requested_at_ms":0,"state":"pending","reason":null}"#,
            r#"{"v":2,"graph":"g","source":"a","destination":"b","requested_at_ms":0,"state":"pending","reason":null}"#,
        ] {
            assert!(matches!(
                decode_move("k", value.as_bytes()),
                Err(ControlPlaneError::Corrupt { .. })
            ));
        }
        for value in [
            r#"{"v":2,"node":"n","force":false,"requested_at_ms":0}"#,
            r#"{"v":1,"node":"n/1","force":false,"requested_at_ms":0}"#,
        ] {
            assert!(matches!(
                decode_drain("k", value.as_bytes()),
                Err(ControlPlaneError::Corrupt { .. })
            ));
        }
    }
}
