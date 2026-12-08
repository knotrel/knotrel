//! Requests and answers of the HTTP contract, as Rust types.
//!
//! Node IDs are `u64` values; on the wire they are decimal strings, so every
//! value from `0` to `u64::MAX` survives a round trip, as do record
//! revisions. Graph IDs are opaque strings.

use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::error::Error;

/// Serializes a `u64` as a decimal string and reads it back, as the HTTP
/// contract writes node IDs and revisions.
mod decimal {
    use super::{Deserialize, Deserializer, Serializer};

    pub(crate) fn serialize<S: Serializer>(value: &u64, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(value)
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
        let text = String::deserialize(deserializer)?;
        text.parse().map_err(serde::de::Error::custom)
    }
}

/// The identifier of a graph created through `POST /v1/graphs`.
///
/// It is opaque: the client never parses or orders it, and passes it back
/// to the server unchanged. Only its characters are checked, so it can be
/// placed in a URL path as it is: 1 to 128 ASCII letters, digits, `-` and
/// `_` (the server's own identifiers are `g_` and a UUID).
///
/// ```
/// use knotrel_client::GraphId;
///
/// let id: GraphId = "g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90".parse()?;
/// assert_eq!(id.as_str(), "g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90");
/// assert!("../v1/info".parse::<GraphId>().is_err());
/// # Ok::<(), knotrel_client::Error>(())
/// ```
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GraphId(String);

impl GraphId {
    /// The longest identifier accepted.
    pub const MAX_LEN: usize = 128;

    /// Checks `text` and wraps it.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] if `text` is empty, longer than
    /// [`Self::MAX_LEN`] or has a character other than ASCII letters,
    /// digits, `-` and `_`.
    pub fn new(text: &str) -> Result<Self, Error> {
        let valid = !text.is_empty()
            && text.len() <= Self::MAX_LEN
            && text
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_');
        if valid {
            Ok(Self(text.to_owned()))
        } else {
            Err(Error::InvalidArgument(
                "a graph ID has 1 to 128 ASCII letters, digits, '-' and '_'".to_owned(),
            ))
        }
    }

    /// The identifier as the server wrote it.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for GraphId {
    type Err = Error;

    fn from_str(text: &str) -> Result<Self, Error> {
        Self::new(text)
    }
}

impl fmt::Display for GraphId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for GraphId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        Self::new(&text).map_err(serde::de::Error::custom)
    }
}

/// The `Idempotency-Key` of a write: 1 to 64 printable ASCII characters,
/// with no space at either end.
///
/// The server keeps the outcome of each key it committed, and answers a
/// repetition of the same request with the same key with that outcome,
/// without applying it again. It does so for:
///
/// - mutations of a `durable` graph (and of a durable default graph), whose
///   window holds the last 10 000 keys of the graph and moves with the graph
///   in cluster mode;
/// - `POST /v1/graphs`, for 24 hours per tenant.
///
/// On any other graph the server ignores the key, so it guarantees nothing.
/// The client therefore resends a write on its own only where the key is
/// honored (see [`crate::OutcomeUnknown`]).
///
/// Keep the key with the operation, for example in your own database, if
/// you may need to resend it after a restart: a resend must carry the same
/// key and the same content.
///
/// ```
/// use knotrel_client::IdempotencyKey;
///
/// let key = IdempotencyKey::new("order-1234")?;
/// assert_eq!(key.as_str(), "order-1234");
/// let random = IdempotencyKey::random();
/// assert_eq!(random.as_str().len(), 32);
/// # Ok::<(), knotrel_client::Error>(())
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct IdempotencyKey(String);

impl IdempotencyKey {
    /// The longest key accepted.
    pub const MAX_LEN: usize = 64;

    /// Checks `key` and wraps it.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidArgument`] if `key` is empty, longer than
    /// [`Self::MAX_LEN`], has a byte outside printable ASCII (space to `~`)
    /// or starts or ends with a space (HTTP would drop it).
    pub fn new(key: &str) -> Result<Self, Error> {
        let valid = !key.is_empty()
            && key.len() <= Self::MAX_LEN
            && key.bytes().all(|byte| (b' '..=b'~').contains(&byte))
            && !key.starts_with(' ')
            && !key.ends_with(' ');
        if valid {
            Ok(Self(key.to_owned()))
        } else {
            Err(Error::InvalidArgument(
                "an idempotency key has 1 to 64 printable ASCII characters, with no space at either end"
                    .to_owned(),
            ))
        }
    }

    /// A new key of 32 hexadecimal digits from the operating system's
    /// random source (128 bits).
    ///
    /// # Panics
    ///
    /// If the operating system has no random source, as
    /// [`getrandom::fill`] reports.
    pub fn random() -> Self {
        let mut bytes = [0_u8; 16];
        getrandom::fill(&mut bytes).expect("the operating system has a random source");
        Self(bytes.iter().map(|byte| format!("{byte:02x}")).collect())
    }

    /// The key.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for IdempotencyKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// One graph operation, as `POST /v1/operations` and `POST /v1/batch`
/// take it.
///
/// The lifecycle operations (`SetNodeActive`, `SetEdgeEnabled`,
/// `RemoveNode`, `NodeState`, `EdgeState`) need a server started with
/// `KNOTREL_TOPOLOGY_LIFECYCLE=true`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Operation {
    /// Adds an isolated node.
    AddNode {
        /// The node.
        #[serde(with = "decimal")]
        node: u64,
    },
    /// Inserts the undirected edge `source`–`target`, creating absent nodes.
    Link {
        /// One end.
        #[serde(with = "decimal")]
        source: u64,
        /// The other end.
        #[serde(with = "decimal")]
        target: u64,
    },
    /// Removes the undirected edge `source`–`target`.
    Cut {
        /// One end.
        #[serde(with = "decimal")]
        source: u64,
        /// The other end.
        #[serde(with = "decimal")]
        target: u64,
    },
    /// Asks whether `source` and `target` are connected (a query).
    Connected {
        /// One node.
        #[serde(with = "decimal")]
        source: u64,
        /// The other node.
        #[serde(with = "decimal")]
        target: u64,
    },
    /// Sets a node's active flag (lifecycle).
    SetNodeActive {
        /// The node.
        #[serde(with = "decimal")]
        node: u64,
        /// The new flag.
        active: bool,
    },
    /// Sets an edge's enabled flag (lifecycle).
    SetEdgeEnabled {
        /// One end.
        #[serde(with = "decimal")]
        source: u64,
        /// The other end.
        #[serde(with = "decimal")]
        target: u64,
        /// The new flag.
        enabled: bool,
    },
    /// Removes a node and its incident edges (lifecycle).
    RemoveNode {
        /// The node.
        #[serde(with = "decimal")]
        node: u64,
    },
    /// Reads a node's lifecycle state (a query).
    NodeState {
        /// The node.
        #[serde(with = "decimal")]
        node: u64,
    },
    /// Reads an edge's lifecycle state (a query).
    EdgeState {
        /// One end.
        #[serde(with = "decimal")]
        source: u64,
        /// The other end.
        #[serde(with = "decimal")]
        target: u64,
    },
}

impl Operation {
    /// Whether the operation only reads the graph. A request of queries
    /// only is never a write, whatever happens to it.
    pub fn is_query(&self) -> bool {
        matches!(
            self,
            Self::Connected { .. } | Self::NodeState { .. } | Self::EdgeState { .. }
        )
    }
}

/// The result of one operation.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub enum OperationResult {
    /// A mutation ran; `changed` is false when it changed nothing (a
    /// repeated link, the cut of a missing edge).
    Changed {
        /// Whether the graph changed.
        changed: bool,
    },
    /// The answer of [`Operation::Connected`].
    Connected {
        /// Whether the two nodes are connected.
        connected: bool,
    },
    /// The answer of [`Operation::NodeState`].
    NodeState {
        /// Whether the node exists.
        registered: bool,
        /// Its active flag.
        active: bool,
    },
    /// The answer of [`Operation::EdgeState`].
    EdgeState {
        /// Whether the edge exists.
        registered: bool,
        /// Its enabled flag.
        enabled: bool,
        /// Whether it takes part in connectivity.
        effective: bool,
    },
    /// The operation failed inside a batch, which went on with the next
    /// one (a batch has no rollback). A single operation that fails is an
    /// [`Error::Server`] instead.
    Error {
        /// The Knotrel error code, such as `unknown_node`.
        code: String,
        /// A human-readable message; branch on `code`, not on this.
        message: String,
    },
}

/// The operations of `POST /v1/batch`, with an optional
/// [`IdempotencyKey`].
///
/// A batch cannot be changed once built, so every send of the same `Batch`
/// value carries the same operations and the same key: keep it to resend
/// the write after an [`Error::OutcomeUnknown`].
///
/// ```
/// use knotrel_client::{Batch, IdempotencyKey, Operation};
///
/// let batch = Batch::new([
///     Operation::Link { source: 1, target: 2 },
///     Operation::Connected { source: 1, target: 2 },
/// ])
/// .with_idempotency_key(IdempotencyKey::new("import-7")?);
/// assert!(!batch.is_query());
/// assert_eq!(batch.operations().len(), 2);
/// # Ok::<(), knotrel_client::Error>(())
/// ```
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Batch {
    operations: Vec<Operation>,
    idempotency_key: Option<IdempotencyKey>,
}

impl Batch {
    /// A batch of `operations`, in order, without a key. The server takes
    /// 1 to 1024 operations.
    pub fn new(operations: impl IntoIterator<Item = Operation>) -> Self {
        Self {
            operations: operations.into_iter().collect(),
            idempotency_key: None,
        }
    }

    /// The same batch with `key`.
    #[must_use]
    pub fn with_idempotency_key(mut self, key: IdempotencyKey) -> Self {
        self.idempotency_key = Some(key);
        self
    }

    /// The operations.
    pub fn operations(&self) -> &[Operation] {
        &self.operations
    }

    /// The key, if any.
    pub fn idempotency_key(&self) -> Option<&IdempotencyKey> {
        self.idempotency_key.as_ref()
    }

    /// Whether every operation is a query.
    pub fn is_query(&self) -> bool {
        self.operations.iter().all(Operation::is_query)
    }
}

/// The body of `POST /v1/batch`.
#[derive(Serialize)]
pub(crate) struct BatchBody<'a> {
    pub(crate) operations: &'a [Operation],
}

/// The answer of `POST /v1/batch`.
#[derive(Deserialize)]
pub(crate) struct BatchAnswer {
    pub(crate) results: Vec<OperationResult>,
}

/// The mode of a created graph, chosen at creation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum GraphMode {
    /// Mutations through the API, kept in memory only.
    Standalone,
    /// Fed by an external source through the feeder routes.
    SourceManaged,
    /// Mutations through the API, synced to a write-ahead log before each
    /// answer; writes with an [`IdempotencyKey`] are deduplicated.
    Durable,
}

impl GraphMode {
    /// The wire name: `standalone`, `source_managed` or `durable`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Standalone => "standalone",
            Self::SourceManaged => "source_managed",
            Self::Durable => "durable",
        }
    }
}

impl Serialize for GraphMode {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

/// The request of `POST /v1/graphs`: every field is optional, and the
/// server's defaults apply to the ones left out.
///
/// ```
/// use knotrel_client::{CreateGraph, GraphMode, IdempotencyKey};
///
/// let request = CreateGraph::new()
///     .mode(GraphMode::Durable)
///     .name("billing")
///     .metadata("team", "payments")
///     .with_idempotency_key(IdempotencyKey::new("create-billing")?);
/// assert_eq!(request.idempotency_key().unwrap().as_str(), "create-billing");
/// # Ok::<(), knotrel_client::Error>(())
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize)]
pub struct CreateGraph {
    #[serde(skip_serializing_if = "Option::is_none")]
    name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    environment: Option<String>,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    metadata: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    engine: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    mode: Option<GraphMode>,
    #[serde(skip_serializing_if = "Option::is_none")]
    persistence: Option<String>,
    #[serde(skip)]
    idempotency_key: Option<IdempotencyKey>,
}

impl CreateGraph {
    /// A request that takes every default.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the descriptive name (at most 128 bytes).
    #[must_use]
    pub fn name(mut self, name: &str) -> Self {
        self.name = Some(name.to_owned());
        self
    }

    /// Sets the description (at most 256 bytes).
    #[must_use]
    pub fn description(mut self, description: &str) -> Self {
        self.description = Some(description.to_owned());
        self
    }

    /// Sets the descriptive environment label (`^[a-z0-9][a-z0-9-]{0,31}$`).
    #[must_use]
    pub fn environment(mut self, environment: &str) -> Self {
        self.environment = Some(environment.to_owned());
        self
    }

    /// Adds a metadata entry; never store secrets in metadata.
    #[must_use]
    pub fn metadata(mut self, key: &str, value: &str) -> Self {
        self.metadata.insert(key.to_owned(), value.to_owned());
        self
    }

    /// Sets the engine (`compact-bfs`, `ett`, `hdt` or `cluster-forest`).
    #[must_use]
    pub fn engine(mut self, engine: &str) -> Self {
        self.engine = Some(engine.to_owned());
        self
    }

    /// Sets the mode.
    #[must_use]
    pub fn mode(mut self, mode: GraphMode) -> Self {
        self.mode = Some(mode);
        self
    }

    /// Sets the persistence (`none`, `snapshot` or `wal`).
    #[must_use]
    pub fn persistence(mut self, persistence: &str) -> Self {
        self.persistence = Some(persistence.to_owned());
        self
    }

    /// The same request with `key`: a resend with the same key and body
    /// returns the graph the first request created instead of a new one.
    #[must_use]
    pub fn with_idempotency_key(mut self, key: IdempotencyKey) -> Self {
        self.idempotency_key = Some(key);
        self
    }

    /// The key, if any.
    pub fn idempotency_key(&self) -> Option<&IdempotencyKey> {
        self.idempotency_key.as_ref()
    }
}

/// A graph resource, as `GET /v1/graphs/{graph_id}` and `POST /v1/graphs`
/// answer it.
///
/// Fields the server may add in later versions are ignored.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct GraphResource {
    /// The graph's identifier.
    pub id: GraphId,
    /// The owning tenant; `None` for the local tenant (no authentication).
    #[serde(default)]
    pub tenant: Option<String>,
    /// Creation time, RFC 3339 UTC.
    pub created_at: String,
    /// The record's revision; the strong `ETag` is `"<revision>"`.
    #[serde(with = "decimal")]
    pub revision: u64,
    /// The engine.
    pub engine: String,
    /// The mode: `standalone`, `source_managed` or `durable`.
    pub mode: String,
    /// The authority: `direct`, `external` or `knotrel`.
    pub authority: String,
    /// The persistence: `none`, `snapshot` or `wal`.
    pub persistence: String,
    /// `loading`, `active`, `failed` or `deleting`. In cluster mode, a node
    /// other than the owner reports `loading` or `active`.
    pub status: String,
    /// The descriptive name.
    #[serde(default)]
    pub name: Option<String>,
    /// The description.
    #[serde(default)]
    pub description: Option<String>,
    /// The environment label.
    #[serde(default)]
    pub environment: Option<String>,
    /// The metadata.
    #[serde(default)]
    pub metadata: BTreeMap<String, String>,
}

impl GraphResource {
    /// Whether the graph is `durable`, so its writes with an
    /// [`IdempotencyKey`] are deduplicated.
    pub fn is_durable(&self) -> bool {
        self.mode == "durable"
    }
}

/// The `cluster` object of `GET /v1/info`, present only in cluster mode.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct ClusterInfo {
    /// This node's identifier.
    pub node: String,
    /// The origin where clients reach this node, which owner hints name.
    pub url: String,
}

/// The answer of `GET /v1/info`: the server's effective configuration.
///
/// Optional fields are present only in the configurations the HTTP
/// contract names; fields the server may add later are ignored.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
pub struct ServerInfo {
    /// The default graph's engine.
    pub engine: String,
    /// Whether that engine is qualified experimental.
    pub experimental: bool,
    /// Maximum queued plus running graph operations on the shared lane.
    pub max_pending_jobs: u64,
    /// Maximum request body size, in bytes.
    pub max_body_bytes: u64,
    /// Maximum operations in one batch.
    pub max_batch_operations: u64,
    /// The node limit, `None` if unlimited.
    #[serde(default)]
    pub max_nodes: Option<u64>,
    /// The edge limit, `None` if unlimited.
    #[serde(default)]
    pub max_edges: Option<u64>,
    /// Whether the lifecycle operations are enabled.
    #[serde(default)]
    pub topology_lifecycle: bool,
    /// Whether the inspection routes are enabled.
    #[serde(default)]
    pub inspection: bool,
    /// `source_managed` in source-managed mode, else `None`.
    #[serde(default)]
    pub mode: Option<String>,
    /// The default graph's persistence, when the contract reports it
    /// (`wal` for a durable default graph).
    #[serde(default)]
    pub persistence: Option<String>,
    /// `knotrel` for a durable default graph, else `None`.
    #[serde(default)]
    pub authority: Option<String>,
    /// The authentication extension, if one is enabled.
    #[serde(default)]
    pub authentication: Option<String>,
    /// The process instance ID, in source-managed mode.
    #[serde(default)]
    pub instance_id: Option<String>,
    /// This node in cluster mode, else `None`.
    #[serde(default)]
    pub cluster: Option<ClusterInfo>,
}

impl ServerInfo {
    /// Whether the default graph is durable, so its writes with an
    /// [`IdempotencyKey`] are deduplicated.
    pub fn default_graph_is_durable(&self) -> bool {
        self.persistence.as_deref() == Some("wal")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_ids_keep_every_u64_value() {
        let op = Operation::Link {
            source: 0,
            target: u64::MAX,
        };
        assert_eq!(
            serde_json::to_string(&op).unwrap(),
            r#"{"op":"link","source":"0","target":"18446744073709551615"}"#
        );
        let all = [
            Operation::AddNode { node: 1 },
            Operation::Cut {
                source: 1,
                target: 2,
            },
            Operation::SetNodeActive {
                node: 1,
                active: false,
            },
            Operation::SetEdgeEnabled {
                source: 1,
                target: 2,
                enabled: true,
            },
            Operation::RemoveNode { node: 3 },
            Operation::NodeState { node: 3 },
            Operation::EdgeState {
                source: 1,
                target: 2,
            },
        ];
        let text = serde_json::to_string(&all).unwrap();
        for op in [
            "add_node",
            "cut",
            "set_node_active",
            "set_edge_enabled",
            "remove_node",
            "node_state",
            "edge_state",
        ] {
            assert!(text.contains(&format!(r#""op":"{op}""#)), "{text}");
        }
        let queries: Vec<bool> = all.iter().map(Operation::is_query).collect();
        assert_eq!(queries, [false, false, false, false, false, true, true]);
    }

    #[test]
    fn results_read_every_shape() {
        let text = r#"[{"result":"changed","changed":true},
            {"result":"connected","connected":false},
            {"result":"node_state","registered":true,"active":false},
            {"result":"edge_state","registered":true,"enabled":false,"effective":false},
            {"result":"error","code":"unknown_node","message":"unknown node: 3"}]"#;
        let results: Vec<OperationResult> = serde_json::from_str(text).unwrap();
        assert_eq!(results[0], OperationResult::Changed { changed: true });
        assert_eq!(results[1], OperationResult::Connected { connected: false });
        assert_eq!(
            results[2],
            OperationResult::NodeState {
                registered: true,
                active: false
            }
        );
        assert_eq!(
            results[3],
            OperationResult::EdgeState {
                registered: true,
                enabled: false,
                effective: false
            }
        );
        assert!(
            matches!(&results[4], OperationResult::Error { code, .. } if code == "unknown_node")
        );
    }

    #[test]
    fn identifiers_and_keys_are_checked() {
        assert!(GraphId::new("").is_err());
        assert!(GraphId::new(&"a".repeat(129)).is_err());
        assert!(GraphId::new("g_1/2").is_err());
        let id: GraphId = "g_abc-1".parse().unwrap();
        assert_eq!(id.to_string(), "g_abc-1");
        assert!(serde_json::from_str::<GraphId>(r#""g?x""#).is_err());

        for bad in ["", " a", "a ", "é", "\u{7f}"] {
            assert!(IdempotencyKey::new(bad).is_err(), "{bad:?}");
        }
        assert!(IdempotencyKey::new(&"k".repeat(65)).is_err());
        let key = IdempotencyKey::new("a b~").unwrap();
        assert_eq!(key.to_string(), "a b~");
        assert_ne!(IdempotencyKey::random(), IdempotencyKey::random());
        assert!(
            IdempotencyKey::random()
                .as_str()
                .bytes()
                .all(|b| b.is_ascii_hexdigit())
        );
    }

    #[test]
    fn a_creation_request_sends_only_what_is_set() {
        assert_eq!(serde_json::to_string(&CreateGraph::new()).unwrap(), "{}");
        let request = CreateGraph::new()
            .name("n")
            .description("d")
            .environment("e")
            .metadata("k", "v")
            .engine("ett")
            .mode(GraphMode::SourceManaged)
            .persistence("snapshot")
            .with_idempotency_key(IdempotencyKey::new("k").unwrap());
        let value: serde_json::Value = serde_json::to_value(&request).unwrap();
        assert_eq!(
            value,
            serde_json::json!({"name": "n", "description": "d", "environment": "e",
                "metadata": {"k": "v"}, "engine": "ett", "mode": "source_managed",
                "persistence": "snapshot"})
        );
        assert_eq!(GraphMode::Standalone.as_str(), "standalone");
        assert_eq!(GraphMode::Durable.as_str(), "durable");
    }

    #[test]
    fn resources_and_info_read_the_contract() {
        let resource: GraphResource = serde_json::from_value(serde_json::json!({
            "id": "g_1", "object": "graph", "tenant": null, "created_at": "2026-11-30T10:15:00Z",
            "revision": "18446744073709551615", "engine": "compact-bfs", "mode": "durable",
            "authority": "knotrel", "persistence": "wal", "status": "active",
            "name": null, "description": null, "environment": null, "metadata": {},
            "residency_state": "resident"
        }))
        .unwrap();
        assert_eq!(resource.revision, u64::MAX);
        assert!(resource.is_durable());
        let bad = serde_json::json!({"id": "g_1", "created_at": "", "revision": "x",
            "engine": "", "mode": "", "authority": "", "persistence": "", "status": ""});
        assert!(serde_json::from_value::<GraphResource>(bad).is_err());

        let info: ServerInfo = serde_json::from_value(serde_json::json!({
            "engine": "compact-bfs", "experimental": false, "max_pending_jobs": 32,
            "max_body_bytes": 1048576, "max_batch_operations": 1024,
            "max_nodes": null, "max_edges": 5, "persistence": "wal", "authority": "knotrel",
            "cluster": {"node": "n1", "url": "http://n1:8080"}, "future": true
        }))
        .unwrap();
        assert!(info.default_graph_is_durable());
        assert_eq!(info.cluster.unwrap().node, "n1");
        assert_eq!(info.max_edges, Some(5));
    }
}
