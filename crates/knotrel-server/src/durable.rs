//! Durable graphs (`knotrel/wal`, ADR 0019, #158): the server's side of the
//! commit path.
//!
//! The runtime ([`knotrel_runtime::DurableLog`], [`knotrel_runtime::recover`],
//! [`knotrel_runtime::Job::write_group`]) owns the protocol: append and sync
//! under the write lock before visibility, group commit, the idempotency
//! window, checkpoints and recovery. This module supplies what is specific to
//! the server's engines and API:
//!
//! - the canonical, versioned encoding of a record's operations and outcomes
//!   ([`encode_operations`], [`encode_outcomes`]) and the request digest of
//!   mutation idempotency ([`request_digest`]);
//! - replay of one record on a [`ServiceGraph`] ([`replay`]), which compares
//!   outcomes by kind, flags and error code, not by message text, so a later
//!   release may reword a message without failing recovery;
//! - the checkpoint image of a graph ([`CheckpointCopy`]);
//! - opening a graph's stores and recovering its state ([`open_dirs`]), and
//!   creating the empty log of a new graph ([`prepare_dirs`]);
//! - the hooks through which the catalog wiring opens catalogued durable
//!   graphs at startup ([`open`]) and creates their files ([`prepare`]).
//!
//! # Record encoding, version 1
//!
//! Operations: `[1, kind, count: u32 LE]`, then per operation a tag byte and
//! its fields (`u64` LE node IDs, one byte per flag). `kind` is 0 for
//! `POST /v1/operations` and 1 for `POST /v1/batch`, so the same operation
//! sent to the two routes has different digests. Outcomes: `[1, count: u32
//! LE]`, then per outcome a tag byte and its flags; an error carries its code
//! and message (`u16` LE length, then UTF-8) and an optional expected
//! sequence. Every length is bounded by the record before it is read.

use std::path::Path;
use std::sync::Arc;

use knotrel_runtime::{
    CataloguedGraph, DurableOptions, DurableStores, GraphSync, Persistence, Recovered, StateVersion,
};
use knotrel_storage::checkpoint::{CheckpointState, CheckpointStore};
use knotrel_storage::wal::{
    CommitPosition, DEFAULT_SEGMENT_BYTES, IdempotencyWindow, LocalLogOptions, LocalLogStore,
    LogRecord, LogStore, WalError,
};
use knotrel_storage::{
    EdgeRecord, GraphConfig, GraphIdentity, LocalStore, LocalStoreOptions, LogicalImage,
    NodeRecord, SourceProgress,
};

use crate::ServerConfig;
use crate::api::{ErrorCode, Operation, Outcome, WireNode};
use crate::graph::{ServiceGraph, Topology};
use crate::service::GraphState;
use crate::snapshot::GraphSettings;

/// The authority token of a durable graph.
pub(crate) const AUTHORITY: &str = "knotrel";
/// The persistence token of a durable graph.
pub(crate) const PERSISTENCE: &str = "wal";
/// The record mode token of a created durable graph.
pub(crate) const MODE: &str = "durable";

/// Version of the operations and outcomes encodings.
const ENCODING_VERSION: u8 = 1;

/// Which route a mutation came from; part of its request digest.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RequestKind {
    /// `POST /v1/operations` (one operation).
    Operation,
    /// `POST /v1/batch`.
    Batch,
}

/// Encodes the operations of a request (module documentation, version 1).
/// `O(n)`.
pub(crate) fn encode_operations(kind: RequestKind, operations: &[Operation]) -> Vec<u8> {
    let mut out = Vec::with_capacity(6 + operations.len() * 18);
    out.push(ENCODING_VERSION);
    out.push(match kind {
        RequestKind::Operation => 0,
        RequestKind::Batch => 1,
    });
    out.extend_from_slice(&(operations.len() as u32).to_le_bytes());
    for operation in operations {
        let (tag, nodes, flag): (u8, [Option<u64>; 2], Option<bool>) = match *operation {
            Operation::AddNode { node } => (1, [Some(node.0), None], None),
            Operation::Link { source, target } => (2, [Some(source.0), Some(target.0)], None),
            Operation::Cut { source, target } => (3, [Some(source.0), Some(target.0)], None),
            Operation::Connected { source, target } => (4, [Some(source.0), Some(target.0)], None),
            Operation::SetNodeActive { node, active } => (5, [Some(node.0), None], Some(active)),
            Operation::SetEdgeEnabled {
                source,
                target,
                enabled,
            } => (6, [Some(source.0), Some(target.0)], Some(enabled)),
            Operation::RemoveNode { node } => (7, [Some(node.0), None], None),
            Operation::NodeState { node } => (8, [Some(node.0), None], None),
            Operation::EdgeState { source, target } => (9, [Some(source.0), Some(target.0)], None),
        };
        out.push(tag);
        for node in nodes.into_iter().flatten() {
            out.extend_from_slice(&node.to_le_bytes());
        }
        if let Some(flag) = flag {
            out.push(u8::from(flag));
        }
    }
    out
}

/// A bounded reader over an encoded record field.
struct Reader<'a> {
    bytes: &'a [u8],
}

impl<'a> Reader<'a> {
    fn take(&mut self, len: usize) -> Result<&'a [u8], String> {
        if self.bytes.len() < len {
            return Err("truncated record field".into());
        }
        let (head, rest) = self.bytes.split_at(len);
        self.bytes = rest;
        Ok(head)
    }

    fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }

    fn flag(&mut self) -> Result<bool, String> {
        match self.u8()? {
            0 => Ok(false),
            1 => Ok(true),
            other => Err(format!("invalid flag byte {other}")),
        }
    }

    fn u16(&mut self) -> Result<u16, String> {
        let bytes = self.take(2)?;
        Ok(u16::from_le_bytes([bytes[0], bytes[1]]))
    }

    fn u32(&mut self) -> Result<u32, String> {
        let bytes = self.take(4)?;
        Ok(u32::from_le_bytes(bytes.try_into().expect("four bytes")))
    }

    fn u64(&mut self) -> Result<u64, String> {
        let bytes = self.take(8)?;
        Ok(u64::from_le_bytes(bytes.try_into().expect("eight bytes")))
    }

    fn node(&mut self) -> Result<WireNode, String> {
        self.u64().map(WireNode)
    }

    fn text(&mut self) -> Result<String, String> {
        let len = usize::from(self.u16()?);
        let bytes = self.take(len)?;
        String::from_utf8(bytes.to_vec()).map_err(|_| "invalid UTF-8 in a record".into())
    }

    fn version(&mut self) -> Result<(), String> {
        match self.u8()? {
            ENCODING_VERSION => Ok(()),
            other => Err(format!("unsupported record encoding version {other}")),
        }
    }

    /// A count, refused if the remaining bytes cannot hold `count` items of
    /// at least `min` bytes each (bounds the allocation).
    fn count(&mut self, min: usize) -> Result<usize, String> {
        let count = self.u32()? as usize;
        if count.saturating_mul(min) > self.bytes.len() {
            return Err("record count exceeds its bytes".into());
        }
        Ok(count)
    }

    fn finish(&self) -> Result<(), String> {
        if self.bytes.is_empty() {
            Ok(())
        } else {
            Err("trailing bytes in a record field".into())
        }
    }
}

/// Decodes [`encode_operations`].
///
/// # Errors
///
/// The reason, if the bytes are not a valid version 1 encoding.
pub(crate) fn decode_operations(bytes: &[u8]) -> Result<(RequestKind, Vec<Operation>), String> {
    let mut reader = Reader { bytes };
    reader.version()?;
    let kind = match reader.u8()? {
        0 => RequestKind::Operation,
        1 => RequestKind::Batch,
        other => return Err(format!("unknown request kind {other}")),
    };
    let count = reader.count(9)?;
    let mut operations = Vec::with_capacity(count);
    for _ in 0..count {
        let operation = match reader.u8()? {
            1 => Operation::AddNode {
                node: reader.node()?,
            },
            2 => Operation::Link {
                source: reader.node()?,
                target: reader.node()?,
            },
            3 => Operation::Cut {
                source: reader.node()?,
                target: reader.node()?,
            },
            4 => Operation::Connected {
                source: reader.node()?,
                target: reader.node()?,
            },
            5 => Operation::SetNodeActive {
                node: reader.node()?,
                active: reader.flag()?,
            },
            6 => Operation::SetEdgeEnabled {
                source: reader.node()?,
                target: reader.node()?,
                enabled: reader.flag()?,
            },
            7 => Operation::RemoveNode {
                node: reader.node()?,
            },
            8 => Operation::NodeState {
                node: reader.node()?,
            },
            9 => Operation::EdgeState {
                source: reader.node()?,
                target: reader.node()?,
            },
            other => return Err(format!("unknown operation tag {other}")),
        };
        operations.push(operation);
    }
    reader.finish()?;
    Ok((kind, operations))
}

/// The error codes an applied operation can produce, by their wire spelling.
const OUTCOME_CODES: [ErrorCode; 9] = [
    ErrorCode::NodeLimitExceeded,
    ErrorCode::EdgeLimitExceeded,
    ErrorCode::SelfLoop,
    ErrorCode::UnknownNode,
    ErrorCode::UnknownEdge,
    ErrorCode::InvalidNode,
    ErrorCode::InvalidEdge,
    ErrorCode::InvalidRequest,
    ErrorCode::TopologyLifecycleDisabled,
];

/// Truncates `text` to at most `max` bytes on a character boundary.
fn bounded(text: &str, max: usize) -> &str {
    if text.len() <= max {
        return text;
    }
    let mut end = max;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// An upper bound of the encoded bytes of one outcome: the largest is an
/// error, `1 + 2 + code + 2 + message + 1 + 8` bytes, and every code and
/// message the server produces is far below the 240 bytes left for them
/// (test `every_outcome_fits_its_bound`). For the idempotency window's
/// reservation (#295); an outcome beyond it would still be accounted after
/// the batch.
pub(crate) const OUTCOME_BOUND_BYTES: u64 = 256;

/// An upper bound of [`encode_outcomes`]'s length for `operations`
/// outcomes. O(1).
pub(crate) fn outcomes_bound(operations: usize) -> u64 {
    (operations as u64)
        .saturating_mul(OUTCOME_BOUND_BYTES)
        .saturating_add(5)
        .min(knotrel_storage::wal::MAX_OUTCOMES_BYTES as u64)
}

/// Encodes the outcomes of a request (module documentation, version 1).
/// Messages longer than 65 535 bytes are truncated (none is). `O(n)`.
pub(crate) fn encode_outcomes(outcomes: &[Outcome]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + outcomes.len() * 4);
    out.push(ENCODING_VERSION);
    out.extend_from_slice(&(outcomes.len() as u32).to_le_bytes());
    let text = |out: &mut Vec<u8>, text: &str| {
        let text = bounded(text, usize::from(u16::MAX));
        out.extend_from_slice(&(text.len() as u16).to_le_bytes());
        out.extend_from_slice(text.as_bytes());
    };
    for outcome in outcomes {
        match outcome {
            Outcome::Changed { changed } => out.extend([1, u8::from(*changed)]),
            Outcome::Connected { connected } => out.extend([2, u8::from(*connected)]),
            Outcome::NodeState { registered, active } => {
                out.extend([3, u8::from(*registered), u8::from(*active)]);
            }
            Outcome::EdgeState {
                registered,
                enabled,
                effective,
            } => out.extend([
                4,
                u8::from(*registered),
                u8::from(*enabled),
                u8::from(*effective),
            ]),
            Outcome::Error {
                code,
                message,
                expected_sequence,
            } => {
                out.push(5);
                text(&mut out, code.as_str());
                text(&mut out, message);
                match expected_sequence {
                    None => out.push(0),
                    Some(sequence) => {
                        out.push(1);
                        out.extend_from_slice(&sequence.to_le_bytes());
                    }
                }
            }
        }
    }
    out
}

/// Decodes [`encode_outcomes`].
///
/// # Errors
///
/// The reason, if the bytes are not a valid version 1 encoding or name an
/// error code an operation cannot produce.
pub(crate) fn decode_outcomes(bytes: &[u8]) -> Result<Vec<Outcome>, String> {
    let mut reader = Reader { bytes };
    reader.version()?;
    let count = reader.count(2)?;
    let mut outcomes = Vec::with_capacity(count);
    for _ in 0..count {
        let outcome = match reader.u8()? {
            1 => Outcome::Changed {
                changed: reader.flag()?,
            },
            2 => Outcome::Connected {
                connected: reader.flag()?,
            },
            3 => Outcome::NodeState {
                registered: reader.flag()?,
                active: reader.flag()?,
            },
            4 => Outcome::EdgeState {
                registered: reader.flag()?,
                enabled: reader.flag()?,
                effective: reader.flag()?,
            },
            5 => {
                let spelling = reader.text()?;
                let code = OUTCOME_CODES
                    .into_iter()
                    .find(|code| code.as_str() == spelling)
                    .ok_or_else(|| format!("unknown outcome error code {spelling:?}"))?;
                let message = reader.text()?;
                let expected_sequence = if reader.flag()? {
                    Some(reader.u64()?)
                } else {
                    None
                };
                Outcome::Error {
                    code,
                    message,
                    expected_sequence,
                }
            }
            other => return Err(format!("unknown outcome tag {other}")),
        };
        outcomes.push(outcome);
    }
    reader.finish()?;
    Ok(outcomes)
}

/// Whether two outcomes agree for replay: same kind, flags and error code.
/// Error messages and expected sequences are informative and not compared.
pub(crate) fn same_outcome(logged: &Outcome, replayed: &Outcome) -> bool {
    match (logged, replayed) {
        (Outcome::Error { code: a, .. }, Outcome::Error { code: b, .. }) => a == b,
        (Outcome::Changed { changed: a }, Outcome::Changed { changed: b }) => a == b,
        (Outcome::Connected { connected: a }, Outcome::Connected { connected: b }) => a == b,
        (
            Outcome::NodeState {
                registered: a,
                active: b,
            },
            Outcome::NodeState {
                registered: c,
                active: d,
            },
        ) => (a, b) == (c, d),
        (
            Outcome::EdgeState {
                registered: a,
                enabled: b,
                effective: c,
            },
            Outcome::EdgeState {
                registered: d,
                enabled: e,
                effective: f,
            },
        ) => (a, b, c) == (d, e, f),
        _ => false,
    }
}

/// The request digest of mutation idempotency: SHA-256 of the encoded
/// operations (which include the route kind).
pub(crate) fn request_digest(encoded_operations: &[u8]) -> Vec<u8> {
    knotrel_storage::sha256(encoded_operations).to_vec()
}

/// The `Idempotency-Key` header of a mutation on a durable graph: absent,
/// or one header of 1 to 64 printable ASCII bytes (the rule of
/// `POST /v1/graphs`, within the log's own bound of
/// [`knotrel_storage::wal::MAX_IDEMPOTENCY_KEY_BYTES`]).
///
/// # Errors
///
/// The message of the 422 answer if the header is malformed or repeated.
pub(crate) fn idempotency_key(
    headers: &axum::http::HeaderMap,
) -> Result<Option<String>, &'static str> {
    const MAX_KEY_BYTES: usize = 64;
    const _: () = assert!(MAX_KEY_BYTES <= knotrel_storage::wal::MAX_IDEMPOTENCY_KEY_BYTES);
    let mut values = headers.get_all("idempotency-key").iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    let bytes = value.as_bytes();
    let valid = values.next().is_none()
        && !bytes.is_empty()
        && bytes.len() <= MAX_KEY_BYTES
        && bytes.iter().all(|b| (b' '..=b'~').contains(b));
    if valid {
        Ok(Some(String::from_utf8_lossy(bytes).into_owned()))
    } else {
        Err("Idempotency-Key must be one header of 1 to 64 printable ASCII bytes")
    }
}

/// The number of operations of `outcomes` that changed the graph: each
/// advances the commit position by one.
pub(crate) fn changes(outcomes: &[Outcome]) -> u64 {
    outcomes
        .iter()
        .filter(|outcome| matches!(outcome, Outcome::Changed { changed: true }))
        .count() as u64
}

/// Replays one logged record on `graph` and `sync`, checking that every
/// outcome agrees with the logged one, and returns the position reached.
///
/// # Errors
///
/// The reason, if the record cannot be decoded or an outcome differs.
pub(crate) fn replay(
    graph: &mut ServiceGraph,
    sync: &mut GraphSync,
    position: CommitPosition,
    record: &LogRecord,
) -> Result<CommitPosition, String> {
    let (_, operations) = decode_operations(&record.operations)?;
    let logged = decode_outcomes(&record.outcomes)?;
    if logged.len() != operations.len() {
        return Err(format!(
            "{} operations but {} outcomes",
            operations.len(),
            logged.len()
        ));
    }
    let mut reached = position.get();
    for (index, (operation, logged)) in operations.into_iter().zip(&logged).enumerate() {
        let outcome = operation.apply(graph);
        if !same_outcome(logged, &outcome) {
            return Err(format!(
                "operation {index} answered {outcome:?}, the log has {logged:?}"
            ));
        }
        if matches!(outcome, Outcome::Changed { changed: true }) {
            sync.increment_version();
            reached += 1;
        }
    }
    Ok(CommitPosition::new(reached))
}

/// The graph configuration recorded in a durable graph's checkpoints.
fn config(graph: &ServiceGraph) -> GraphConfig {
    graph_config(graph.engine(), graph.limits(), graph.is_lifecycle())
}

/// The configuration recorded in the checkpoints of a durable graph with
/// these settings.
fn graph_config(
    engine: knotrel_core::EngineConfig,
    limits: knotrel_core::GraphLimits,
    lifecycle: bool,
) -> GraphConfig {
    GraphConfig {
        engine: engine.as_str().to_owned(),
        authority: AUTHORITY.to_owned(),
        persistence: PERSISTENCE.to_owned(),
        max_nodes: limits.max_nodes.map(|limit| limit as u64),
        max_edges: limits.max_edges.map(|limit| limit as u64),
        topology_lifecycle: lifecycle,
    }
}

/// A checkpoint copy of a durable graph, captured under the read lock:
/// `O(V + E)` copying, no I/O. Sorting into the canonical image happens
/// off-lock in [`CheckpointCopy::into_image`].
#[derive(Debug)]
pub(crate) struct CheckpointCopy {
    graph_id: String,
    tenant_id: Option<String>,
    config: GraphConfig,
    position: CommitPosition,
    nodes: Vec<NodeRecord>,
    edges: Vec<EdgeRecord>,
}

impl CheckpointCopy {
    /// Copies every node and edge with its flag.
    pub(crate) fn capture(
        graph: &ServiceGraph,
        graph_id: &str,
        tenant_id: Option<&str>,
        position: CommitPosition,
    ) -> Self {
        let mut nodes = Vec::with_capacity(graph.node_count());
        let mut edges = Vec::with_capacity(graph.edge_count());
        match graph.topology() {
            Topology::Plain(graph) => {
                graph.for_each_node(|id| nodes.push(NodeRecord { id, active: true }));
                graph.for_each_edge(|low, high| {
                    edges.push(EdgeRecord {
                        low,
                        high,
                        enabled: true,
                    });
                });
            }
            Topology::Lifecycle(graph) => {
                graph.for_each_node(|spec| {
                    nodes.push(NodeRecord {
                        id: spec.node,
                        active: spec.active,
                    });
                });
                graph.for_each_edge(|spec| {
                    edges.push(EdgeRecord {
                        low: spec.source,
                        high: spec.target,
                        enabled: spec.enabled,
                    });
                });
            }
        }
        Self {
            graph_id: graph_id.to_owned(),
            tenant_id: tenant_id.map(str::to_owned),
            config: config(graph),
            position,
            nodes,
            edges,
        }
    }

    /// The canonical image of the copy. Blocking: call it off-lock.
    ///
    /// # Errors
    ///
    /// A store error if the copy is not a valid image (it always is).
    pub(crate) fn into_image(self) -> Result<LogicalImage, knotrel_storage::StoreError> {
        LogicalImage::new(
            GraphIdentity {
                store_key: self.graph_id.as_bytes().to_vec(),
                tenant_id: self.tenant_id,
                graph_id: self.graph_id,
                ..GraphIdentity::default()
            },
            self.config,
            SourceProgress {
                revision: self.position.get().to_string(),
                ..SourceProgress::default()
            },
            self.nodes,
            self.edges,
        )
    }
}

/// The checkpoint store of a durable graph's `snapshots` directory: the two
/// newest checkpoints are kept (integration specification, section 2.4).
pub(crate) fn checkpoint_store(snapshots: &Path) -> Result<LocalStore, String> {
    LocalStore::open(
        snapshots,
        LocalStoreOptions {
            keep: std::num::NonZeroUsize::new(knotrel_storage::wal::RETAINED_CHECKPOINTS)
                .expect("two checkpoints"),
            ..LocalStoreOptions::default()
        },
    )
    .map_err(|error| format!("cannot open {}: {error}", snapshots.display()))
}

/// Builds the state of catalogued `knotrel/wal` graph `graph` at startup:
/// opens its log in `graph.dirs.wal`, restores the newest valid checkpoint
/// from `graph.dirs.snapshots` and replays the later records. Blocking.
///
/// # Errors
///
/// The reason, for the startup failure message.
pub(crate) fn open(
    graph: &CataloguedGraph,
    settings: &GraphSettings,
    config: &ServerConfig,
) -> Result<GraphState, String> {
    let id = graph.id.as_str();
    let opened = reopen(id, &graph.dirs, *settings, config)?;
    tracing::info!(graph_id = id, report = ?opened.report, "durable graph recovered");
    Ok(GraphState::durable(opened, id))
}

/// Recovers graph `id` from its files in `dirs` ([`open_dirs`]) with the
/// options of `config`. Blocking.
///
/// # Errors
///
/// As [`open_dirs`].
pub(crate) fn reopen(
    id: &str,
    dirs: &knotrel_runtime::GraphDirs,
    settings: GraphSettings,
    config: &ServerConfig,
) -> Result<OpenedGraph, String> {
    open_dirs(
        id,
        &dirs.wal,
        &dirs.snapshots,
        settings,
        options(config),
        config.dedup_window_size(),
    )
}

/// The canonical image of a bulk import of `nodes` and `edges` into graph
/// `id` of `tenant`, at `position`. Blocking.
///
/// # Errors
///
/// [`knotrel_storage::StoreError::InvalidImage`] if a node or an edge
/// repeats, or an edge's endpoint is not a node.
pub(crate) fn import_image(
    id: &str,
    tenant: Option<&str>,
    settings: &GraphSettings,
    position: CommitPosition,
    nodes: Vec<NodeRecord>,
    edges: Vec<EdgeRecord>,
) -> Result<LogicalImage, knotrel_storage::StoreError> {
    CheckpointCopy {
        graph_id: id.to_owned(),
        tenant_id: tenant.map(str::to_owned),
        config: graph_config(settings.engine, settings.limits, settings.lifecycle),
        position,
        nodes,
        edges,
    }
    .into_image()
}

/// Writes and syncs in `dirs` the files of a graph whose only content is
/// `image`: a checkpoint at `position`, and an empty log that starts there.
/// Blocking.
///
/// # Errors
///
/// The reason; the directory is then incomplete and must be removed.
pub(crate) fn stage_import(
    id: &str,
    dirs: &knotrel_runtime::GraphDirs,
    image: &LogicalImage,
    position: CommitPosition,
) -> Result<(), String> {
    dirs.create().map_err(|error| error.to_string())?;
    LocalLogStore::create(&dirs.wal, id, position, LocalLogOptions::default())
        .map_err(|error| format!("cannot create the log in {}: {error}", dirs.wal.display()))?;
    let state = CheckpointState {
        position,
        window: IdempotencyWindow::new(),
    };
    checkpoint_store(&dirs.snapshots)?
        .publish_checkpoint(&state, &mut image.source())
        .map(drop)
        .map_err(|error| format!("cannot write the checkpoint: {error}"))
}

/// Opens the files of [`stage_import`] in `dirs` and pairs them with
/// `graph`, the engine built from the same image, instead of building it
/// again. The checkpoint is read back once and verified. Blocking.
///
/// # Errors
///
/// The reason: a file cannot be read, or does not hold the imported graph.
pub(crate) fn open_imported(
    id: &str,
    dirs: &knotrel_runtime::GraphDirs,
    graph: ServiceGraph,
    config: &ServerConfig,
) -> Result<OpenedGraph, String> {
    let options = options(config);
    let (log, _) = LocalLogStore::open(&dirs.wal, id, log_options(options))
        .map_err(|error| format!("cannot open the log of graph {id}: {error}"))?;
    let (log, report) = knotrel_runtime::open_checkpointed(
        DurableStores {
            graph_id: id.to_owned(),
            log: Arc::new(log),
            checkpoints: Arc::new(checkpoint_store(&dirs.snapshots)?),
            options,
        },
        graph.node_count() as u64,
        graph.edge_count() as u64,
    )
    .map_err(|error| format!("cannot open imported graph {id}: {error}"))?;
    let mut sync = GraphSync::new(config.dedup_window_size());
    sync.restore_version(StateVersion::from(report.position.get()));
    Ok(OpenedGraph {
        graph,
        sync,
        log,
        report,
    })
}

/// The commit path options of `config`.
pub(crate) fn options(config: &ServerConfig) -> DurableOptions {
    DurableOptions {
        checkpoint_bytes: config.wal_checkpoint_bytes(),
        ..DurableOptions::default()
    }
}

/// Opens the durable default graph (`KNOTREL_MODE=durable`) in `dirs`,
/// `graphs/default/` of the data directory: creates its empty log on first
/// start (neither a log nor a checkpoint yet), then recovers it like any
/// durable graph. Blocking.
///
/// # Errors
///
/// The reason, for the configuration error: the server must not start with
/// an in-memory default graph instead (ADR 0019 decision 2). A directory
/// that holds checkpoints or snapshots but no log is refused, never
/// replaced by an empty log.
pub(crate) fn open_default(
    dirs: &knotrel_runtime::GraphDirs,
    config: &ServerConfig,
) -> Result<OpenedGraph, String> {
    let id = crate::api::DEFAULT_GRAPH_ID;
    let has_files =
        |dir: &Path| std::fs::read_dir(dir).is_ok_and(|mut entries| entries.next().is_some());
    if !has_files(&dirs.wal) {
        if has_files(&dirs.snapshots) {
            return Err(format!(
                "the default graph has files in {} but no log in {}; it is not started empty",
                dirs.snapshots.display(),
                dirs.wal.display()
            ));
        }
        prepare_dirs(id, &dirs.wal, &dirs.snapshots)?;
        tracing::info!(wal = %dirs.wal.display(), "durable default graph created");
    }
    let settings = GraphSettings {
        engine: config.engine(),
        limits: config.graph_limits(),
        lifecycle: config.topology_lifecycle(),
        inspection: config.inspection(),
    };
    let opened = reopen(id, dirs, settings, config)?;
    tracing::info!(graph_id = id, report = ?opened.report, "durable graph recovered");
    Ok(opened)
}

/// Prepares the files of new catalogued graph `graph` (its directories
/// exist) before its catalog record is published (ADR 0022 decision 2):
/// for a `knotrel/wal` graph, creates its empty log in `graph.dirs.wal`;
/// other kinds need nothing. Blocking.
///
/// # Errors
///
/// The reason; the creation then publishes nothing.
pub(crate) fn prepare(graph: &CataloguedGraph, settings: &GraphSettings) -> Result<(), String> {
    let _ = settings;
    if graph.kind.persistence() != Persistence::Wal {
        return Ok(());
    }
    prepare_dirs(graph.id.as_str(), &graph.dirs.wal, &graph.dirs.snapshots)
}

/// Creates the empty log of a new durable graph in `wal` and the checkpoint
/// directory `snapshots`, before its catalog record is published (ADR 0022
/// decision 2). Blocking.
///
/// # Errors
///
/// The reason; nothing is published then.
pub(crate) fn prepare_dirs(graph_id: &str, wal: &Path, snapshots: &Path) -> Result<(), String> {
    LocalLogStore::create(
        wal,
        graph_id,
        CommitPosition::ZERO,
        LocalLogOptions::default(),
    )
    .map_err(|error| format!("cannot create the log in {}: {error}", wal.display()))?;
    checkpoint_store(snapshots).map(drop)
}

/// A recovered durable graph: its engine, its synchronization state (whose
/// version is the commit position) and its commit path.
pub(crate) struct OpenedGraph {
    pub(crate) graph: ServiceGraph,
    pub(crate) sync: GraphSync,
    pub(crate) log: knotrel_runtime::DurableLog,
    /// What recovery did, for the startup log.
    pub(crate) report: knotrel_runtime::RecoveryReport,
}

/// Opens a durable graph's log in `wal` (truncating a torn tail), restores
/// its newest usable checkpoint from `snapshots` and replays the later
/// records (ADR 0019 decision 7). Blocking; run it before the graph serves.
///
/// # Errors
///
/// The reason, for the startup failure message: the graph must not be served
/// (a missing or locked log, corruption, a gap, a diverging record, or a
/// checkpoint of another graph or of incompatible settings).
pub(crate) fn open_dirs(
    graph_id: &str,
    wal: &Path,
    snapshots: &Path,
    settings: GraphSettings,
    options: DurableOptions,
    dedup_capacity: usize,
) -> Result<OpenedGraph, String> {
    let (log, _report) =
        LocalLogStore::open(wal, graph_id, log_options(options)).map_err(|error| match error {
            WalError::NotFound => format!("the log of graph {graph_id} is missing"),
            other => format!("cannot open the log of graph {graph_id}: {other}"),
        })?;
    let log: Arc<dyn LogStore> = Arc::new(log);
    open_stores(
        DurableStores {
            graph_id: graph_id.to_owned(),
            log,
            checkpoints: Arc::new(checkpoint_store(snapshots)?),
            options,
        },
        settings,
        dedup_capacity,
    )
}

/// Smallest log segment the server starts: 256 KiB.
pub(crate) const MIN_SEGMENT_BYTES: u64 = 256 * 1024;

/// The log options of a durable graph whose automatic checkpoints follow
/// `options`: segments of a quarter of
/// [`DurableOptions::checkpoint_bytes`], from [`MIN_SEGMENT_BYTES`] to
/// [`DEFAULT_SEGMENT_BYTES`] (the latter also when automatic checkpoints are
/// off).
///
/// Only a closed segment wholly below the retained floor (the older of the
/// two newest checkpoints) can be removed, so the segment size bounds how
/// late space comes back: with segments of a quarter of the checkpoint
/// interval, a log in steady state keeps roughly two intervals and one
/// segment. With segments larger than the interval, nothing is removed
/// until a whole segment has been written, and the log-size estimate that
/// triggers checkpoints counts the whole active segment, so it also bounds
/// that estimate's overshoot to a quarter of the threshold. The segment
/// size does not change the segment format: a log written with another size
/// opens unchanged, and its active segment closes at the next append past
/// the new size.
pub(crate) fn log_options(options: DurableOptions) -> LocalLogOptions {
    let segment_bytes = match options.checkpoint_bytes {
        0 => DEFAULT_SEGMENT_BYTES,
        bytes => (bytes / 4).clamp(MIN_SEGMENT_BYTES, DEFAULT_SEGMENT_BYTES),
    };
    LocalLogOptions {
        segment_bytes,
        ..LocalLogOptions::default()
    }
}

/// [`open_dirs`] on already-opened stores (tests use in-memory logs).
///
/// After recovery, removes the log segments that retention allows, so space
/// a truncation hold kept before a restart comes back without waiting for
/// the next checkpoint (ADR 0019 decision 7). The floor is the retained floor
/// of the checkpoints, and never above the checkpoint recovery restored,
/// whose later records the log must keep. A failed removal is logged and
/// leaves the graph serving; the next checkpoint tries again.
pub(crate) fn open_stores(
    stores: DurableStores,
    settings: GraphSettings,
    dedup_capacity: usize,
) -> Result<OpenedGraph, String> {
    open_until(stores, None, settings, dedup_capacity)
}

/// [`open_stores`] for a replica's copy: only up to what its files show to be
/// committed ([`knotrel_runtime::recover_committed`]).
pub(crate) fn open_committed(
    stores: DurableStores,
    settings: GraphSettings,
    dedup_capacity: usize,
) -> Result<OpenedGraph, String> {
    open_until(stores, Some(CommitPosition::ZERO), settings, dedup_capacity)
}

fn open_until(
    stores: DurableStores,
    known: Option<CommitPosition>,
    settings: GraphSettings,
    dedup_capacity: usize,
) -> Result<OpenedGraph, String> {
    let graph_id = stores.graph_id.clone();
    let build = |image: Option<&LogicalImage>, position: CommitPosition| {
        let graph = match image {
            None => ServiceGraph::empty(
                settings.engine,
                settings.limits,
                settings.lifecycle,
                settings.inspection,
            ),
            Some(image) => {
                check_checkpoint(image, settings)?;
                crate::snapshot::build_graph(image, settings)?
            }
        };
        let mut sync = GraphSync::new(dedup_capacity);
        sync.restore_version(StateVersion::from(position.get()));
        Ok((graph, sync, position))
    };
    let replay = |(graph, sync, position): &mut (ServiceGraph, GraphSync, CommitPosition),
                  record: &LogRecord| {
        let reached = replay(graph, sync, *position, record)?;
        *position = reached;
        Ok(reached)
    };
    let recovered = match known {
        None => knotrel_runtime::recover(stores, build, replay),
        Some(known) => knotrel_runtime::recover_committed(stores, known, build, replay),
    }
    .map_err(|error| format!("cannot recover graph {graph_id}: {error}"))?;
    let Recovered {
        state, log, report, ..
    } = recovered;
    let (graph, sync, _) = state;
    reclaim_after_recovery(
        log.log().as_ref(),
        log.checkpoints().retained_floor(),
        report.checkpoint,
    );
    Ok(OpenedGraph {
        graph,
        sync,
        log,
        report,
    })
}

/// Removes the segments retention allows once `log` is recovered from the
/// checkpoint at `restored` (`None`: replayed from the graph's creation, so
/// nothing is removed), given the checkpoint store's `retained` floor; returns
/// how many. Errors are logged, never returned: the segments then stay until
/// the next checkpoint. See [`open_stores`].
pub(crate) fn reclaim_after_recovery(
    log: &dyn LogStore,
    retained: Result<Option<CommitPosition>, knotrel_storage::StoreError>,
    restored: Option<CommitPosition>,
) -> usize {
    let floor = match retained {
        Ok(Some(floor)) => restored.map(|restored| floor.min(restored)),
        Ok(None) => None,
        Err(error) => {
            tracing::warn!(graph_id = log.graph_id(), %error, "cannot list checkpoints; log segments kept until the next checkpoint");
            None
        }
    };
    let Some(floor) = floor else { return 0 };
    match log.remove_segments(floor) {
        Ok(removed) => {
            if removed > 0 {
                tracing::info!(
                    graph_id = log.graph_id(),
                    removed_segments = removed,
                    "log segments removed after recovery"
                );
            }
            removed
        }
        Err(error) => {
            tracing::warn!(graph_id = log.graph_id(), %error, "log segment removal failed; segments kept until the next checkpoint");
            0
        }
    }
}

/// Checks that a checkpoint image can become this durable graph under
/// `settings`.
fn check_checkpoint(image: &LogicalImage, settings: GraphSettings) -> Result<(), String> {
    let config = &image.header().config;
    if config.authority != AUTHORITY || config.persistence != PERSISTENCE {
        return Err(format!(
            "checkpoint has authority {:?} and persistence {:?}, not knotrel and wal",
            config.authority, config.persistence
        ));
    }
    let over = |count: u64, limit: Option<usize>| limit.is_some_and(|limit| count > limit as u64);
    let header = image.header();
    if over(header.node_count, settings.limits.max_nodes)
        || over(header.edge_count, settings.limits.max_edges)
    {
        return Err(format!(
            "checkpoint has {} nodes and {} edges, over the configured limits",
            header.node_count, header.edge_count
        ));
    }
    let flagged = image.nodes().iter().any(|node| !node.active)
        || image.edges().iter().any(|edge| !edge.enabled);
    if flagged && !settings.lifecycle {
        return Err(
            "checkpoint has inactive nodes or disabled edges and KNOTREL_TOPOLOGY_LIFECYCLE is off"
                .into(),
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_outcome_fits_its_bound() {
        use knotrel_core::{GraphError, LifecycleError};
        let max = u64::MAX;
        let mut outcomes: Vec<Outcome> = [
            GraphError::NodeLimitExceeded { limit: usize::MAX },
            GraphError::EdgeLimitExceeded { limit: usize::MAX },
            GraphError::SelfLoop { node: max },
            GraphError::UnknownNode { node: max },
        ]
        .into_iter()
        .map(Outcome::from)
        .collect();
        outcomes.extend(
            [
                LifecycleError::UnknownEdge {
                    source: max,
                    target: max,
                },
                LifecycleError::ConflictingNode { node: max },
                LifecycleError::ConflictingEdge {
                    source: max,
                    target: max,
                },
            ]
            .into_iter()
            .map(Outcome::from),
        );
        outcomes.push(Outcome::Error {
            code: ErrorCode::TopologyLifecycleDisabled,
            message: crate::api::LIFECYCLE_DISABLED_MESSAGE.to_owned(),
            expected_sequence: Some(max),
        });
        for outcome in &outcomes {
            let encoded = encode_outcomes(std::slice::from_ref(outcome));
            assert!(
                (encoded.len() as u64 - 5) <= OUTCOME_BOUND_BYTES,
                "{outcome:?}"
            );
        }
        assert!(encode_outcomes(&outcomes).len() as u64 <= outcomes_bound(outcomes.len()));
        assert_eq!(outcomes_bound(0), 5);
    }

    fn n(id: u64) -> WireNode {
        WireNode(id)
    }

    #[test]
    fn operations_round_trip_and_the_kind_changes_the_digest() {
        let operations = vec![
            Operation::AddNode { node: n(1) },
            Operation::Link {
                source: n(1),
                target: n(u64::MAX),
            },
            Operation::Cut {
                source: n(2),
                target: n(3),
            },
            Operation::Connected {
                source: n(4),
                target: n(5),
            },
            Operation::SetNodeActive {
                node: n(6),
                active: false,
            },
            Operation::SetEdgeEnabled {
                source: n(7),
                target: n(8),
                enabled: true,
            },
            Operation::RemoveNode { node: n(9) },
            Operation::NodeState { node: n(10) },
            Operation::EdgeState {
                source: n(11),
                target: n(12),
            },
        ];
        let encoded = encode_operations(RequestKind::Batch, &operations);
        let (kind, decoded) = decode_operations(&encoded).unwrap();
        assert_eq!(kind, RequestKind::Batch);
        assert_eq!(encode_operations(RequestKind::Batch, &decoded), encoded);
        let single = encode_operations(RequestKind::Operation, &operations[..1]);
        let batch = encode_operations(RequestKind::Batch, &operations[..1]);
        assert_ne!(request_digest(&single), request_digest(&batch));
        assert_eq!(request_digest(&single).len(), 32);
        // Truncations and garbage are refused, never panic.
        for len in 0..encoded.len() {
            assert!(decode_operations(&encoded[..len]).is_err(), "{len}");
        }
        let mut huge = encoded.clone();
        huge[2..6].copy_from_slice(&u32::MAX.to_le_bytes());
        assert!(decode_operations(&huge).is_err());
        let mut version = encoded;
        version[0] = 2;
        assert!(decode_operations(&version).unwrap_err().contains("version"));
    }

    #[test]
    fn outcomes_round_trip_and_replay_ignores_messages() {
        let outcomes = vec![
            Outcome::Changed { changed: true },
            Outcome::Connected { connected: false },
            Outcome::NodeState {
                registered: true,
                active: false,
            },
            Outcome::EdgeState {
                registered: true,
                enabled: false,
                effective: false,
            },
            Outcome::Error {
                code: ErrorCode::UnknownNode,
                message: "unknown node 7".into(),
                expected_sequence: None,
            },
            Outcome::Error {
                code: ErrorCode::NodeLimitExceeded,
                message: "é".repeat(40_000),
                expected_sequence: Some(3),
            },
        ];
        let encoded = encode_outcomes(&outcomes);
        let decoded = decode_outcomes(&encoded).unwrap();
        assert_eq!(decoded.len(), outcomes.len());
        assert_eq!(encode_outcomes(&decoded), encoded);
        for (a, b) in outcomes.iter().zip(&decoded) {
            assert!(same_outcome(a, b));
        }
        let reworded = Outcome::Error {
            code: ErrorCode::UnknownNode,
            message: "node 7 is not registered".into(),
            expected_sequence: None,
        };
        assert!(same_outcome(&outcomes[4], &reworded));
        assert!(!same_outcome(&outcomes[4], &outcomes[5]));
        assert!(!same_outcome(&outcomes[0], &outcomes[1]));
        assert_eq!(changes(&outcomes), 1);
        for len in 0..encoded.len().min(64) {
            assert!(decode_outcomes(&encoded[..len]).is_err(), "{len}");
        }
    }

    #[test]
    fn malformed_records_are_refused() {
        // Unknown request kind, operation tag and trailing bytes.
        assert!(
            decode_operations(&[ENCODING_VERSION, 9, 0, 0, 0, 0])
                .unwrap_err()
                .contains("kind")
        );
        let mut tag = vec![ENCODING_VERSION, 1, 1, 0, 0, 0, 99];
        tag.extend([0; 17]);
        assert!(decode_operations(&tag).is_err());
        let mut trailing =
            encode_operations(RequestKind::Operation, &[Operation::AddNode { node: n(1) }]);
        trailing.push(0);
        assert!(
            decode_operations(&trailing)
                .unwrap_err()
                .contains("trailing")
        );
        // An invalid flag byte.
        let mut flag = encode_operations(
            RequestKind::Operation,
            &[Operation::SetNodeActive {
                node: n(1),
                active: true,
            }],
        );
        *flag.last_mut().unwrap() = 7;
        assert!(decode_operations(&flag).unwrap_err().contains("flag"));

        // Outcomes: unknown tag, unknown error code, invalid flag.
        let mut tag = vec![ENCODING_VERSION, 1, 0, 0, 0, 99];
        tag.extend([0; 8]);
        assert!(decode_outcomes(&tag).is_err());
        let error = Outcome::Error {
            code: ErrorCode::UnknownNode,
            message: "m".into(),
            expected_sequence: None,
        };
        let encoded = encode_outcomes(std::slice::from_ref(&error));
        let spelling = b"unknown_node";
        let at = encoded
            .windows(spelling.len())
            .position(|window| window == spelling)
            .unwrap();
        let mut code = encoded.clone();
        code[at + spelling.len() - 1] = b'x';
        assert!(decode_outcomes(&code).unwrap_err().contains("code"));
        let mut flag = encoded;
        *flag.last_mut().unwrap() = 5;
        assert!(decode_outcomes(&flag).unwrap_err().contains("flag"));
    }

    #[test]
    fn idempotency_keys_are_one_short_printable_header() {
        use axum::http::{HeaderMap, HeaderValue};
        let with = |values: &[&[u8]]| {
            let mut headers = HeaderMap::new();
            for value in values {
                headers.append("idempotency-key", HeaderValue::from_bytes(value).unwrap());
            }
            idempotency_key(&headers)
        };
        assert_eq!(with(&[]), Ok(None));
        assert_eq!(with(&[b"k-1"]), Ok(Some("k-1".into())));
        assert_eq!(with(&[&[b'a'; 64]]), Ok(Some("a".repeat(64))));
        assert!(with(&[b""]).is_err());
        assert!(with(&[&[b'a'; 65]]).is_err());
        assert!(with(&[b"tab\there"]).is_err());
        assert!(with(&[b"a", b"b"]).is_err());
    }
}
