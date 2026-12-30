//! Bounded CPU work and exclusive graph ownership for each request.

use crate::graph::ServiceGraph;
use crate::{
    Lifecycle, ServerMode,
    api::{
        BatchItemError, DEFAULT_GRAPH_ID, DuplicateStatus, ErrorCode, FeederDuplicateResponse,
        FeederEventsRequest, FeederEventsResponse, FeederOperation, FeederResult, GapRequest,
        GapResponse, HeartbeatRequest, HeartbeatResponse, HistoricalOutcome, ImportMode,
        ImportRequest, ImportResponse, MAX_EVENT_ID_BYTES, MAX_LEASE_DURATION_MS,
        MAX_SOURCE_POSITION_BYTES, MIN_LEASE_DURATION_MS, Operation, Outcome, PartialBatchFailure,
        Query, RequiredAction, SessionRequest, SessionResponse, WireOp,
    },
    metrics::{
        CatchupInterval, CatchupKind, CatchupRecorder, CompletedCatchup, Desynchronization,
        FeederEventResult, FeederRejection, GraphOp, ImportObservation, JobClock, JobKind,
        LockTimer, PendingOutcome, Rejection, ServiceTelemetry, Uncertainty,
    },
};
#[cfg(test)]
use knotrel_core::ConnectivityGraph;
use knotrel_core::{EngineConfig, GraphError};
use knotrel_runtime::{
    AdmissionLimits, AdmitError, Admitted, FencedError, GraphHandle, GraphSync, GraphUnavailable,
    Growth, Runtime, SessionError,
};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
/// Admission permits of the feeder control lane: one heartbeat and one
/// session registration in flight.
pub(crate) const FEEDER_CONTROL_PERMITS: usize = 2;

/// Which admission semaphore a graph job (or an import) uses.
///
/// Feeder requests have their own lanes so that query load can never refuse
/// them, and the control lane (session, heartbeat) is separate from the data
/// lane (events, barrier, gap) so that lease renewal never waits for a burst
/// of feeder data jobs. Every lane only gates admission: after it, jobs share
/// the same worker path and graph lock. The import lane is the single import
/// permit: imports take it in [`Service::acquire_import_permit`], never
/// through `admit_on`.
///
/// The labels are the `lane` label values of the admission metrics
/// (`docs/observability-contract.md`, section 21); they are frozen.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Lane {
    /// Queries, stats, inspection and standalone mutations.
    Shared,
    /// Feeder events, barriers and gap declarations.
    FeederData,
    /// Feeder session registration and heartbeats.
    FeederControl,
    /// The single import permit.
    Import,
}

impl Lane {
    /// Every lane, in exposition order.
    pub(crate) const ALL: [Self; 4] = [
        Self::Shared,
        Self::FeederData,
        Self::FeederControl,
        Self::Import,
    ];

    /// The `lane` label value.
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Shared => "shared",
            Self::FeederData => "feeder_data",
            Self::FeederControl => "feeder_control",
            Self::Import => "import",
        }
    }

    /// The runtime admission lane, or `None` for the import lane, whose
    /// permit is the runtime's process-wide import permit.
    fn runtime_lane(self) -> Option<knotrel_runtime::Lane> {
        match self {
            Self::Shared => Some(knotrel_runtime::Lane::Shared),
            Self::FeederData => Some(knotrel_runtime::Lane::FeederData),
            Self::FeederControl => Some(knotrel_runtime::Lane::FeederControl),
            Self::Import => None,
        }
    }

    /// Whether HTTP can admit work on this lane in `mode`: only the shared
    /// lane exists in standalone mode, whose router refuses feeder and
    /// import requests before admission.
    pub(crate) fn reachable_in(self, mode: ServerMode) -> bool {
        self == Self::Shared || mode == ServerMode::SourceManaged
    }
}

static START_INSTANT: std::sync::LazyLock<Instant> = std::sync::LazyLock::new(Instant::now);

#[cfg(any(test, feature = "test-support"))]
static CLOCK_OFFSET_MILLIS: AtomicU64 = AtomicU64::new(0);

pub(crate) fn monotonic_now() -> Instant {
    #[cfg(any(test, feature = "test-support"))]
    {
        Instant::now() + Duration::from_millis(CLOCK_OFFSET_MILLIS.load(Ordering::Acquire))
    }
    #[cfg(not(any(test, feature = "test-support")))]
    {
        Instant::now()
    }
}

fn instant_to_millis(instant: Instant) -> u64 {
    instant.duration_since(*START_INSTANT).as_millis() as u64
}

/// Maps a label produced by [`EngineConfig::as_str`] back to its engine.
/// An unknown label is a programming error and fails loudly instead of
/// silently substituting an engine.
fn engine_from_label(label: &str) -> EngineConfig {
    [
        EngineConfig::CompactBfs,
        EngineConfig::EulerTour,
        EngineConfig::Hdt,
        EngineConfig::ClusterForest,
    ]
    .into_iter()
    .find(|engine| engine.as_str() == label)
    .unwrap_or_else(|| panic!("engine label {label:?} does not come from EngineConfig::as_str"))
}

pub(crate) fn now_to_millis() -> u64 {
    instant_to_millis(monotonic_now())
}

/// Advances the mock monotonic clock by the specified duration for deterministic testing.
///
/// Only available when the `test-support` feature is enabled.
#[cfg(any(test, feature = "test-support"))]
pub fn advance_clock(duration: Duration) {
    CLOCK_OFFSET_MILLIS.fetch_add(duration.as_millis() as u64, Ordering::Release);
}

/// Resets the mock monotonic clock offset back to zero.
///
/// Only available when the `test-support` feature is enabled.
#[cfg(any(test, feature = "test-support"))]
pub fn reset_clock() {
    CLOCK_OFFSET_MILLIS.store(0, Ordering::Release);
}

/// Locks the mock monotonic clock mutex during tests to prevent concurrent clock mutations.
///
/// Only available when the `test-support` feature is enabled.
#[cfg(any(test, feature = "test-support"))]
static CLOCK_TEST_MUTEX: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Acquires the lock on the test clock for deterministic testing.
#[cfg(any(test, feature = "test-support"))]
pub async fn lock_clock_for_test() -> tokio::sync::MutexGuard<'static, ()> {
    CLOCK_TEST_MUTEX.lock().await
}

/// Feeder synchronization status and the packed lock-free readiness word
/// live in the runtime (WP-R PR 3 of #156); the server keeps their wire
/// serialization ([`wire_status`]) and the published atomic.
pub(crate) use knotrel_runtime::{ReadinessWord as PublishedReadiness, SyncStatus};

/// Serializes a [`SyncStatus`] as its `snake_case` wire name. The runtime
/// has no serde dependency, so wire structs name this module in
/// `#[serde(with = ...)]`.
pub(crate) mod wire_status {
    use super::SyncStatus;

    /// Serializes `status` as its wire name.
    pub(crate) fn serialize<S: serde::Serializer>(
        status: &SyncStatus,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(status.as_str())
    }

    /// [`serialize`] for an optional status; `None` serializes as `null`.
    pub(crate) mod option {
        use super::SyncStatus;

        /// Serializes `status` as its wire name or `null`.
        pub(crate) fn serialize<S: serde::Serializer>(
            status: &Option<SyncStatus>,
            serializer: S,
        ) -> Result<S::Ok, S::Error> {
            match status {
                Some(status) => serializer.serialize_str(status.as_str()),
                None => serializer.serialize_none(),
            }
        }
    }
}

pub(crate) use knotrel_runtime::CanonicalOp;

/// Validates one event's shape and resolves its canonical operation (the
/// runtime's duplicate-detection fingerprint, [`CanonicalOp`]).
///
/// Lifecycle operations without lifecycle support return
/// [`FeederError::TopologyLifecycleDisabled`] before their fields are
/// checked. `active` and `enabled` on any other operation are
/// `invalid_request`, whatever the setting.
pub(crate) fn canonical_op(
    event: &crate::api::FeederEvent,
    lifecycle: bool,
) -> Result<CanonicalOp, FeederError> {
    let operation = match &event.op {
        WireOp::Known(operation) => *operation,
        // The unknown name is client input and is never quoted (T1.9).
        WireOp::Unknown(_) => {
            return Err(FeederError::InvalidRequest(if lifecycle {
                "unsupported operation; must be link, cut, add_node, progress, \
                 set_node_active, set_edge_enabled, or remove_node"
                    .to_owned()
            } else {
                "unsupported operation; must be link, cut, add_node, or progress".to_owned()
            }));
        }
    };
    let is_lifecycle = matches!(
        operation,
        FeederOperation::SetNodeActive
            | FeederOperation::SetEdgeEnabled
            | FeederOperation::RemoveNode
    );
    if is_lifecycle && !lifecycle {
        return Err(FeederError::TopologyLifecycleDisabled);
    }
    let flags = (event.active, event.enabled);
    let endpoints = |name: &str| {
        let (Some(source), Some(target), None) = (event.source, event.target, event.node) else {
            return Err(FeederError::InvalidRequest(format!(
                "{name} operation requires source and target, and must not have node"
            )));
        };
        Ok((source.0.min(target.0), source.0.max(target.0)))
    };
    let single = |name: &str| {
        let (Some(node), None, None) = (event.node, event.source, event.target) else {
            return Err(FeederError::InvalidRequest(format!(
                "{name} operation requires node, and must not have source or target"
            )));
        };
        Ok(node.0)
    };
    let no_flags = |name: &str| {
        if flags == (None, None) {
            Ok(())
        } else {
            Err(FeederError::InvalidRequest(format!(
                "{name} operation must not have active or enabled"
            )))
        }
    };
    match operation {
        FeederOperation::Link => {
            let (source, target) = endpoints("link")?;
            no_flags("link")?;
            Ok(CanonicalOp::Link { source, target })
        }
        FeederOperation::Cut => {
            let (source, target) = endpoints("cut")?;
            no_flags("cut")?;
            Ok(CanonicalOp::Cut { source, target })
        }
        FeederOperation::AddNode => {
            let node = single("add_node")?;
            no_flags("add_node")?;
            Ok(CanonicalOp::AddNode { node })
        }
        FeederOperation::Progress => {
            if event.node.is_some() || event.source.is_some() || event.target.is_some() {
                return Err(FeederError::InvalidRequest(
                    "progress operation must not have node, source, or target".into(),
                ));
            }
            no_flags("progress")?;
            Ok(CanonicalOp::Progress)
        }
        FeederOperation::SetNodeActive => {
            let node = single("set_node_active")?;
            let (Some(active), None) = flags else {
                return Err(FeederError::InvalidRequest(
                    "set_node_active operation requires active, and must not have enabled".into(),
                ));
            };
            Ok(CanonicalOp::SetNodeActive { node, active })
        }
        FeederOperation::SetEdgeEnabled => {
            let (source, target) = endpoints("set_edge_enabled")?;
            let (None, Some(enabled)) = flags else {
                return Err(FeederError::InvalidRequest(
                    "set_edge_enabled operation requires enabled, and must not have active".into(),
                ));
            };
            Ok(CanonicalOp::SetEdgeEnabled {
                source,
                target,
                enabled,
            })
        }
        FeederOperation::RemoveNode => {
            let node = single("remove_node")?;
            no_flags("remove_node")?;
            Ok(CanonicalOp::RemoveNode { node })
        }
    }
}

/// Builds an import candidate off-lock from the request's nodes and edges.
///
/// Without lifecycle support, any flagged entry rejects the import with
/// `topology_lifecycle_disabled` before anything is built; otherwise the
/// legacy ordered loop runs unchanged. With lifecycle support, the complete
/// registered topology, including inactive nodes and disabled edges, is
/// built by [`LifecycleGraph::try_from_topology`](knotrel_core::LifecycleGraph::try_from_topology).
fn build_import_candidate(
    nodes: Vec<crate::api::ImportNode>,
    edges: Vec<crate::api::WireEdge>,
    engine: EngineConfig,
    limits: knotrel_core::GraphLimits,
    topology_lifecycle: bool,
    inspection: bool,
) -> Result<ServiceGraph, FeederError> {
    // The inspection index is built off-lock from the request, like the
    // candidate itself: O(V log V) for V distinct IDs, before publication.
    let order = inspection.then(|| {
        nodes
            .iter()
            .map(|node| node.node.0)
            .chain(edges.iter().flat_map(|edge| [edge.source.0, edge.target.0]))
            .collect::<std::collections::BTreeSet<u64>>()
    });
    let self_loop = || {
        FeederError::Domain(
            ErrorCode::SelfLoop,
            "self-loops are forbidden in simple undirected graphs".into(),
        )
    };
    let limit_error = |error: GraphError, fallback: ErrorCode| match error {
        GraphError::NodeLimitExceeded { limit } => FeederError::Domain(
            ErrorCode::NodeLimitExceeded,
            format!("node limit {limit} exceeded"),
        ),
        GraphError::EdgeLimitExceeded { limit } => FeederError::Domain(
            ErrorCode::EdgeLimitExceeded,
            format!("edge limit {limit} exceeded"),
        ),
        GraphError::SelfLoop { .. } => self_loop(),
        _ => FeederError::Domain(fallback, error.to_string()),
    };
    if !topology_lifecycle {
        if nodes.iter().any(|node| node.active.is_some())
            || edges.iter().any(|edge| edge.enabled.is_some())
        {
            return Err(FeederError::TopologyLifecycleDisabled);
        }
        let mut candidate = knotrel_core::ConnectivityGraph::with_limits(engine, limits);
        for node in nodes {
            candidate
                .add_node(node.node.0)
                .map_err(|err| limit_error(err, ErrorCode::InvalidNode))?;
        }
        for edge in edges {
            if edge.source.0 == edge.target.0 {
                return Err(self_loop());
            }
            candidate
                .link(edge.source.0, edge.target.0)
                .map_err(|err| limit_error(err, ErrorCode::InvalidEdge))?;
        }
        return Ok(ServiceGraph::from_parts(
            crate::graph::Topology::Plain(candidate),
            order,
        ));
    }
    let node_specs: Vec<knotrel_core::NodeSpec> = nodes
        .into_iter()
        .map(|node| knotrel_core::NodeSpec {
            node: node.node.0,
            active: node.active.unwrap_or(true),
        })
        .collect();
    let edge_specs: Vec<knotrel_core::EdgeSpec> = edges
        .into_iter()
        .map(|edge| knotrel_core::EdgeSpec {
            source: edge.source.0,
            target: edge.target.0,
            enabled: edge.enabled.unwrap_or(true),
        })
        .collect();
    knotrel_core::LifecycleGraph::try_from_topology(engine, limits, &node_specs, &edge_specs)
        .map(|graph| ServiceGraph::from_parts(crate::graph::Topology::Lifecycle(graph), order))
        .map_err(|error| match error {
            knotrel_core::LifecycleError::Graph(error) => {
                limit_error(error, ErrorCode::InvalidEdge)
            }
            other => {
                let (code, message) = crate::api::lifecycle_error_code(other);
                FeederError::Domain(code, message)
            }
        })
}

/// Maps a lifecycle event's result to the event loop's domain error pair.
///
/// Prevalidation rejects lifecycle events for a plain graph, so the
/// unsupported branch is defensive and still reports an error.
fn lifecycle_event(result: crate::graph::LifecycleResult) -> Result<bool, (ErrorCode, String)> {
    match result {
        Ok(changed) => Ok(changed),
        Err(crate::graph::LifecycleFailure::Domain(error)) => {
            Err(crate::api::lifecycle_error_code(error))
        }
        Err(crate::graph::LifecycleFailure::Unsupported) => Err((
            ErrorCode::TopologyLifecycleDisabled,
            crate::api::LIFECYCLE_DISABLED_MESSAGE.into(),
        )),
    }
}

#[cfg(test)]
use knotrel_runtime::DedupWindow;
pub(crate) use knotrel_runtime::{DedupEntry, DedupLookup};

fn fresh_instance_id() -> String {
    use std::sync::atomic::{AtomicU64, Ordering};
    static COUNTER: AtomicU64 = AtomicU64::new(1);
    let count = COUNTER.fetch_add(1, Ordering::Relaxed);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let pid = std::process::id();
    format!("srv-{pid:x}-{nanos:016x}-{count:04x}")
}

/// Encodes an opaque source position into an RFC 3986 percent-encoded string.
pub fn percent_encode_position(pos: &str) -> String {
    let mut encoded = String::with_capacity(pos.len() * 3);
    for b in pos.bytes() {
        match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'_' | b'~' => {
                encoded.push(char::from(b));
            }
            _ => {
                encoded.push_str(&format!("%{:02X}", b));
            }
        }
    }
    encoded
}

/// Decodes a percent-encoded source position back to its raw UTF-8 string representation.
#[allow(dead_code)]
pub fn percent_decode_position(input: &str) -> Option<String> {
    let bytes = input.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return None;
            }
            let h1 = char::from(bytes[i + 1]).to_digit(16)? as u8;
            let h2 = char::from(bytes[i + 2]).to_digit(16)? as u8;
            decoded.push((h1 << 4) | h2);
            i += 3;
        } else {
            decoded.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(decoded).ok()
}

fn validate_replacement_precondition(
    state: &GraphState,
    if_match: &str,
) -> Result<(), FeederError> {
    let trimmed = if_match.trim();

    // Reject weak entity tags
    if trimmed.starts_with("W/") || trimmed.starts_with("w/") {
        return Err(FeederError::PreconditionFailed(
            "weak entity tags are not supported in If-Match header".into(),
        ));
    }

    // Reject wildcard
    if trimmed == "*" {
        return Err(FeederError::PreconditionFailed(
            "wildcard If-Match is not supported for replacement import".into(),
        ));
    }

    // Reject list forms (multiple entity tags)
    if trimmed.contains(',') {
        return Err(FeederError::PreconditionFailed(
            "multiple entity tags in If-Match header are not supported".into(),
        ));
    }

    // Must be enclosed in double quotes with length at least 2
    if !trimmed.starts_with('"') || !trimmed.ends_with('"') || trimmed.len() < 2 {
        return Err(FeederError::PreconditionFailed(
            "If-Match header must be enclosed in double quotes".into(),
        ));
    }

    // Extract content inside the quotes
    let inner = &trimmed[1..trimmed.len() - 1];

    // Reject repeated quotes or embedded quotes (e.g. ""1.0.pos"")
    if inner.contains('"') {
        return Err(FeederError::PreconditionFailed(
            "invalid repeated or embedded quotes in If-Match header".into(),
        ));
    }

    let parts: Vec<&str> = inner.split('.').collect();
    if parts.len() != 3 {
        return Err(FeederError::PreconditionFailed(
            "malformed composite If-Match header; expected '<generation>.<state_version>.<percent_encoded_source_position>'".into(),
        ));
    }

    if parts[0].is_empty() || !parts[0].bytes().all(|b| b.is_ascii_digit()) {
        return Err(FeederError::PreconditionFailed(
            "non-numeric generation in If-Match header".into(),
        ));
    }
    let expected_gen: u64 = parts[0].parse().map_err(|_| {
        FeederError::PreconditionFailed("generation in If-Match header exceeds u64 bounds".into())
    })?;

    let expected_ver = parts[1];
    if expected_ver.is_empty() || !expected_ver.bytes().all(|b| b.is_ascii_digit()) {
        return Err(FeederError::PreconditionFailed(
            "invalid state_version in If-Match header; must be decimal integer".into(),
        ));
    }

    let expected_pos_encoded = parts[2];

    let live_ver = state.version_string();
    let live_pos = state.sync.source_position().unwrap_or("");
    let live_pos_encoded = percent_encode_position(live_pos);

    if expected_gen != state.sync.generation()
        || expected_ver != live_ver
        || expected_pos_encoded != live_pos_encoded
    {
        return Err(FeederError::PreconditionFailed(format!(
            "If-Match does not match current state '\"{}.{}.{}\"'",
            state.sync.generation(),
            live_ver,
            live_pos_encoded
        )));
    }
    Ok(())
}

/// Checks a source position (`source_position`, `prev_source_position`,
/// import `source_position`, `barrier_source_position`) against the
/// documented bound: 1 to [`MAX_SOURCE_POSITION_BYTES`] bytes of UTF-8.
/// The bound counts bytes, not characters: a multibyte string may be refused
/// below 256 characters.
fn check_source_position(field: &str, value: &str) -> Result<(), FeederError> {
    if value.is_empty() || value.len() > MAX_SOURCE_POSITION_BYTES {
        return Err(FeederError::InvalidRequest(format!(
            "{field} must be 1 to {MAX_SOURCE_POSITION_BYTES} bytes of UTF-8, got {} bytes",
            value.len()
        )));
    }
    Ok(())
}

/// [`check_source_position`] for an optional field: an absent value is
/// accepted, a present one must be 1 to 256 bytes.
fn check_optional_source_position(field: &str, value: Option<&str>) -> Result<(), FeederError> {
    value.map_or(Ok(()), |value| check_source_position(field, value))
}

/// Checks an `event_id` against the documented bound: at most
/// [`MAX_EVENT_ID_BYTES`] bytes of UTF-8 (bytes, not characters).
fn check_event_id(value: &str) -> Result<(), FeederError> {
    if value.len() > MAX_EVENT_ID_BYTES {
        return Err(FeederError::InvalidRequest(format!(
            "event_id must not exceed {MAX_EVENT_ID_BYTES} bytes of UTF-8, got {} bytes",
            value.len()
        )));
    }
    Ok(())
}

/// Feeder protocol or admission errors.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FeederError {
    /// The single import permit is held by a concurrent import (HTTP 503
    /// `import_in_progress`). Only imports produce it.
    ImportInProgress,
    /// The request's feeder admission lane is exhausted (HTTP 503 `busy`):
    /// [`Lane::FeederData`] for events, barrier and gap, [`Lane::FeederControl`]
    /// for session and heartbeat. Nothing of the request was applied.
    LaneBusy(Lane),
    Unavailable,
    /// The graph is still being restored at startup (HTTP 503
    /// `unavailable` on every route); see [`ServiceError::Loading`].
    Loading,
    ModeMismatch,
    /// Feeder request on a durable (`knotrel/wal`) graph, whose own log is
    /// the source of truth (HTTP 409 `authority_mismatch`, ADR 0019).
    AuthorityMismatch,
    StaleInstanceId(String),
    InvalidInstanceId(String),
    InvalidGraphId(String),
    SessionRequired,
    FencedSession,
    LeaseExpired,
    GraphAlreadyInitialized,
    GraphUninitialized,
    GraphDesynchronized,
    GenerationExhausted,
    StaleGeneration(String),
    SourceMismatch(String),
    SourceEpochMismatch(String),
    OutOfOrderSequence {
        expected: u64,
        received: u64,
    },
    SourcePredecessorMismatch(String),
    ConflictingDuplicate(String),
    UnverifiableDuplicate(String),
    SequenceExhausted,
    PreconditionFailed(String),
    InvalidLeaseDuration,
    MalformedJson,
    UnprocessableJson(String),
    PayloadTooLarge,
    Domain(ErrorCode, String),
    InvalidRequest(String),
    BarrierPositionMismatch {
        expected: String,
    },
    BarrierNotReached {
        expected: u64,
        received: u64,
    },
    SupersededBarrier {
        expected: u64,
        received: u64,
    },
    /// A lifecycle event or import entry without lifecycle support.
    TopologyLifecycleDisabled,
    /// The created graph started deleting after its lookup (HTTP 404
    /// `graph_not_found`); never produced by the default graph.
    GraphGone,
    /// A memory budget refused the request before it applied anything
    /// (ADR 0023): events that could grow the graph, or an import whose
    /// graph does not fit.
    Memory(crate::residency::MemoryRefusal),
    /// The unloaded graph could not be loaded (HTTP 503
    /// `graph_load_failed`).
    GraphLoadFailed,
    /// In cluster mode, this node did not serve the created graph
    /// (ADR 0027): see [`ClusterRefusal`].
    Cluster(ClusterRefusal),
}

/// Why a node in cluster mode answered a created graph's request without
/// serving it (experimental, new in 1.5, ADR 0027). Never produced by the
/// default graph, which is not fenced.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ClusterRefusal {
    /// Fencing refused the job at admission or under the lock: nothing was
    /// applied (HTTP 503 `graph_owner_unavailable`). Also a read whose lease
    /// could not be confirmed afterwards: its value is not served.
    OwnerUnavailable,
    /// A write was applied (synced, for a durable graph) but the lease could
    /// not be confirmed before the answer: the outcome is unknown (HTTP 503
    /// `commit_unconfirmed`).
    CommitUnconfirmed,
    /// The graph is in the write cutover of a planned move from this node:
    /// the write was not admitted (HTTP 503 `graph_moving` with this
    /// `Retry-After`, ADR 0028 decision 5).
    Moving {
        /// The advised wait before a retry.
        retry_after: Duration,
    },
    /// Too few nodes of the replicated graph are in sync, or a new leader
    /// does not know yet what is committed: nothing was applied (HTTP 503
    /// `replication_unavailable`, ADR 0056).
    Unreplicated,
    /// No replica has the newest writes of a graph at level `leader`, up to a
    /// limit: the write was not admitted (HTTP 503 `replication_lagging`,
    /// ADR 0039 decision 6).
    Lagging,
}

/// The cluster answer of a fencing refusal: nothing ran.
pub(crate) fn fenced_refusal(refusal: knotrel_runtime::Refusal) -> ClusterRefusal {
    if refusal == knotrel_runtime::Refusal::Unreplicated {
        return ClusterRefusal::Unreplicated;
    }
    // `NotOwned` cannot be told apart from the other refusals without the
    // catalog; the next request is routed from it (421 or 503).
    ClusterRefusal::OwnerUnavailable
}

/// Feeder barrier declaration request payload.
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BarrierRequest {
    pub(crate) instance_id: String,
    pub(crate) graph_id: String,
    pub(crate) generation: u64,
    pub(crate) feeder_session_id: String,
    pub(crate) feeder_epoch: u64,
    pub(crate) barrier_delivery_sequence: u64,
    #[serde(default)]
    pub(crate) barrier_source_position: Option<String>,
}

/// Feeder barrier declaration success response payload.
#[derive(Debug, Clone, serde::Serialize)]
pub(crate) struct BarrierResponse {
    pub(crate) result: FeederResult,
    pub(crate) instance_id: String,
    pub(crate) graph_id: std::borrow::Cow<'static, str>,
    pub(crate) generation: u64,
    pub(crate) state_version: String,
    pub(crate) applied_source_position: String,
    #[serde(with = "crate::service::wire_status")]
    pub(crate) status: SyncStatus,
}

#[derive(Debug)]
pub(crate) enum FeederEventsResult {
    Applied {
        response: crate::api::FeederEventsResponse,
        metadata: ResponseMetadata,
    },
    Duplicate {
        response: crate::api::FeederDuplicateResponse,
        metadata: ResponseMetadata,
    },
    PartialFailure {
        failure: crate::api::PartialBatchFailure,
        metadata: ResponseMetadata,
        status: axum::http::StatusCode,
    },
}

impl FeederError {
    /// Converts an admission or worker error of a feeder request admitted on
    /// `lane`: an exhausted lane becomes [`FeederError::LaneBusy`], never
    /// [`FeederError::ImportInProgress`], which is reserved for a concurrent
    /// import.
    pub(crate) fn from_service(err: ServiceError, lane: Lane) -> Self {
        match err {
            ServiceError::Busy | ServiceError::TenantQuota => Self::LaneBusy(lane),
            ServiceError::GraphGone => Self::GraphGone,
            ServiceError::Loading => Self::Loading,
            // A failed graph is unavailable. A durable graph accepts no
            // feeder request, so its errors never reach one.
            ServiceError::Unavailable
            | ServiceError::DurabilityFailed
            | ServiceError::IdempotencyKeyReused => Self::Unavailable,
            ServiceError::Memory(refusal) => Self::Memory(refusal),
            ServiceError::GraphLoadFailed => Self::GraphLoadFailed,
            ServiceError::Cluster(refusal) => Self::Cluster(refusal),
        }
    }
}

/// Shared graph state plus a strict limit on outstanding worker jobs.
///
/// Axum clones the router state for every request, so the handle is a single
/// reference-counted pointer: one atomic increment per clone instead of one
/// per shared field plus copies of the instance ID and server info strings.
#[derive(Clone)]
pub(crate) struct Service(Arc<ServiceInner>);

/// A [`Service`] reference that does not keep it alive
/// ([`Service::downgrade`]).
#[derive(Clone)]
pub(crate) struct WeakService(std::sync::Weak<ServiceInner>);

impl WeakService {
    /// The service, while it is alive.
    pub(crate) fn upgrade(&self) -> Option<Service> {
        self.0.upgrade().map(Service)
    }
}

impl std::ops::Deref for Service {
    type Target = ServiceInner;

    fn deref(&self) -> &ServiceInner {
        &self.0
    }
}

/// State shared by every clone of a [`Service`].
pub(crate) struct ServiceInner {
    /// The graph runtime (ADR 0015). It owns the process-wide import permit
    /// and the registry in which the default graph is registered.
    runtime: Runtime<GraphState>,
    /// The default graph (decision Q1 of ADR 0015), created in the registry
    /// at construction and kept here as a permanent pin, so the existing
    /// routes do no registry lookup. Its admission lanes are the shared
    /// lane (`KNOTREL_MAX_PENDING_JOBS`: queries, stats, inspection and
    /// standalone mutations), the feeder data lane
    /// (`KNOTREL_FEEDER_RESERVED_JOBS`: events, barriers and gaps; queries
    /// never take these) and the feeder control lane (session registration
    /// and heartbeats, so lease renewal never waits for queries or feeder
    /// data jobs); its query limiter is `KNOTREL_MAX_CONCURRENT_QUERIES`
    /// (B2, absent unless configured: all-query requests await a slot after
    /// admission and before their worker starts). Its lock-free failure flag
    /// lets readiness report a failed worker without waiting for graph work.
    graph: GraphHandle<GraphState>,
    published_readiness: Arc<AtomicU64>,
    lifecycle: Lifecycle,
    info: crate::ServerInfo,
    mode: ServerMode,
    // Shared with every worker closure without copying the string.
    instance_id: Arc<str>,
    max_import_body_bytes: usize,
    // Present only when metrics are enabled; see `metrics::ServiceTelemetry`.
    telemetry: Option<Arc<ServiceTelemetry>>,
    /// The snapshot directory (`KNOTREL_SNAPSHOT_DIR`), shared with the
    /// configuration that opened and locked it.
    snapshots: Option<Arc<crate::snapshot::SnapshotDir>>,
    /// Whether the default graph is durable (ADR 0019 decision 2).
    durable: bool,
    /// Memory refusals by code (`knotrel_memory_refusals_total`).
    memory_refusals: crate::residency::Refusals,
    /// The loader of unloaded `bounded` graphs: with a memory budget and a
    /// data directory only.
    pub(crate) loader: Option<Arc<crate::residency::Loader>>,
    /// How long a job waits for its graph's load: the request timeout.
    load_wait: Duration,
    /// Wakes the background eviction (ADR 0020 decision 6); set right after
    /// the service is built, with a loader only.
    evictor: std::sync::OnceLock<crate::residency::Evictor>,
    /// This node's cluster membership, in cluster mode only (experimental,
    /// new in 1.5).
    cluster: Option<crate::cluster::ClusterNode>,
}

/// Graph and revision share one read-write lock: snapshots cannot split a batch
/// or observe a mutation without its revision increment. Version starts at zero even when
/// embedding a pre-populated graph; it counts this service instance's changes.
///
/// This is the per-graph state `S` of the runtime (ADR 0015), which guards
/// it with the graph lock and owns the fail-stop mark: `parking_lot` does not
/// poison on unwind, so the runtime marks each writer before execution and
/// clears the mark only on normal completion, while still holding the lock.
/// Queued jobs therefore cannot observe state left by a panicked worker.
pub(crate) struct GraphState {
    pub(crate) graph: ServiceGraph,
    /// Revision, generation, source cursor, feeder session and lease,
    /// synchronization status and deduplication window: the runtime's
    /// concrete synchronization state of this graph (WP-R PR 3 of #156).
    sync: GraphSync,
    // The open catch-up interval of the current generation: set by an import
    // publication, taken by the first `synchronized` barrier. Replacing the
    // generation drops an unfinished interval unobserved. `None` without
    // catch-up metrics, so disabled telemetry reads no clock.
    catchup: Option<CatchupInterval>,
    // Handed from `declare_barrier` to the worker, which observes it after
    // releasing the lock.
    completed_catchup: Option<CompletedCatchup>,
    /// The snapshot the current generation was restored from at startup;
    /// `None` after an import.
    restored: Option<crate::snapshot::RestoredSnapshot>,
    /// The graph identifier of responses: `default`, or a created graph's
    /// identifier, set once at creation ([`GraphState::set_graph_id`]).
    id: std::borrow::Cow<'static, str>,
    /// The commit path of a durable (`knotrel/wal`) graph (ADR 0019); `None`
    /// for every other graph. Its position is `sync`'s version.
    pub(crate) durable: Option<knotrel_runtime::DurableLog>,
    /// The tables of the last planned commit group (ADR 0049), for the next.
    pub(crate) spare_planner: crate::plan::SparePlanner,
    /// Commits every group under the exclusive lock, for comparisons.
    #[cfg(test)]
    pub(crate) never_plans: bool,
}

/// Group commit of a durable graph's writes (ADR 0019 decision 4): one sync
/// for every batch staged in the critical section. A graph without a log
/// has nothing to commit.
impl knotrel_runtime::GroupCommit for GraphState {
    type Error = knotrel_runtime::DurabilityError;

    fn commit(&mut self) -> Result<(), Self::Error> {
        self.durable
            .as_mut()
            .map_or(Ok(()), |log| log.sync().map(drop))
    }

    fn accepts_writes(&self) -> bool {
        self.durable
            .as_ref()
            .is_none_or(knotrel_runtime::DurableLog::accepts_writes)
    }

    fn replicate(&mut self, waiting: &mut knotrel_runtime::Waiting<'_>) -> Result<(), Self::Error> {
        self.durable
            .as_mut()
            .map_or(Ok(()), |log| log.replicate(waiting))
    }

    fn plan_group(&self) -> Option<Box<dyn knotrel_runtime::GroupPlan<Self>>> {
        crate::plan::DurablePlan::new(self).map(|plan| Box::new(plan) as _)
    }
}

/// The accounted bytes of a graph's state (ADR 0020 decision 1): the
/// engine's containers, the inspection node index, and the deduplication
/// and idempotency windows by their measured bytes (#295, maintainer
/// decision (b)). The runtime adds its fixed amount per graph (64 KiB),
/// which stands for the registry entry, record, admission lanes and the
/// rest of the synchronization state; none of those is counted here, so
/// nothing is counted twice. O(1).
impl knotrel_runtime::Footprint for GraphState {
    fn accounted_bytes(&self) -> u64 {
        self.graph
            .allocated_bytes()
            .saturating_add(self.sync.dedup().allocated_bytes())
            .saturating_add(
                self.durable
                    .as_ref()
                    .map_or(0, |log| log.window().allocated_bytes()),
            )
            .saturating_add(self.spare_planner.allocated_bytes())
    }
}

impl GraphState {
    /// The upfront bound of a batch of feeder events (ADR 0023 decision 2):
    /// the engine's bound for `ops`, plus the deduplication entries the
    /// events can record (#295). O(1) beyond the engine's bound.
    fn events_growth(&self, ops: &[knotrel_core::BatchOp], events: &EventsFootprint) -> Growth {
        let engine = self.graph.growth_bound(ops);
        let window = self.sync.dedup().record_bound(
            events.first_sequence,
            events.count,
            events.event_id_bytes,
            events.position_bytes,
        );
        Growth::new(engine.bytes().saturating_add(window), engine.may_exceed())
    }

    /// The upfront bound of a durable batch: the engine's bound for `ops`,
    /// plus, with an idempotency key, the window entry the record adds:
    /// key, digest and the bound of `operations` outcomes (#295).
    pub(crate) fn durable_growth(
        &self,
        ops: &[knotrel_core::BatchOp],
        stamp: Option<(u64, u64)>,
        operations: usize,
    ) -> Growth {
        let engine = self.graph.growth_bound(ops);
        let window = match (stamp, &self.durable) {
            (Some((key, digest)), Some(log)) => {
                log.window()
                    .insert_bound(key, digest, crate::durable::outcomes_bound(operations))
            }
            _ => 0,
        };
        Growth::new(engine.bytes().saturating_add(window), engine.may_exceed())
    }
}

/// What a batch of feeder events can add to the deduplication window,
/// taken from the request before it moves to the worker.
struct EventsFootprint {
    first_sequence: u64,
    count: usize,
    event_id_bytes: u64,
    position_bytes: u64,
}

impl EventsFootprint {
    fn of(events: &[crate::api::FeederEvent]) -> Self {
        Self {
            first_sequence: events.first().map_or(0, |event| event.delivery_sequence),
            count: events.len(),
            event_id_bytes: events.iter().map(|event| event.event_id.len() as u64).sum(),
            position_bytes: events
                .iter()
                .map(|event| event.source_position.len() as u64)
                .sum(),
        }
    }
}

/// The engine operations of a request's mutations, for the batch's growth
/// bound; queries are left out.
pub(crate) fn batch_ops(operations: &[Operation]) -> Vec<knotrel_core::BatchOp> {
    use knotrel_core::BatchOp;
    operations
        .iter()
        .filter_map(|operation| match *operation {
            Operation::AddNode { node } => Some(BatchOp::AddNode(node.0)),
            Operation::Link { source, target } => Some(BatchOp::Link(source.0, target.0)),
            Operation::Cut { source, target } => Some(BatchOp::Cut(source.0, target.0)),
            Operation::SetNodeActive { node, active } => {
                Some(BatchOp::SetNodeActive(node.0, active))
            }
            Operation::SetEdgeEnabled {
                source,
                target,
                enabled,
            } => Some(BatchOp::SetEdgeEnabled(source.0, target.0, enabled)),
            Operation::RemoveNode { node } => Some(BatchOp::RemoveNode(node.0)),
            Operation::Connected { .. }
            | Operation::NodeState { .. }
            | Operation::EdgeState { .. } => None,
        })
        .collect()
}

/// The engine operations of a feeder events request, for its growth bound.
/// A malformed event contributes nothing: the batch refuses it anyway.
fn event_ops(events: &[crate::api::FeederEvent]) -> Vec<knotrel_core::BatchOp> {
    use crate::api::{FeederOperation, WireOp};
    use knotrel_core::BatchOp;
    events
        .iter()
        .filter_map(|event| {
            let WireOp::Known(operation) = &event.op else {
                return None;
            };
            let pair = event.source.zip(event.target).map(|(s, t)| (s.0, t.0));
            let node = event.node.map(|node| node.0);
            match operation {
                FeederOperation::AddNode => node.map(BatchOp::AddNode),
                FeederOperation::Link => pair.map(|(s, t)| BatchOp::Link(s, t)),
                FeederOperation::Cut => pair.map(|(s, t)| BatchOp::Cut(s, t)),
                FeederOperation::SetNodeActive => node
                    .zip(event.active)
                    .map(|(node, active)| BatchOp::SetNodeActive(node, active)),
                FeederOperation::SetEdgeEnabled => pair
                    .zip(event.enabled)
                    .map(|((s, t), enabled)| BatchOp::SetEdgeEnabled(s, t, enabled)),
                FeederOperation::RemoveNode => node.map(BatchOp::RemoveNode),
                FeederOperation::Progress => None,
            }
        })
        .collect()
}

/// What a durable write answered (see [`GraphState::apply_durable`]).
pub(crate) enum DurableAnswer {
    /// The batch ran; `checkpoint_due` asks for an automatic checkpoint.
    Applied {
        result: ExecutionResult,
        checkpoint_due: bool,
    },
    /// A retry of a committed request: its stored outcomes, nothing applied.
    Replayed(ExecutionResult),
    /// The key was committed with a different request: nothing applied.
    KeyReused,
}

/// Maps a runtime session or lease refusal to its feeder protocol error.
fn session_error(error: SessionError) -> FeederError {
    match error {
        SessionError::SessionRequired => FeederError::SessionRequired,
        SessionError::LeaseExpired => FeederError::LeaseExpired,
        // `Fenced` and any later refusal fence the request.
        _ => FeederError::FencedSession,
    }
}

impl GraphState {
    /// The state of a graph with no synchronization history: the default
    /// graph at startup, or a graph created through `POST /v1/graphs`.
    pub(crate) fn new(graph: ServiceGraph, dedup_capacity: usize) -> Self {
        Self {
            graph,
            sync: GraphSync::new(dedup_capacity),
            catchup: None,
            completed_catchup: None,
            restored: None,
            id: std::borrow::Cow::Borrowed(DEFAULT_GRAPH_ID),
            durable: None,
            spare_planner: crate::plan::SparePlanner::default(),
            #[cfg(test)]
            never_plans: false,
        }
    }

    /// The state of a recovered durable graph (ADR 0019); `id` is
    /// [`DEFAULT_GRAPH_ID`] or the created graph's identifier.
    pub(crate) fn durable(opened: crate::durable::OpenedGraph, id: &str) -> Self {
        let mut state = Self {
            graph: opened.graph,
            sync: opened.sync,
            catchup: None,
            completed_catchup: None,
            restored: None,
            id: std::borrow::Cow::Borrowed(DEFAULT_GRAPH_ID),
            durable: Some(opened.log),
            spare_planner: crate::plan::SparePlanner::default(),
            #[cfg(test)]
            never_plans: false,
        };
        if id != DEFAULT_GRAPH_ID {
            state.set_graph_id(id);
        }
        state
    }

    /// Whether this is a durable graph.
    pub(crate) fn is_durable(&self) -> bool {
        self.durable.is_some()
    }

    /// Whether the graph's writes commit through its replicas.
    pub(crate) fn is_replicated(&self) -> bool {
        self.durable.as_ref().is_some_and(|log| log.is_replicated())
    }

    /// The durable position of a durable graph: its state version. `None`
    /// for any other graph.
    pub(crate) fn durable_position(&self) -> Option<u64> {
        self.durable.as_ref().map(|log| log.position().get())
    }

    /// Closes a durable graph's log and checkpoint stores before a replace
    /// swaps its files (ADR 0021, decision 6). Call it under the exclusive
    /// lock, and install another state before the lock is released.
    /// Returns `false`, closing nothing, when a checkpoint is being
    /// published (its ticket holds the stores open) or the log has failed.
    pub(crate) fn close_durable(&mut self) -> bool {
        let idle = self
            .durable
            .as_ref()
            .is_some_and(|log| log.begin_checkpoint().is_some());
        self.durable = self.durable.take().filter(|_| !idle);
        idle
    }

    /// Closes the log and checkpoint stores of a durable graph that failed,
    /// if every record of the log is on the disk: the graph can then be read
    /// again from its files. Call it under the exclusive lock.
    ///
    /// # Errors
    ///
    /// The log's error, and the stores stay open: after a failed write only a
    /// restart tells what the disk has (ADR 0019 decision 5).
    pub(crate) fn close_failed(&mut self) -> Result<(), knotrel_storage::wal::WalError> {
        if let Some(log) = &self.durable {
            log.log().sync()?;
        }
        self.durable = None;
        Ok(())
    }

    /// Begins a checkpoint of a durable graph, in progress until the ticket
    /// drops.
    #[cfg(test)]
    pub(crate) fn begin_checkpoint_for_test(&self) -> Option<knotrel_runtime::CheckpointTicket> {
        self.durable.as_ref()?.begin_checkpoint()
    }

    /// The log and checkpoint stores of a durable graph, for a backup taken
    /// off-lock (ADR 0021): the backup reads them without the graph lock.
    /// `None` for any other graph.
    pub(crate) fn durable_stores(
        &self,
    ) -> Option<(
        std::sync::Arc<dyn knotrel_storage::wal::LogStore>,
        std::sync::Arc<dyn knotrel_storage::checkpoint::CheckpointStore + Send + Sync>,
    )> {
        self.durable.as_ref().map(|log| {
            (
                std::sync::Arc::clone(log.log()),
                std::sync::Arc::clone(log.checkpoints()),
            )
        })
    }

    /// One mutating request on a durable graph that cannot be planned
    /// (`plan.rs`), under the exclusive lock and inside a group commit: the
    /// sync and the response follow once the whole group is staged.
    ///
    /// With an idempotency stamp, a committed key answers its stored
    /// outcomes (same request) or [`DurableAnswer::KeyReused`] (another
    /// request) and applies nothing. Otherwise the batch is applied; if it
    /// changed the graph its record, carrying the stamp, is staged. A batch
    /// that changes nothing writes no record and stores no key. A staging
    /// error fails the log, so the group's commit fails too.
    ///
    /// `outcomes` is an empty buffer for the answer, allocated by the
    /// request's own thread: one writer runs the batches of a whole group,
    /// and the allocator keeps the free pages of the largest group each
    /// thread ran.
    pub(crate) fn apply_durable(
        &mut self,
        operations: Vec<Operation>,
        encoded: Vec<u8>,
        stamp: Option<knotrel_storage::wal::IdempotencyStamp>,
        mut outcomes: Vec<Outcome>,
        telemetry: Option<&ServiceTelemetry>,
        instance_id: &str,
    ) -> DurableAnswer {
        use knotrel_storage::wal::{CommitPosition, IdempotencyLookup, LogRecord};
        let log = self.durable.as_ref().expect("a durable graph has a log");
        if let Some(stamp) = &stamp {
            match log.lookup(&stamp.key, &stamp.request_digest) {
                IdempotencyLookup::Replay(entry) => {
                    // The record's outcomes were checked when it was read
                    // or encoded by this build; an undecodable one is a
                    // conflict rather than a fabricated answer.
                    return crate::durable::decode_outcomes(&entry.outcomes)
                        .map_or(DurableAnswer::KeyReused, |outcomes| {
                            self.replayed(outcomes, entry.position, instance_id)
                        });
                }
                IdempotencyLookup::Conflict(_) => return DurableAnswer::KeyReused,
                IdempotencyLookup::Absent => {}
            }
        }
        let before = log.position();
        outcomes.extend(operations.into_iter().map(|operation| match telemetry {
            None => self.apply(operation),
            Some(telemetry) => {
                let op = GraphOp::of(&operation);
                let outcome = self.apply(operation);
                telemetry.count_operation(op, &outcome);
                outcome
            }
        }));
        let changes = crate::durable::changes(&outcomes);
        let log = self.durable.as_mut().expect("a durable graph has a log");
        if changes > 0 {
            let record = LogRecord {
                before,
                after: CommitPosition::new(before.get() + changes),
                operations: encoded,
                idempotency: stamp,
                outcomes: crate::durable::encode_outcomes(&outcomes),
                epoch: log.record_epoch(),
            };
            // An error fails the log; the group's commit reports it.
            let _ = log.stage(record);
        }
        self.applied(outcomes, instance_id)
    }

    /// Applies planned `operations` in order, counting each one, and replaces
    /// each planned outcome in `answers` by the real one. `false` as soon as
    /// one differs from its plan.
    pub(crate) fn apply_expecting(
        &mut self,
        operations: Vec<Operation>,
        answers: &mut [Outcome],
        telemetry: Option<&ServiceTelemetry>,
    ) -> bool {
        operations.len() == answers.len()
            && operations
                .into_iter()
                .zip(answers)
                .all(|(operation, planned)| {
                    let op = GraphOp::of(&operation);
                    let outcome = self.apply(operation);
                    if let Some(telemetry) = telemetry {
                        telemetry.count_operation(op, &outcome);
                    }
                    let agreed = crate::durable::same_outcome(planned, &outcome);
                    *planned = outcome;
                    agreed
                })
    }

    /// The answer of a retry: the original one, from the outcomes stored with
    /// its key and the `position` its batch committed at.
    ///
    /// The state version (and so the `ETag`) is that position, as the batch's
    /// record and the window hold it, not the graph's current version, so
    /// that the documented arithmetic (start = version - changes) holds. The
    /// window's positions follow the log's: a replace shifts both, a restore
    /// or a move keeps both.
    pub(crate) fn replayed(
        &self,
        outcomes: Vec<Outcome>,
        position: knotrel_storage::wal::CommitPosition,
        instance_id: &str,
    ) -> DurableAnswer {
        let mut metadata = self.response_metadata(ServerMode::Standalone, instance_id);
        metadata.state_version = position.get().to_string();
        DurableAnswer::Replayed(ExecutionResult { outcomes, metadata })
    }

    /// The answer of a batch that has just been applied and logged.
    pub(crate) fn applied(&self, outcomes: Vec<Outcome>, instance_id: &str) -> DurableAnswer {
        let checkpoint_due = self
            .durable
            .as_ref()
            .is_some_and(knotrel_runtime::DurableLog::checkpoint_due);
        DurableAnswer::Applied {
            result: ExecutionResult {
                outcomes,
                metadata: self.response_metadata(ServerMode::Standalone, instance_id),
            },
            checkpoint_due,
        }
    }

    /// The state of created graph `id` restored from its newest snapshot at
    /// startup (ADR 0022 decision 3), like the default graph's restore:
    /// generation 1 of this instance at the snapshot's source position, an
    /// empty deduplication window and status `catching_up`, never ready
    /// until the feeder's barrier.
    ///
    /// The error is the reason; the caller then starts the graph empty.
    pub(crate) fn restored(
        restored: crate::snapshot::RestoredGraph,
        dedup_capacity: usize,
        id: &str,
    ) -> Result<Self, String> {
        Self::from_snapshot(
            restored,
            dedup_capacity,
            id,
            GraphSync::begin_restored_generation,
        )
    }

    /// The state of `source_managed` graph `id` moved here, restored from
    /// the snapshot its previous owner took at the cutover ([ADR 0028]
    /// decision 3): like [`Self::restored`], but its generation, state
    /// version, source position and applied delivery sequence carry over
    /// ([`GraphSync::resume_moved_generation`]). Status `catching_up` until
    /// the feeder's barrier.
    ///
    /// [ADR 0028]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md
    pub(crate) fn moved(
        restored: crate::snapshot::RestoredGraph,
        dedup_capacity: usize,
        id: &str,
    ) -> Result<Self, String> {
        Self::from_snapshot(
            restored,
            dedup_capacity,
            id,
            GraphSync::resume_moved_generation,
        )
    }

    /// The state of graph `id` from `restored`, whose generation `start`
    /// sets from the snapshot's progress.
    fn from_snapshot(
        restored: crate::snapshot::RestoredGraph,
        dedup_capacity: usize,
        id: &str,
        start: fn(
            &mut GraphSync,
            &knotrel_storage::SourceProgress,
        ) -> Result<u64, knotrel_runtime::RestoreError>,
    ) -> Result<Self, String> {
        let crate::snapshot::RestoredGraph {
            graph,
            progress,
            snapshot,
        } = restored;
        let mut state = Self::new(graph, dedup_capacity);
        state.set_graph_id(id);
        start(&mut state.sync, &progress).map_err(crate::snapshot::because(
            "the snapshot cannot start a generation",
        ))?;
        tracing::info!(
            graph_id = id,
            snapshot_id = %snapshot.snapshot_id,
            generation = state.sync.generation(),
            node_count = state.graph.node_count(),
            edge_count = state.graph.edge_count(),
            "graph restored from snapshot; catching up until the feeder's barrier"
        );
        state.restored = Some(snapshot);
        Ok(state)
    }

    /// The synchronization state, for tests that seed it directly.
    #[cfg(test)]
    pub(crate) fn sync_mut_for_test(&mut self) -> &mut GraphSync {
        &mut self.sync
    }

    /// The feeder generation and the effective sync status: a planned move
    /// of a `source_managed` graph refuses one not initialized (generation
    /// `0`) or desynchronized.
    pub(crate) fn sync_position(&self) -> (u64, SyncStatus) {
        (self.sync.generation(), self.effective_sync_status())
    }

    /// Whether the generation counter can advance: a replace from a backup
    /// checks it before it publishes anything ([`Self::begin_replaced_generation`]).
    pub(crate) fn generation_can_advance(&self) -> bool {
        self.sync.generation() < u64::MAX
    }

    /// Installs `restored` in place of this `external/snapshot` graph's
    /// content, for a replace from a backup (ADR 0021 decision 6, #293):
    /// the next generation at the snapshot's source position, with
    /// `state_version` `0`, an empty deduplication window and status
    /// `catching_up`, never ready before the feeder's barrier (ADR 0016
    /// decision 5). The feeder session and lease are kept, so a feeder
    /// sees `stale_generation` and resumes from the reported position.
    /// Call it under the exclusive lock. Returns the previous engine, for
    /// the caller to drop after the lock is released.
    ///
    /// # Errors
    ///
    /// The reason, with nothing changed, when the snapshot has no source
    /// position or the generation cannot advance.
    pub(crate) fn begin_replaced_generation(
        &mut self,
        restored: crate::snapshot::RestoredGraph,
    ) -> Result<ServiceGraph, String> {
        let crate::snapshot::RestoredGraph {
            graph,
            progress,
            snapshot,
        } = restored;
        self.sync
            .begin_restored_generation(&progress)
            .map_err(crate::snapshot::because(
                "the snapshot cannot start a generation",
            ))?;
        self.catchup = None;
        self.completed_catchup = None;
        self.restored = Some(snapshot);
        Ok(std::mem::replace(&mut self.graph, graph))
    }

    /// The snapshot to save, if any, before this state of a `bounded` graph
    /// is unloaded, so that a later load rebuilds it (ADR 0020 decisions 3 and
    /// 8). Called under the read lock by the runtime's eviction.
    ///
    /// - A durable graph needs nothing: its newest checkpoint and the log
    ///   after it rebuild it.
    /// - An `external/snapshot` graph needs a fresh snapshot of its current
    ///   generation. It is not unloaded while a feeder holds an unexpired
    ///   lease, while it is desynchronized (a load would hide that a rebuild
    ///   is needed), or before its first import if older snapshots exist (a
    ///   load would restore them instead of the empty graph).
    ///
    /// # Errors
    ///
    /// The reason the graph stays resident.
    pub(crate) fn unload_plan(
        &self,
        snapshots: &std::path::Path,
    ) -> Result<Option<crate::snapshot::GraphCopy>, String> {
        if self.durable.is_some() {
            // The write path checkpoints whenever one is due: the newest
            // checkpoint and the log after it rebuild the graph.
            return Ok(None);
        }
        if !self.sync.lease_expired(monotonic_now()) {
            return Err("a feeder holds the graph's lease".into());
        }
        if self.sync.generation() == 0 {
            return if crate::persistence::has_snapshots(snapshots) {
                Err("the graph has snapshots but no generation yet".into())
            } else {
                Ok(None)
            };
        }
        if self.sync.status() == SyncStatus::Desynchronized {
            return Err("the graph is desynchronized".into());
        }
        Ok(Some(crate::snapshot::GraphCopy::capture(
            &self.graph,
            &self.sync,
        )))
    }

    /// Names a created graph in its responses (`X-Knotrel-Graph-Id`, the
    /// barrier response's `graph_id`). Called once, right after creation.
    pub(crate) fn set_graph_id(&mut self, id: &str) {
        self.id = std::borrow::Cow::Owned(id.to_owned());
    }

    /// Whether this is the default graph, the only one whose state the
    /// service's gauges (graph size, last-applied age, catch-up) describe.
    fn is_default(&self) -> bool {
        matches!(self.id, std::borrow::Cow::Borrowed(_))
    }

    /// `telemetry` when this graph's observations feed the default graph's
    /// gauges, `None` for a created graph.
    fn gauges<'a>(&self, telemetry: Option<&'a ServiceTelemetry>) -> Option<&'a ServiceTelemetry> {
        telemetry.filter(|_| self.is_default())
    }

    /// Synchronization coordinates for transition logging (M6.3).
    fn sync_point(&self) -> crate::logging::SyncPoint {
        crate::logging::SyncPoint {
            generation: self.sync.generation(),
            status: self.sync.status(),
        }
    }

    fn current_readiness_word(&mut self) -> u64 {
        self.sync.next_readiness_word(*START_INSTANT)
    }

    /// The applied source position as an owned string, empty when none.
    fn applied_source_position(&self) -> String {
        self.sync.source_position().unwrap_or_default().to_owned()
    }

    /// In source-managed mode, refuses every operation of a request while the
    /// graph has no usable generation: one error outcome per operation and the
    /// current metadata, or `None` when the request may run. Reads only, so
    /// readers and writers share it.
    fn refuse_unsynchronized(
        &self,
        mode: ServerMode,
        instance_id: &str,
        count: usize,
    ) -> Option<ExecutionResult> {
        if mode != ServerMode::SourceManaged {
            return None;
        }
        let status = self.sync.status();
        let (code, message) = if self.sync.generation() == 0 || status == SyncStatus::Uninitialized
        {
            (
                ErrorCode::Uninitialized,
                "graph is uninitialized; baseline import required",
            )
        } else if status == SyncStatus::Loading {
            (ErrorCode::Loading, "graph baseline import is in progress")
        } else if status == SyncStatus::Desynchronized {
            (
                ErrorCode::Desynchronized,
                "graph is desynchronized; full rebuild required",
            )
        } else {
            return None;
        };
        let outcomes = (0..count)
            .map(|_| Outcome::Error {
                code,
                message: message.into(),
                expected_sequence: None,
            })
            .collect();
        let metadata = self.response_metadata(mode, instance_id);
        Some(ExecutionResult { outcomes, metadata })
    }

    fn apply(&mut self, operation: Operation) -> Outcome {
        let outcome = operation.apply(&mut self.graph);
        if matches!(outcome, Outcome::Changed { changed: true }) {
            self.sync.increment_version();
        }
        outcome
    }

    fn version_string(&self) -> String {
        self.sync.version().to_string()
    }

    fn effective_sync_status(&self) -> SyncStatus {
        self.sync.effective_status(monotonic_now())
    }

    fn snapshot(&self, mode: ServerMode, instance_id: &str) -> GraphSnapshot {
        let node_count = self.graph.node_count();
        let edge_count = self.graph.edge_count();
        let limits = self.graph.limits();
        let state_version = self.version_string();
        let (instance_id, generation, source_position, sync_status) = match mode {
            ServerMode::Standalone => (None, None, None, None),
            ServerMode::SourceManaged => (
                Some(instance_id.to_string()),
                Some(self.sync.generation()),
                self.sync.source_position().map(str::to_owned),
                Some(self.effective_sync_status()),
            ),
        };
        let has_generation = mode == ServerMode::SourceManaged && self.sync.generation() > 0;
        GraphSnapshot {
            node_count,
            edge_count,
            lifecycle: self.graph.lifecycle_counts(),
            max_nodes: limits.max_nodes,
            max_edges: limits.max_edges,
            remaining_nodes: limits.max_nodes.map(|limit| limit - node_count),
            remaining_edges: limits.max_edges.map(|limit| limit - edge_count),
            state_version,
            instance_id,
            generation,
            source_position,
            sync_status,
            source_id: has_generation
                .then(|| self.sync.source_id().map(str::to_owned))
                .flatten(),
            source_epoch: has_generation
                .then(|| self.sync.source_epoch().map(str::to_owned))
                .flatten(),
            applied_delivery_sequence: has_generation
                .then(|| self.sync.applied_delivery_sequence()),
            restored_snapshot: has_generation.then(|| self.restored.clone()),
        }
    }

    pub(crate) fn response_metadata(
        &self,
        mode: ServerMode,
        instance_id: &str,
    ) -> ResponseMetadata {
        let state_version = self.version_string();
        let (generation, source_position, sync_status) = match mode {
            ServerMode::Standalone => (0, None, None),
            ServerMode::SourceManaged => (
                self.sync.generation(),
                self.sync.source_position().map(str::to_owned),
                Some(self.effective_sync_status()),
            ),
        };
        ResponseMetadata {
            instance_id: instance_id.to_string(),
            graph_id: self.id.clone(),
            generation,
            state_version,
            source_position,
            sync_status,
        }
    }

    fn register_session(
        &mut self,
        req: SessionRequest,
        instance_id: String,
    ) -> Result<SessionResponse, FeederError> {
        self.sync
            .register_session(
                &req.feeder_session_id,
                req.feeder_epoch,
                Duration::from_millis(req.lease_duration_ms),
                monotonic_now(),
            )
            .map_err(session_error)?;
        Ok(SessionResponse {
            result: FeederResult::SessionAcquired,
            instance_id,
            feeder_session_id: req.feeder_session_id,
            feeder_epoch: req.feeder_epoch,
            lease_duration_ms: req.lease_duration_ms,
            generation: self.sync.generation(),
            applied_delivery_sequence: self.sync.applied_delivery_sequence(),
            applied_source_position: self.sync.source_position().map(str::to_owned),
            status: self.sync.status(),
        })
    }

    fn heartbeat(
        &mut self,
        req: HeartbeatRequest,
        instance_id: String,
    ) -> Result<HeartbeatResponse, FeederError> {
        self.sync
            .heartbeat(&req.feeder_session_id, req.feeder_epoch, monotonic_now())
            .map_err(session_error)?;
        Ok(HeartbeatResponse {
            result: FeederResult::HeartbeatAcknowledged,
            instance_id,
            feeder_session_id: req.feeder_session_id,
            feeder_epoch: req.feeder_epoch,
            lease_expires_in_ms: self.sync.lease_duration().as_millis() as u64,
            status: self.sync.status(),
        })
    }

    fn validate_session_and_lease(
        &mut self,
        session_id: &str,
        epoch: u64,
    ) -> Result<(), FeederError> {
        self.sync
            .validate_session(session_id, epoch, monotonic_now())
            .map_err(session_error)
    }

    #[allow(clippy::too_many_arguments)]
    fn fail_batch_or_error(
        &self,
        telemetry: Option<&ServiceTelemetry>,
        is_batch: bool,
        mode: ServerMode,
        instance_id: &str,
        req_instance_id: &str,
        idx: usize,
        seq: u64,
        event_id: &str,
        code: ErrorCode,
        reason: &str,
        err_code: ErrorCode,
        err_msg: String,
        status: axum::http::StatusCode,
        single_err: FeederError,
    ) -> Result<FeederEventsResult, FeederError> {
        count_feeder_event(telemetry, FeederEventResult::Rejected);
        if is_batch {
            // The non-batch `Err` is counted where the worker's job returns.
            count_feeder_rejection(telemetry, &single_err);
            Ok(FeederEventsResult::PartialFailure {
                failure: PartialBatchFailure {
                    result: FeederResult::PartialFailure,
                    code,
                    message: format!(
                        "batch stopped at batch index {idx} (global sequence {seq}) due to {reason}"
                    ),
                    instance_id: req_instance_id.to_string(),
                    generation: self.sync.generation(),
                    applied_delivery_sequence: self.sync.applied_delivery_sequence(),
                    applied_source_position: self.applied_source_position(),
                    state_version: self.version_string(),
                    failed_batch_index: idx,
                    failed_delivery_sequence: seq,
                    failed_event_id: event_id.to_string(),
                    error: BatchItemError {
                        code: err_code,
                        message: err_msg,
                    },
                },
                metadata: self.response_metadata(mode, instance_id),
                status,
            })
        } else {
            Err(single_err)
        }
    }

    fn declare_barrier(
        &mut self,
        req: BarrierRequest,
        mode: ServerMode,
        instance_id: &str,
    ) -> Result<(BarrierResponse, ResponseMetadata), FeederError> {
        // A failed graph never reaches this point: the runtime refuses the
        // job when it takes the lock (the first check of the precedence below).
        self.validate_session_and_lease(&req.feeder_session_id, req.feeder_epoch)?;

        if req.generation != self.sync.generation() {
            return Err(FeederError::StaleGeneration(format!(
                "request generation {} does not match current generation {}",
                req.generation,
                self.sync.generation()
            )));
        }

        // Decision table: B3, B4
        if self.sync.generation() == 0
            || matches!(
                self.sync.status(),
                SyncStatus::Uninitialized | SyncStatus::Loading
            )
        {
            return Err(FeederError::GraphUninitialized);
        }

        // Decision table: B5
        if self.sync.status() == SyncStatus::Desynchronized {
            return Err(FeederError::GraphDesynchronized);
        }

        // Recovery fencing (integration contract §4.3): synchronization proof
        // after lease expiry requires registering a strictly newer epoch
        // (> last_expired_epoch). Any barrier under a fenced epoch is
        // rejected, whatever its sequence and position, so this check
        // precedes the source-position bound and B8, B9, B7. The guaranteed
        // precedence is: failed, session and lease, generation, B3/B4, B5,
        // this fence, the position bound, B8, B9, B7, then B1/B2.
        if self.sync.is_fenced_epoch(req.feeder_epoch) {
            return Err(FeederError::FencedSession);
        }

        check_optional_source_position(
            "barrier_source_position",
            req.barrier_source_position.as_deref(),
        )?;

        // Decision table: B8 (Premature sequence)
        let applied = self.sync.applied_delivery_sequence();
        if req.barrier_delivery_sequence > applied {
            return Err(FeederError::BarrierNotReached {
                expected: applied,
                received: req.barrier_delivery_sequence,
            });
        }

        // Decision table: B9 (Older sequence)
        if req.barrier_delivery_sequence < applied {
            return Err(FeederError::SupersededBarrier {
                expected: applied,
                received: req.barrier_delivery_sequence,
            });
        }

        // Decision table: B7 (Position mismatch at equal sequence). The
        // field is optional: when it is absent or null only the delivery
        // sequence is validated (B8, B9 above); when supplied it must equal
        // the applied source position exactly.
        let current_pos = self.sync.source_position();
        if let Some(req_pos) = req.barrier_source_position.as_deref()
            && Some(req_pos) != current_pos
        {
            return Err(FeederError::BarrierPositionMismatch {
                expected: current_pos.unwrap_or_default().to_string(),
            });
        }

        // Exact match: B1 and B2
        // The checks above leave `CatchingUp`, `Stale` or `Ready`.
        let result_str = if self.sync.mark_synchronized() {
            // The first synchronized barrier of a generation completes its
            // catch-up interval; a later recovery from stale finds none.
            // Rejected and `already_synchronized` barriers never reach this
            // branch.
            if let Some(interval) = self.catchup.take() {
                self.completed_catchup = Some(interval.complete());
            }
            FeederResult::Synchronized
        } else {
            FeederResult::AlreadySynchronized
        };

        let metadata = self.response_metadata(mode, instance_id);
        let res = BarrierResponse {
            result: result_str,
            instance_id: req.instance_id,
            graph_id: self.id.clone(),
            generation: self.sync.generation(),
            state_version: self.version_string(),
            applied_source_position: self.applied_source_position(),
            status: SyncStatus::Ready,
        };
        Ok((res, metadata))
    }

    /// Evaluates events in order. Each event the loop reaches is counted
    /// once in `telemetry` when its evaluation finishes; whole-request checks
    /// before the loop and events after the first failure count nothing.
    fn apply_events(
        &mut self,
        req: FeederEventsRequest,
        mode: ServerMode,
        instance_id: &str,
        telemetry: Option<&ServiceTelemetry>,
    ) -> Result<FeederEventsResult, FeederError> {
        if req.events.is_empty() {
            return Err(FeederError::InvalidRequest(
                "events array must not be empty".into(),
            ));
        }
        if req.events.len() > crate::MAX_BATCH_OPERATIONS {
            return Err(FeederError::InvalidRequest(format!(
                "batches must contain 1 to {} operations",
                crate::MAX_BATCH_OPERATIONS
            )));
        }

        self.validate_session_and_lease(&req.feeder_session_id, req.feeder_epoch)?;

        if self.sync.generation() == 0 {
            return Err(FeederError::GraphUninitialized);
        }
        if req.generation != self.sync.generation() {
            return Err(FeederError::StaleGeneration(format!(
                "request generation {} does not match server generation {}",
                req.generation,
                self.sync.generation()
            )));
        }

        if self.sync.status() == SyncStatus::Desynchronized {
            return Err(FeederError::GraphDesynchronized);
        }

        if let Some(live_source_id) = self.sync.source_id()
            && live_source_id != req.source_id
        {
            return Err(FeederError::SourceMismatch(format!(
                "request source_id does not match the server's source_id '{live_source_id}'"
            )));
        }
        if let Some(live_source_epoch) = self.sync.source_epoch()
            && live_source_epoch != req.source_epoch
        {
            let message = format!(
                "request source_epoch does not match the server's source_epoch '{live_source_epoch}'"
            );
            desynchronize(
                &mut self.sync,
                Desynchronization::SourceEpochMismatch,
                telemetry,
            );
            return Err(FeederError::SourceEpochMismatch(message));
        }

        let lifecycle = self.graph.is_lifecycle();
        for event in &req.events {
            check_event_id(&event.event_id)?;
            check_source_position("source_position", &event.source_position)?;
            check_source_position("prev_source_position", &event.prev_source_position)?;
            let _ = canonical_op(event, lifecycle)?;
        }

        let total_events = req.events.len();
        let mut newly_applied_count = 0usize;
        // Stamps the last-applied instant once, on every exit path, if any
        // event was applied: one clock read per request instead of per event.
        let mut applied_stamp = AppliedStamp {
            telemetry: self.gauges(telemetry),
            pending: false,
        };
        let mut last_duplicate_entry: Option<DedupEntry> = None;

        for (idx, event) in req.events.into_iter().enumerate() {
            let is_batch = newly_applied_count > 0 || total_events > 1;
            let canonical_op = canonical_op(&event, lifecycle)?;
            let seq = event.delivery_sequence;

            // One total classification: retained or evicted history (including
            // sequence 0, never committed, D1) returns or continues here; only a
            // new sequence (`Future`) falls through. No feeder input reaches an
            // impossible arm.
            match self
                .sync
                .dedup()
                .check_sequence(seq, self.sync.applied_delivery_sequence())
            {
                DedupLookup::Evicted => {
                    let err_msg =
                        format!("delivery sequence {seq} was evicted from deduplication window");
                    return self.fail_batch_or_error(
                        telemetry,
                        is_batch,
                        mode,
                        instance_id,
                        &req.instance_id,
                        idx,
                        seq,
                        &event.event_id,
                        ErrorCode::UnverifiableDuplicate,
                        "evicted duplicate",
                        ErrorCode::UnverifiableDuplicate,
                        err_msg.clone(),
                        axum::http::StatusCode::CONFLICT,
                        FeederError::UnverifiableDuplicate(err_msg),
                    );
                }
                DedupLookup::InWindow(retained) => {
                    // Owned, so the checks below may desynchronize the state
                    // that holds the window.
                    let retained = retained.clone();
                    if retained.event_id != event.event_id {
                        desynchronize(
                            &mut self.sync,
                            Desynchronization::ConflictingDuplicate,
                            telemetry,
                        );
                        let err_msg = format!(
                            "retained sequence {seq} has event_id '{}', which differs from the request's event_id",
                            retained.event_id
                        );
                        return self.fail_batch_or_error(
                            telemetry,
                            is_batch,
                            mode,
                            instance_id,
                            &req.instance_id,
                            idx,
                            seq,
                            &event.event_id,
                            ErrorCode::ConflictingDuplicate,
                            "conflicting event ID",
                            ErrorCode::ConflictingDuplicate,
                            err_msg.clone(),
                            axum::http::StatusCode::CONFLICT,
                            FeederError::ConflictingDuplicate(err_msg),
                        );
                    }

                    let is_canonical_match = retained.source_position == event.source_position
                        && retained.canonical_op == canonical_op;
                    if !is_canonical_match {
                        desynchronize(
                            &mut self.sync,
                            Desynchronization::ConflictingDuplicate,
                            telemetry,
                        );
                        let err_msg = format!(
                            "conflicting duplicate at sequence {seq}: canonical content or source position altered"
                        );
                        return self.fail_batch_or_error(
                            telemetry,
                            is_batch,
                            mode,
                            instance_id,
                            &req.instance_id,
                            idx,
                            seq,
                            &event.event_id,
                            ErrorCode::ConflictingDuplicate,
                            "canonical conflict",
                            ErrorCode::ConflictingDuplicate,
                            err_msg.clone(),
                            axum::http::StatusCode::CONFLICT,
                            FeederError::ConflictingDuplicate(err_msg),
                        );
                    }

                    last_duplicate_entry = Some(retained);
                    count_feeder_event(telemetry, FeederEventResult::Duplicate);
                    continue;
                }
                DedupLookup::Future => {}
            }
            if let Some(expected_seq) = self.sync.applied_delivery_sequence().checked_add(1) {
                if seq != expected_seq {
                    let expected = expected_seq;
                    return self.fail_batch_or_error(
                        telemetry,
                        is_batch,
                        mode,
                        instance_id,
                        &req.instance_id,
                        idx,
                        seq,
                        &event.event_id,
                        ErrorCode::OutOfOrderSequence,
                        "out-of-order sequence",
                        ErrorCode::OutOfOrderSequence,
                        format!("expected delivery sequence {expected}, received {seq}"),
                        axum::http::StatusCode::CONFLICT,
                        FeederError::OutOfOrderSequence {
                            expected,
                            received: seq,
                        },
                    );
                }

                if event.prev_delivery_sequence != self.sync.applied_delivery_sequence() {
                    desynchronize(
                        &mut self.sync,
                        Desynchronization::SourcePredecessorMismatch,
                        telemetry,
                    );
                    let err_msg = format!(
                        "prev_delivery_sequence {} does not match applied sequence {}",
                        event.prev_delivery_sequence,
                        self.sync.applied_delivery_sequence()
                    );
                    return self.fail_batch_or_error(
                        telemetry,
                        is_batch,
                        mode,
                        instance_id,
                        &req.instance_id,
                        idx,
                        seq,
                        &event.event_id,
                        ErrorCode::SourcePredecessorMismatch,
                        "predecessor sequence mismatch",
                        ErrorCode::SourcePredecessorMismatch,
                        err_msg.clone(),
                        axum::http::StatusCode::CONFLICT,
                        FeederError::SourcePredecessorMismatch(err_msg),
                    );
                }

                let live_pos = self.sync.source_position().unwrap_or("");
                if event.prev_source_position != live_pos {
                    let err_msg = format!(
                        "prev_source_position does not match applied source position '{live_pos}'"
                    );
                    desynchronize(
                        &mut self.sync,
                        Desynchronization::SourcePredecessorMismatch,
                        telemetry,
                    );
                    return self.fail_batch_or_error(
                        telemetry,
                        is_batch,
                        mode,
                        instance_id,
                        &req.instance_id,
                        idx,
                        seq,
                        &event.event_id,
                        ErrorCode::SourcePredecessorMismatch,
                        "source predecessor mismatch",
                        ErrorCode::SourcePredecessorMismatch,
                        err_msg.clone(),
                        axum::http::StatusCode::CONFLICT,
                        FeederError::SourcePredecessorMismatch(err_msg),
                    );
                }

                if self.sync.dedup().contains_event_id(&event.event_id) {
                    desynchronize(
                        &mut self.sync,
                        Desynchronization::ConflictingDuplicate,
                        telemetry,
                    );
                    let err_msg = format!(
                        "event_id of sequence {seq} is already present in the retained deduplication window"
                    );
                    return self.fail_batch_or_error(
                        telemetry,
                        is_batch,
                        mode,
                        instance_id,
                        &req.instance_id,
                        idx,
                        seq,
                        &event.event_id,
                        ErrorCode::ConflictingDuplicate,
                        "duplicate event ID",
                        ErrorCode::ConflictingDuplicate,
                        err_msg.clone(),
                        axum::http::StatusCode::CONFLICT,
                        FeederError::ConflictingDuplicate(err_msg),
                    );
                }

                let next_seq = expected_seq;

                let changed_result = match &canonical_op {
                    CanonicalOp::AddNode { node } => {
                        self.graph.add_node(*node).map_err(|err| match err {
                            GraphError::NodeLimitExceeded { limit } => (
                                ErrorCode::NodeLimitExceeded,
                                format!("node limit {limit} exceeded"),
                            ),
                            _ => (ErrorCode::InvalidNode, err.to_string()),
                        })
                    }
                    CanonicalOp::Link { source, target } => {
                        if source == target {
                            Err((
                                ErrorCode::SelfLoop,
                                "self-loops are forbidden in simple undirected graphs".to_string(),
                            ))
                        } else {
                            self.graph.link(*source, *target).map_err(|err| match err {
                                GraphError::EdgeLimitExceeded { limit } => (
                                    ErrorCode::EdgeLimitExceeded,
                                    format!("edge limit {limit} exceeded"),
                                ),
                                GraphError::NodeLimitExceeded { limit } => (
                                    ErrorCode::NodeLimitExceeded,
                                    format!("node limit {limit} exceeded"),
                                ),
                                _ => (ErrorCode::InvalidEdge, err.to_string()),
                            })
                        }
                    }
                    CanonicalOp::Cut { source, target } => {
                        if source == target {
                            Err((
                                ErrorCode::SelfLoop,
                                "self-loops are forbidden in simple undirected graphs".to_string(),
                            ))
                        } else {
                            self.graph
                                .cut(*source, *target)
                                .map_err(|err| (ErrorCode::InvalidEdge, err.to_string()))
                        }
                    }
                    CanonicalOp::Progress => Ok(false),
                    CanonicalOp::SetNodeActive { node, active } => {
                        lifecycle_event(self.graph.set_node_active(*node, *active))
                    }
                    // The fingerprint is normalized (min, max); the facade
                    // gets the supplied order so that error precedence and
                    // messages match direct operations (`u` before `v`).
                    CanonicalOp::SetEdgeEnabled { enabled, .. } => {
                        let (Some(source), Some(target)) = (event.source, event.target) else {
                            unreachable!("prevalidated set_edge_enabled has both endpoints")
                        };
                        lifecycle_event(self.graph.set_edge_enabled(source.0, target.0, *enabled))
                    }
                    CanonicalOp::RemoveNode { node } => {
                        lifecycle_event(self.graph.remove_node(*node))
                    }
                };

                let changed = match changed_result {
                    Ok(ch) => ch,
                    Err((err_code, err_msg)) => {
                        return self.fail_batch_or_error(
                            telemetry,
                            is_batch,
                            mode,
                            instance_id,
                            &req.instance_id,
                            idx,
                            seq,
                            &event.event_id,
                            ErrorCode::EventFailed,
                            "domain error",
                            err_code,
                            err_msg.clone(),
                            axum::http::StatusCode::UNPROCESSABLE_ENTITY,
                            FeederError::Domain(err_code, err_msg),
                        );
                    }
                };

                let result = if changed && !matches!(canonical_op, CanonicalOp::Progress) {
                    FeederEventResult::Changed
                } else {
                    FeederEventResult::Unchanged
                };
                // Advances the version for a change, commits the sequence
                // and position, and moves the event's strings into the
                // window entry.
                self.sync.commit_event(DedupEntry {
                    delivery_sequence: next_seq,
                    event_id: event.event_id,
                    source_position: event.source_position,
                    canonical_op,
                    changed,
                });
                newly_applied_count += 1;
                count_feeder_event(telemetry, result);
                applied_stamp.pending = true;
            } else {
                // Applied sequence counter is u64::MAX and cannot be incremented.
                // Note: since seq is u64, any seq > u64::MAX is impossible on the wire.
                // This branch serves as an internal defensive guard against sequence overflow.
                count_feeder_event(telemetry, FeederEventResult::Rejected);
                return Err(FeederError::SequenceExhausted);
            }
        }

        if total_events == 1 && newly_applied_count == 0 {
            let dup = last_duplicate_entry.expect("retained duplicate entry");
            let response = FeederDuplicateResponse {
                result: FeederResult::Duplicate,
                status: DuplicateStatus::AlreadyApplied,
                instance_id: req.instance_id,
                generation: self.sync.generation(),
                event_id: dup.event_id,
                delivery_sequence: dup.delivery_sequence,
                historical_outcome: HistoricalOutcome {
                    changed: dup.changed,
                },
                current_applied_delivery_sequence: self.sync.applied_delivery_sequence(),
                current_applied_source_position: self.applied_source_position(),
                current_state_version: self.version_string(),
            };
            return Ok(FeederEventsResult::Duplicate {
                response,
                metadata: self.response_metadata(mode, instance_id),
            });
        }

        let response = FeederEventsResponse {
            result: FeederResult::Applied,
            instance_id: req.instance_id,
            generation: self.sync.generation(),
            applied_delivery_sequence: self.sync.applied_delivery_sequence(),
            applied_source_position: self.applied_source_position(),
            state_version: self.version_string(),
            events_applied: newly_applied_count,
        };
        Ok(FeederEventsResult::Applied {
            response,
            metadata: self.response_metadata(mode, instance_id),
        })
    }

    fn declare_gap(
        &mut self,
        req: GapRequest,
        mode: ServerMode,
        instance_id: &str,
        telemetry: Option<&ServiceTelemetry>,
    ) -> Result<(GapResponse, ResponseMetadata), FeederError> {
        self.validate_session_and_lease(&req.feeder_session_id, req.feeder_epoch)?;

        if self.sync.generation() == 0 {
            return Err(FeederError::GraphUninitialized);
        }
        if req.generation != self.sync.generation() {
            return Err(FeederError::StaleGeneration(format!(
                "request generation {} does not match server generation {}",
                req.generation,
                self.sync.generation()
            )));
        }

        tracing::warn!(
            failed_delivery_sequence = req.failed_delivery_sequence,
            generation = self.sync.generation(),
            reason = ?req.reason.as_deref().map(crate::logging::sanitize),
            "feeder declared unrecoverable source gap; transitioning graph to Desynchronized"
        );
        desynchronize(&mut self.sync, Desynchronization::GapDeclared, telemetry);
        let metadata = self.response_metadata(mode, instance_id);
        let res = GapResponse {
            result: FeederResult::GapAcknowledged,
            instance_id: req.instance_id,
            generation: self.sync.generation(),
            status: SyncStatus::Desynchronized,
            action_required: RequiredAction::FullRebuildRequired,
        };
        Ok((res, metadata))
    }
}

/// Owned coherent state, serialized after releasing the graph lock.
#[derive(Debug, serde::Serialize)]
pub(crate) struct GraphSnapshot {
    node_count: usize,
    edge_count: usize,
    /// Present only with lifecycle support; flattened into the object.
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    lifecycle: Option<crate::graph::LifecycleCounts>,
    max_nodes: Option<usize>,
    max_edges: Option<usize>,
    remaining_nodes: Option<usize>,
    remaining_edges: Option<usize>,
    state_version: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    instance_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    generation: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_position: Option<String>,
    #[serde(
        skip_serializing_if = "Option::is_none",
        with = "crate::service::wire_status::option"
    )]
    sync_status: Option<SyncStatus>,
    /// Source coordinates of the current generation and its applied delivery
    /// sequence (new in 1.3, with snapshots): a feeder reads them after
    /// registering its session to decide between resuming and replacing.
    /// Serialized only in source-managed mode once a generation exists.
    #[serde(skip_serializing_if = "Option::is_none")]
    source_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    source_epoch: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    applied_delivery_sequence: Option<u64>,
    /// The snapshot the current generation was restored from at startup,
    /// `null` when it was published by an import (experimental, new in 1.3).
    /// Serialized only in source-managed mode once a generation exists.
    #[serde(skip_serializing_if = "Option::is_none")]
    restored_snapshot: Option<Option<crate::snapshot::RestoredSnapshot>>,
}

/// Coherent response metadata captured under the graph lock alongside outcomes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ResponseMetadata {
    pub(crate) instance_id: String,
    pub(crate) graph_id: std::borrow::Cow<'static, str>,
    pub(crate) generation: u64,
    pub(crate) state_version: String,
    pub(crate) source_position: Option<String>,
    pub(crate) sync_status: Option<SyncStatus>,
}

impl ResponseMetadata {
    /// Formats the composite ETag value enclosed in double quotes:
    /// `"<generation>.<state_version>.<percent_encoded_source_position>"`
    #[cfg(test)]
    pub(crate) fn etag(&self) -> String {
        let pos_encoded = self
            .source_position
            .as_deref()
            .map(percent_encode_position)
            .unwrap_or_default();
        self.etag_with_encoded_position(&pos_encoded)
    }

    /// Formats the same composite ETag from an already percent-encoded
    /// source position, so response construction encodes it only once.
    pub(crate) fn etag_with_encoded_position(&self, pos_encoded: &str) -> String {
        format!(
            "\"{}.{}.{}\"",
            self.generation, self.state_version, pos_encoded
        )
    }
}

/// Query/mutation outcomes paired with coherent graph metadata under one lock boundary.
#[derive(Debug)]
pub(crate) struct ExecutionResult {
    pub(crate) outcomes: Vec<Outcome>,
    pub(crate) metadata: ResponseMetadata,
}

impl ExecutionResult {
    /// Sets the graph identifier of the response metadata.
    fn with_graph_id(mut self, graph_id: std::borrow::Cow<'static, str>) -> Self {
        self.metadata.graph_id = graph_id;
        self
    }
}

impl std::ops::Deref for ExecutionResult {
    type Target = [Outcome];
    fn deref(&self) -> &Self::Target {
        &self.outcomes
    }
}

/// Graph snapshot paired with coherent response metadata under one lock boundary.
#[derive(Debug)]
pub(crate) struct StatsResult {
    pub(crate) snapshot: GraphSnapshot,
    pub(crate) metadata: ResponseMetadata,
}

impl std::ops::Deref for StatsResult {
    type Target = GraphSnapshot;
    fn deref(&self) -> &Self::Target {
        &self.snapshot
    }
}

/// Admission failure or a worker that cannot safely use the graph.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum ServiceError {
    /// The admission lane is full (HTTP 503 `busy`).
    Busy,
    /// The owning tenant has its quota of pending jobs over all its graphs
    /// (HTTP 503 `busy`, like a full lane). Only created graphs have quotas.
    TenantQuota,
    /// The graph failed (a worker panicked): HTTP 503 `unavailable` on the
    /// default graph's routes, 409 `graph_unavailable` on per-graph routes.
    Unavailable,
    /// The graph started deleting between its lookup and the admission of
    /// the job (HTTP 404 `graph_not_found`). Never produced by the default
    /// graph, which cannot be deleted.
    GraphGone,
    /// The graph is registered but its state is still being constructed: a
    /// created `external/snapshot` graph restored from its snapshot at
    /// startup (HTTP 503 `unavailable` on every route, a temporary refusal;
    /// not the 409 `graph_unavailable` of a failed graph).
    Loading,
    /// A durable graph's log write or sync failed (HTTP 503
    /// `durability_failed`): the graph is failed and the request's outcome
    /// is unknown (ADR 0019 decision 5).
    DurabilityFailed,
    /// The request's `Idempotency-Key` was committed on this durable graph
    /// with a different request (HTTP 422 `idempotency_key_reused`).
    IdempotencyKeyReused,
    /// A memory budget refused the work before it ran (ADR 0023): HTTP 409
    /// `memory_budget_exceeded` or `graph_too_large`, or 503 `memory_busy`.
    Memory(crate::residency::MemoryRefusal),
    /// Loading the unloaded `bounded` graph from its files failed (HTTP 503
    /// `graph_load_failed`); it stays unloaded and other graphs are not
    /// affected (ADR 0020 decision 7).
    GraphLoadFailed,
    /// In cluster mode, this node did not serve the created graph
    /// (ADR 0027): see [`ClusterRefusal`].
    Cluster(ClusterRefusal),
}

/// The graph a job runs on: the default graph of the single-graph routes, or
/// a graph created through `/v1/graphs`, reached through the per-graph routes
/// (`/v1/graphs/{graph_id}/...`, #155 G2).
///
/// The default graph is the service's permanent pin, so the single-graph
/// routes do no registry lookup and copy nothing per request. A created
/// graph carries the handle its lookup returned (which pins it until the
/// target is dropped), its own mode and its identifier.
#[derive(Clone)]
pub(crate) enum Target {
    /// The default graph.
    Default,
    /// A created graph.
    Graph(Arc<ScopedGraph>),
}

/// A created graph resolved in its tenant's scope, see [`Target::Graph`].
pub(crate) struct ScopedGraph {
    handle: GraphHandle<GraphState>,
    mode: ServerMode,
    /// Whether the record's mode token is `durable` (a `knotrel/wal` graph).
    durable: bool,
}

impl ScopedGraph {
    /// Wraps a handle found in the caller's tenant scope. `mode` is the mode
    /// recorded at creation; a graph recorded as `durable` takes direct
    /// mutations, like a standalone graph, through the durable write path.
    pub(crate) fn new(handle: GraphHandle<GraphState>, mode: ServerMode) -> Self {
        let durable = handle.record().mode() == Some(crate::durable::MODE);
        Self {
            handle,
            mode,
            durable,
        }
    }
}

impl Target {
    /// The handle of the targeted graph.
    pub(crate) fn handle<'a>(&'a self, service: &'a ServiceInner) -> &'a GraphHandle<GraphState> {
        match self {
            Self::Default => &service.graph,
            Self::Graph(scoped) => &scoped.handle,
        }
    }

    /// Whether the targeted graph has failed and refuses all work.
    pub(crate) fn is_failed(&self, service: &ServiceInner) -> bool {
        self.handle(service).is_failed()
    }

    /// The mode of the targeted graph: the server's for the default graph,
    /// the recorded one for a created graph.
    pub(crate) fn mode(&self, service: &ServiceInner) -> ServerMode {
        match self {
            Self::Default => service.mode,
            Self::Graph(scoped) => scoped.mode,
        }
    }

    /// Whether this is the default graph, whose node and edge counts, sync
    /// gauges and readiness word the service publishes.
    pub(crate) fn is_default(&self) -> bool {
        matches!(self, Self::Default)
    }

    /// Whether the targeted graph is durable (`knotrel/wal`, ADR 0019): its
    /// mutations take the durable write path and it accepts no feeder.
    pub(crate) fn is_durable(&self, service: &ServiceInner) -> bool {
        match self {
            Self::Default => service.durable,
            Self::Graph(scoped) => scoped.durable,
        }
    }

    /// The owning tenant recorded in a created graph's checkpoints; `None`
    /// for the default graph.
    fn tenant(&self) -> Option<String> {
        match self {
            Self::Default => None,
            Self::Graph(scoped) => scoped.handle.tenant().name().map(str::to_owned),
        }
    }

    /// The graph identifier of the response metadata
    /// (`X-Knotrel-Graph-Id`); borrowed for the default graph.
    pub(crate) fn graph_id(&self) -> std::borrow::Cow<'static, str> {
        match self {
            Self::Default => std::borrow::Cow::Borrowed(DEFAULT_GRAPH_ID),
            Self::Graph(scoped) => std::borrow::Cow::Owned(scoped.handle.id().as_str().to_owned()),
        }
    }
}

/// Whether a graph job can change state. Only state-changing jobs produce
/// uncertain-outcome observations when abandoned or panicking.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum JobEffect {
    ReadOnly,
    MayChangeState,
}

/// The single import permit, owned by the HTTP handler while it reads the
/// body and then by the import worker.
///
/// Carries the import's [`ImportObservation`] when import metrics exist.
/// Fields drop in declaration order, so the observation records the import
/// and clears `in_progress` before the semaphore permit is released.
pub(crate) struct ImportPermit {
    observation: Option<ImportObservation>,
    permit: knotrel_runtime::ImportPermit,
}

impl ImportPermit {
    /// Ends the `receive` phase; `complete` is false when the body read failed.
    pub(crate) fn received(&mut self, complete: bool) {
        if let Some(observation) = &mut self.observation {
            observation.received(complete);
        }
    }

    /// Admits a job of `handle`'s graph on this permit, instead of a lane.
    pub(crate) fn admit(
        &self,
        handle: &GraphHandle<GraphState>,
    ) -> Result<Admitted<GraphState>, AdmitError> {
        handle.admit_import(&self.permit)
    }

    pub(crate) fn observe(&mut self, step: fn(&mut ImportObservation)) {
        if let Some(observation) = &mut self.observation {
            step(observation);
        }
    }
}

/// Everything the import worker closure owns for accounting.
///
/// Fields drop in declaration order, whether the closure runs or is dropped
/// unrun: the import is recorded and its permit released before the job
/// count falls, so shutdown cannot report the jobs drained while an import
/// is still being recorded or still holds its permit.
struct ImportJob {
    import: ImportPermit,
    _job_guard: crate::lifecycle::JobGuard,
}

/// Worker-owned RAII failure guard ensuring any panic during execution immediately
/// marks the service unavailable, even if the awaiting async caller was cancelled.
///
/// It also records `worker_panic` for state-changing jobs. Counting here,
/// on the worker, rather than in the caller's `JoinError` mapping keeps the
/// observation when the caller is gone and avoids counting it twice.
///
/// A panic while the job holds the graph lock is also caught by the runtime,
/// which fails the graph before releasing the lock; this guard covers the
/// rest of the worker (hooks, off-lock import preparation).
struct WorkerPanicGuard<'a> {
    graph: &'a GraphHandle<GraphState>,
    // Set only for state-changing jobs when metrics are enabled.
    panic_telemetry: Option<Arc<ServiceTelemetry>>,
    success: bool,
}

impl Drop for WorkerPanicGuard<'_> {
    fn drop(&mut self) {
        if !self.success && std::thread::panicking() {
            self.graph.fail();
            if let Some(telemetry) = &self.panic_telemetry {
                telemetry.uncertain(Uncertainty::WorkerPanic);
            }
        }
    }
}

/// Counts one evaluated feeder event when telemetry is enabled.
fn count_feeder_event(telemetry: Option<&ServiceTelemetry>, result: FeederEventResult) {
    if let Some(telemetry) = telemetry {
        telemetry.count_feeder_event(result);
    }
}

/// Stamps the last-applied instant when dropped after at least one applied,
/// non-duplicate event.
///
/// Feeder batches apply up to `MAX_BATCH_OPERATIONS` events under the graph
/// lock; reading the clock once per request rather than once per event keeps
/// that work out of the lock hold. The guard is dropped while the lock is
/// still held, on success, partial failure, early error and unwinding alike,
/// so stamps stay ordered. The gauge has millisecond resolution, so the
/// later read changes no observable ordering between requests.
struct AppliedStamp<'a> {
    telemetry: Option<&'a ServiceTelemetry>,
    pending: bool,
}

impl Drop for AppliedStamp<'_> {
    fn drop(&mut self) {
        if self.pending
            && let Some(telemetry) = self.telemetry
        {
            telemetry.mark_applied();
        }
    }
}

/// Moves the graph into `desynchronized`, counting the transition only when
/// it was not already there.
fn desynchronize(
    sync: &mut GraphSync,
    cause: Desynchronization,
    telemetry: Option<&ServiceTelemetry>,
) {
    if sync.desynchronize()
        && let Some(telemetry) = telemetry
    {
        telemetry.count_desynchronization(cause);
    }
}

/// Counts one rejected feeder request when telemetry is enabled and the
/// error is a feeder-protocol rejection.
/// Logs (always) and counts (with metrics) a feeder rejection by its code.
fn count_feeder_rejection(telemetry: Option<&ServiceTelemetry>, error: &FeederError) {
    if let Some(code) = FeederRejection::of(error) {
        crate::logging::log_feeder_rejection(code.label());
        if let Some(telemetry) = telemetry {
            telemetry.count_feeder_rejection(code);
        }
    }
}

/// The refusal of an import's admission: a created graph that started
/// deleting after its lookup is gone; anything else (never produced by the
/// default graph, which is never loading or deleting) is `unavailable`.
fn import_refusal(error: AdmitError, is_default: bool) -> FeederError {
    match error {
        AdmitError::Deleting if !is_default => FeederError::GraphGone,
        AdmitError::Loading => FeederError::Loading,
        AdmitError::Fenced(refusal) => FeederError::Cluster(fenced_refusal(refusal)),
        _ => FeederError::Unavailable,
    }
}

/// Publishes the live graph's counts while the caller holds its lock.
pub(crate) fn publish_graph_counts(telemetry: Option<&ServiceTelemetry>, state: &GraphState) {
    if let Some(telemetry) = telemetry {
        telemetry.publish_graph_counts(&state.graph);
    }
}

impl Service {
    /// Creates the service; zero capacity intentionally rejects every request.
    #[allow(dead_code)]
    pub(crate) fn new(
        graph: impl Into<ServiceGraph>,
        capacity: usize,
        lifecycle: Lifecycle,
    ) -> Self {
        let config = crate::ServerConfig::default();
        Self::with_config(graph, capacity, lifecycle, &config)
    }

    /// Creates the service with validated startup settings.
    pub(crate) fn with_config(
        graph: impl Into<ServiceGraph>,
        capacity: usize,
        lifecycle: Lifecycle,
        config: &crate::ServerConfig,
    ) -> Self {
        let state = GraphState::new(graph.into(), config.dedup_window_size());
        Self::with_default_state(state, capacity, lifecycle, config)
    }

    /// Creates the service around the default graph's state: a fresh graph,
    /// or a durable graph recovered from its log ([`GraphState::durable`]).
    pub(crate) fn with_default_state(
        state: GraphState,
        capacity: usize,
        lifecycle: Lifecycle,
        config: &crate::ServerConfig,
    ) -> Self {
        let durable = state.is_durable();
        let graph = &state.graph;
        let engine = graph.engine();
        let topology_lifecycle = graph.is_lifecycle();
        let mode = config.mode();
        let instance_id = fresh_instance_id();
        let max_import_body_bytes = config.max_import_body_bytes();
        let telemetry = config.metrics_enabled().then(|| {
            ServiceTelemetry::new(
                mode,
                topology_lifecycle,
                graph.is_inspectable(),
                config.max_concurrent_queries().is_some(),
                config.snapshots().is_some(),
            )
        });
        if let Some(telemetry) = &telemetry {
            telemetry.publish_graph_counts(graph);
        }

        // Validated by `ServerConfig` (every limit at most the semaphore
        // maximum, a limiter of at least one slot); `Service::new` callers
        // pass small capacities, zero included.
        let limits = AdmissionLimits::new(
            capacity,
            config.feeder_reserved_jobs(),
            FEEDER_CONTROL_PERMITS,
        )
        .and_then(|limits| limits.with_max_concurrent_queries(config.max_concurrent_queries()))
        .expect("ServerConfig validates the admission limits");
        let runtime_config =
            knotrel_runtime::RuntimeConfig::default().with_tenant_quotas(config.tenant_quotas());
        // With a memory budget the runtime accounts, reserves and refuses
        // (ADR 0020, ADR 0023); without one it is the 1.3 runtime.
        let loader = (config.memory_budget().is_some() && config.persistence().is_some())
            .then(|| Arc::new(crate::residency::Loader::new(config)));
        let runtime = if config.memory_budget().is_some() {
            let dyn_loader = loader
                .clone()
                .map(|loader| loader as Arc<dyn knotrel_runtime::GraphLoader<GraphState>>);
            Runtime::with_residency(runtime_config, config.residency_config(), dyn_loader)
        } else {
            Runtime::new(runtime_config)
        };
        let info_limits = graph.limits();
        let info_inspection = graph.is_inspectable();

        let (mode_str, inst_id_opt) = match mode {
            ServerMode::Standalone => (None, None),
            ServerMode::SourceManaged => (Some(mode.as_str()), Some(instance_id.clone())),
        };

        let default_graph = runtime
            .create_default(limits, state)
            .expect("a new runtime has no default graph yet");
        // Cluster mode fences every created graph (ADR 0026), so fencing is
        // on before the catalogued graphs are registered.
        let cluster = config.cluster().map(|settings| {
            let node = crate::cluster::ClusterNode::new(
                settings,
                settings
                    .control_plane_link()
                    .expect("with_cluster attaches a control plane")
                    .clone(),
                runtime.clone(),
                Arc::clone(
                    config
                        .persistence()
                        .expect("cluster mode requires a data directory"),
                ),
            );
            runtime
                .enable_fencing(node.fencing())
                .expect("a new runtime has no created graph and no fencing yet");
            node
        });
        if let Some(persistence) = config.persistence() {
            persistence.reopen(
                &runtime,
                crate::graphs::admission_limits(config),
                config,
                loader.as_deref(),
            );
        }

        let service = Self(Arc::new(ServiceInner {
            info: crate::ServerInfo {
                engine: engine.as_str(),
                experimental: engine.is_experimental(),
                max_pending_jobs: capacity,
                max_body_bytes: crate::MAX_BODY_BYTES,
                max_batch_operations: crate::MAX_BATCH_OPERATIONS,
                max_nodes: info_limits.max_nodes,
                max_edges: info_limits.max_edges,
                mode: mode_str,
                instance_id: inst_id_opt,
                topology_lifecycle,
                inspection: info_inspection,
                feeder_reserved_jobs: (mode == ServerMode::SourceManaged)
                    .then(|| config.feeder_reserved_jobs()),
                persistence: if durable {
                    Some(crate::durable::PERSISTENCE)
                } else {
                    (mode == ServerMode::SourceManaged).then(|| {
                        if config.snapshots().is_some() {
                            "snapshot"
                        } else {
                            "none"
                        }
                    })
                },
                authority: durable.then_some(crate::durable::AUTHORITY),
                cluster: config.cluster().map(crate::ClusterInfo::from),
            },
            runtime,
            graph: default_graph,
            published_readiness: Arc::new(AtomicU64::new(PublishedReadiness::pack(
                SyncStatus::Uninitialized,
                0,
                0,
            ))),
            lifecycle,
            mode,
            instance_id: instance_id.into(),
            max_import_body_bytes,
            telemetry,
            snapshots: config.snapshots().cloned(),
            durable,
            memory_refusals: crate::residency::Refusals::default(),
            evictor: std::sync::OnceLock::new(),
            loader,
            load_wait: config.request_timeout(),
            cluster,
        }));
        if let Some(cluster) = &service.cluster {
            cluster.start();
        }
        if mode == ServerMode::SourceManaged
            && let Some(dir) = service.snapshots.clone()
        {
            service.start_restore(dir);
        }
        if service.loader.is_some() {
            // Weak: a dropped service (and its data directory's lock) is
            // not kept alive by its eviction thread.
            let weak = Arc::downgrade(&service.0);
            let evictor = crate::residency::Evictor::start(move || {
                weak.upgrade().is_some_and(|inner| {
                    // Replicas first (ADR 0041 decision 5).
                    if let Some(cluster) = &inner.cluster {
                        cluster.held_replicas().evict(&inner.runtime);
                    }
                    crate::residency::Evictor::evict(&inner.runtime);
                    true
                })
            });
            let _ = service.evictor.set(evictor);
        }
        service
    }

    /// Restores the default graph from the newest valid snapshot, in the
    /// background (ADR 0016, decision Q3 of the design note on #157).
    ///
    /// The graph reads as `loading` (`/ready` 503) while the server already
    /// serves probes and `/v1/info`. The restore holds the import permit, so
    /// a feeder import meanwhile gets 503 `import_in_progress` and retries.
    /// Reading, decoding, the compatibility check and building the graph run
    /// off-lock on a dedicated thread (no async runtime is needed); the
    /// result is published under the graph lock like an import: generation 1
    /// of this instance, `state_version` 0, the snapshot's source ID, epoch
    /// and applied position, delivery sequence 0, an empty deduplication
    /// window and status `catching_up` (read as `stale` while no feeder lease
    /// covers it). The graph is never ready until the feeder's barrier. Without a valid snapshot, or when it cannot be used,
    /// the graph returns to `uninitialized` and the feeder bootstraps as
    /// without snapshots; files are never deleted.
    fn start_restore(&self, dir: Arc<crate::snapshot::SnapshotDir>) {
        let permit = self
            .runtime
            .try_acquire_import()
            .expect("a new runtime's import permit is free");
        let current = self.published_readiness();
        let loading = PublishedReadiness::pack(
            SyncStatus::Loading,
            current.seq.wrapping_add(1),
            current.deadline_millis,
        );
        self.published_readiness.store(loading, Ordering::Release);
        let settings = crate::snapshot::GraphSettings {
            engine: engine_from_label(self.info.engine),
            limits: knotrel_core::GraphLimits {
                max_nodes: self.info.max_nodes,
                max_edges: self.info.max_edges,
            },
            lifecycle: self.info.topology_lifecycle,
            inspection: self.info.inspection,
        };
        let job_guard = self.lifecycle.track_job();
        let service = self.clone();
        // Like `std::thread::spawn`, a thread the OS cannot create is fatal.
        std::thread::Builder::new()
            .name("knotrel-restore".into())
            .spawn(move || {
                let _job_guard = job_guard;
                service.restore(&dir, settings, permit, loading);
            })
            .expect("cannot start the snapshot restore thread");
    }

    /// Ends the restore without a graph: releases the import permit, then
    /// returns the published status from the restore's own `loading` word to
    /// `uninitialized`. In this order a feeder that sees the end of loading
    /// can import at once; an import that starts in between publishes its
    /// own status, which this leaves alone.
    fn end_loading(&self, permit: knotrel_runtime::ImportPermit, loading: u64) {
        drop(permit);
        let current = PublishedReadiness::unpack(loading);
        let _ = self.published_readiness.compare_exchange(
            loading,
            PublishedReadiness::pack(
                SyncStatus::Uninitialized,
                current.seq.wrapping_add(1),
                current.deadline_millis,
            ),
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    /// The body of the restore thread: load, publish, or fall back.
    ///
    /// The restore holds the import permit until the graph is published or
    /// the restore gives up, and releases it before the end of loading is
    /// visible.
    fn restore(
        &self,
        dir: &crate::snapshot::SnapshotDir,
        settings: crate::snapshot::GraphSettings,
        permit: knotrel_runtime::ImportPermit,
        loading: u64,
    ) {
        use crate::metrics::{SnapshotOperation, SnapshotOutcome};
        let mut permit = Some(permit);
        let outcome = dir.load(settings).and_then(|loaded| {
            loaded
                .map(|restored| self.publish_restored(restored, &mut permit))
                .transpose()
        });
        let telemetry = self.telemetry.as_deref();
        let counted = match outcome {
            Ok(None) => {
                tracing::info!("no snapshot to restore; waiting for the feeder's import");
                self.end_loading(permit.take().expect("held until here"), loading);
                return;
            }
            Ok(Some(())) => SnapshotOutcome::Success,
            Err(reason) => {
                tracing::warn!(
                    reason,
                    "snapshot restore failed; falling back to a rebuild by the feeder"
                );
                self.end_loading(permit.take().expect("held until here"), loading);
                SnapshotOutcome::Fallback
            }
        };
        if let Some(telemetry) = telemetry {
            telemetry.snapshot(SnapshotOperation::Restore, counted, 0);
        }
    }

    /// Publishes a restored graph under the graph lock like an import
    /// (contract §8.3). The graph is empty with generation 0: the restore
    /// holds the import permit from construction. The permit is released
    /// under the graph lock just before the new status is published, so an
    /// import that sees it can start at once and still finds the restored
    /// generation when it takes the lock. On an error the permit stays in
    /// `permit` for the fallback.
    fn publish_restored(
        &self,
        restored: crate::snapshot::RestoredGraph,
        permit: &mut Option<knotrel_runtime::ImportPermit>,
    ) -> Result<(), String> {
        use crate::snapshot::because;
        let crate::snapshot::RestoredGraph {
            graph,
            progress,
            snapshot,
        } = restored;
        let telemetry = self.telemetry.as_deref();
        let published_atomic = &self.published_readiness;
        let empty = self
            .graph
            .write_now(|state| {
                debug_assert_eq!(state.sync.generation(), 0, "held by the import permit");
                let before = state.sync_point();
                state
                    .sync
                    .begin_restored_generation(&progress)
                    .map_err(because("the snapshot cannot start a generation"))?;
                let empty = std::mem::replace(&mut state.graph, graph);
                state.catchup = None;
                state.completed_catchup = None;
                state.restored = Some(snapshot.clone());
                drop(permit.take());
                published_atomic.store(state.current_readiness_word(), Ordering::Release);
                if let Some(telemetry) = telemetry {
                    telemetry.publish_graph_counts(&state.graph);
                }
                tracing::info!(
                    snapshot_id = %snapshot.snapshot_id,
                    generation = state.sync.generation(),
                    node_count = state.graph.node_count(),
                    edge_count = state.graph.edge_count(),
                    source_id = %crate::logging::sanitize(state.sync.source_id().unwrap_or("")),
                    source_position = %crate::logging::sanitize(state.sync.source_position().unwrap_or("")),
                    "graph restored from snapshot; catching up until the feeder's barrier"
                );
                before.log_transition(state.sync_point(), "snapshot_restore", state.sync.source_position());
                Ok::<_, String>(empty)
            })
            .map_err(because("cannot publish the restored graph"))??;
        // The empty graph is freed after the lock is released.
        drop(empty);
        Ok(())
    }

    /// The graph runtime, whose registry also holds the graphs created
    /// through the graph resource routes.
    pub(crate) fn runtime(&self) -> &Runtime<GraphState> {
        &self.runtime
    }

    /// This node's cluster membership, in cluster mode only.
    pub(crate) fn cluster(&self) -> Option<&crate::cluster::ClusterNode> {
        self.cluster.as_ref()
    }

    /// Whether the server is shutting down.
    pub(crate) fn is_draining(&self) -> bool {
        self.lifecycle.phase() == crate::Phase::Draining
    }

    /// A reference that does not keep the service alive, for background
    /// tasks that must end with it (a live task would otherwise hold the
    /// data directory's files open).
    pub(crate) fn downgrade(&self) -> WeakService {
        WeakService(Arc::downgrade(&self.0))
    }

    /// Rejection and uncertain-outcome counters, present when metrics are enabled.
    pub(crate) fn telemetry(&self) -> Option<&Arc<ServiceTelemetry>> {
        self.telemetry.as_ref()
    }

    /// Counts a request refused before its graph job or import ran.
    /// Counts a memory refusal for `knotrel_memory_refusals_total`.
    pub(crate) fn count_memory_refusal(&self, refusal: crate::residency::MemoryRefusal) {
        self.memory_refusals.count(refusal);
    }

    /// The number of memory refusals with `refusal`'s code.
    pub(crate) fn memory_refusals(&self, refusal: crate::residency::MemoryRefusal) -> u64 {
        self.memory_refusals.get(refusal)
    }

    /// The refusal of a growing batch whose growth could not be reserved,
    /// counted.
    fn refuse_growth(&self, error: knotrel_runtime::MemoryError) -> ServiceError {
        let refusal = crate::residency::MemoryRefusal::of_write(error);
        tracing::warn!(
            code = refusal.code().as_str(),
            "batch refused for memory; nothing applied"
        );
        self.count_memory_refusal(refusal);
        ServiceError::Memory(refusal)
    }

    pub(crate) fn count_rejection(&self, reason: Rejection) {
        if let Some(telemetry) = &self.telemetry {
            telemetry.reject(reason);
        }
    }

    fn telemetry_for(&self, effect: JobEffect) -> Option<Arc<ServiceTelemetry>> {
        self.telemetry
            .as_ref()
            .filter(|_| effect == JobEffect::MayChangeState)
            .cloned()
    }

    /// Acquires the single import permit before reading request body.
    pub(crate) fn acquire_import_permit(&self) -> Result<ImportPermit, FeederError> {
        let permit = self.runtime.try_acquire_import().map_err(|_| {
            tracing::warn!("import capacity exhausted; rejecting with 503 import_in_progress");
            self.count_rejection(Rejection::busy(Lane::Import));
            FeederError::ImportInProgress
        })?;
        Ok(ImportPermit {
            observation: ImportObservation::acquired(self.telemetry.as_ref()),
            permit,
        })
    }

    /// Counts a job outside the service's job paths until the guard drops:
    /// a graceful shutdown waits for it.
    pub(crate) fn track_job(&self) -> crate::lifecycle::JobGuard {
        self.lifecycle.track_job()
    }

    /// Publishes the size of the default graph while the caller holds its
    /// lock; nothing for a created graph.
    pub(crate) fn publish_size(&self, target: &Target, state: &GraphState) {
        publish_graph_counts(
            self.telemetry.as_deref().filter(|_| target.is_default()),
            state,
        );
    }

    /// Wakes the background eviction if the budgets call for it.
    pub(crate) fn wake_evictor(&self) {
        if let Some(evictor) = self.evictor.get()
            && self.runtime.eviction_needed()
        {
            evictor.wake();
        }
    }

    /// Returns the maximum allowed size in bytes for a graph import payload.
    pub(crate) fn max_import_body_bytes(&self) -> usize {
        self.max_import_body_bytes
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn seed_version_for_test(&self, decimal_str: &str) {
        let _ = self.graph.write_now(|state| {
            state.sync.fields_mut_for_test().version =
                knotrel_runtime::StateVersion::parse(decimal_str).expect("decimal test version");
        });
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(crate) fn seed_sequence_for_test(&self, sequence: u64) {
        let _ = self.graph.write_now(|state| {
            state.sync.fields_mut_for_test().applied_delivery_sequence = sequence;
        });
    }

    #[cfg(any(test, feature = "test-support"))]
    #[allow(dead_code)]
    pub(crate) fn seed_generation_for_test(&self, generation: u64) {
        let _ = self.graph.write_now(|state| {
            state.sync.fields_mut_for_test().generation = generation;
        });
    }

    #[cfg(any(test, feature = "test-support"))]
    #[allow(dead_code)]
    pub(crate) fn applied_delivery_sequence(&self) -> u64 {
        self.graph
            .read_now(|state| state.sync.applied_delivery_sequence())
            .expect("test graph has not failed")
    }

    #[cfg(any(test, feature = "test-support"))]
    #[allow(dead_code)]
    pub(crate) fn set_sync_status_for_test(&self, status: SyncStatus) {
        let _ = self.graph.write_now(|state| state.sync.set_status(status));
        let current = self.published_readiness();
        self.published_readiness.store(
            PublishedReadiness::pack(status, current.seq.wrapping_add(1), current.deadline_millis),
            Ordering::Release,
        );
    }

    #[cfg(any(test, feature = "test-support"))]
    #[allow(dead_code)]
    pub(crate) fn set_published_readiness_for_test(&self, status: SyncStatus, deadline_ms: u64) {
        let _ = self.graph.write_now(|state| state.sync.set_status(status));
        let current = self.published_readiness();
        self.published_readiness.store(
            PublishedReadiness::pack(status, current.seq.wrapping_add(1), deadline_ms),
            Ordering::Release,
        );
    }

    #[cfg(any(test, feature = "test-support"))]
    #[allow(dead_code)]
    pub(crate) fn mark_unavailable_for_test(&self) {
        self.graph.fail();
    }

    /// Reports whether a worker failure permanently disabled graph work.
    pub(crate) fn is_unavailable(&self) -> bool {
        self.graph.is_failed()
    }

    /// Returns the operating mode of this service.
    pub(crate) fn topology_lifecycle(&self) -> bool {
        self.info.topology_lifecycle
    }

    pub(crate) fn mode(&self) -> ServerMode {
        self.mode
    }

    /// Returns the process instance identifier.
    pub(crate) fn instance_id(&self) -> &str {
        &self.instance_id
    }

    /// Reads the packed readiness word lock-free.
    pub(crate) fn published_readiness_word(&self) -> u64 {
        self.published_readiness.load(Ordering::Acquire)
    }

    /// Reads the current published readiness state lock-free.
    pub(crate) fn published_readiness(&self) -> PublishedReadiness {
        PublishedReadiness::unpack(self.published_readiness_word())
    }

    /// Reads the current synchronization status lock-free.
    pub(crate) fn sync_status(&self) -> SyncStatus {
        self.published_readiness().status
    }

    /// Reports whether the feeder lease has expired without taking the graph lock.
    #[allow(dead_code)]
    pub(crate) fn is_lease_expired(&self) -> bool {
        let published = self.published_readiness();
        if published.deadline_millis == 0 {
            return true;
        }
        now_to_millis() > published.deadline_millis
    }

    /// Reads effective immutable settings without waiting for graph work.
    pub(crate) fn info(&self) -> crate::ServerInfo {
        self.info.clone()
    }

    /// Registers a feeder session under graph lock.
    pub(crate) async fn register_session(
        &self,
        target: &Target,
        req: SessionRequest,
    ) -> Result<SessionResponse, FeederError> {
        if target.is_durable(self) {
            return Err(FeederError::AuthorityMismatch);
        }
        if target.mode(self) != ServerMode::SourceManaged {
            return Err(FeederError::ModeMismatch);
        }
        if *req.instance_id != *self.instance_id {
            return Err(FeederError::StaleInstanceId(format!(
                "request instance_id does not match the server's instance_id '{}'",
                self.instance_id
            )));
        }
        if !(MIN_LEASE_DURATION_MS..=MAX_LEASE_DURATION_MS).contains(&req.lease_duration_ms) {
            let error = FeederError::InvalidLeaseDuration;
            count_feeder_rejection(self.telemetry.as_deref(), &error);
            return Err(error);
        }
        let published_atomic = target
            .is_default()
            .then(|| self.published_readiness.clone());
        let instance_id = Arc::clone(&self.instance_id);
        let telemetry = self.telemetry.clone();
        self.run_on(
            target,
            Lane::FeederControl,
            JobKind::FeederSession,
            JobEffect::MayChangeState,
            move |state| {
                let res = state
                    .register_session(req, instance_id.to_string())
                    .inspect_err(|error| count_feeder_rejection(telemetry.as_deref(), error))?;
                let word = state.current_readiness_word();
                if let Some(published) = &published_atomic {
                    published.store(word, Ordering::Release);
                }
                Ok(res)
            },
        )
        .await
        .map_err(|error| FeederError::from_service(error, Lane::FeederControl))?
    }

    /// Renews the active feeder lease under graph lock.
    pub(crate) async fn heartbeat(
        &self,
        target: &Target,
        req: HeartbeatRequest,
    ) -> Result<HeartbeatResponse, FeederError> {
        if target.is_durable(self) {
            return Err(FeederError::AuthorityMismatch);
        }
        if target.mode(self) != ServerMode::SourceManaged {
            return Err(FeederError::ModeMismatch);
        }
        if *req.instance_id != *self.instance_id {
            return Err(FeederError::StaleInstanceId(format!(
                "request instance_id does not match the server's instance_id '{}'",
                self.instance_id
            )));
        }
        let published_atomic = target
            .is_default()
            .then(|| self.published_readiness.clone());
        let instance_id = Arc::clone(&self.instance_id);
        let telemetry = self.telemetry.clone();
        self.run_on(
            target,
            Lane::FeederControl,
            JobKind::FeederHeartbeat,
            JobEffect::MayChangeState,
            move |state| {
                let res = state
                    .heartbeat(req, instance_id.to_string())
                    .inspect_err(|error| count_feeder_rejection(telemetry.as_deref(), error))?;
                let word = state.current_readiness_word();
                if let Some(published) = &published_atomic {
                    published.store(word, Ordering::Release);
                }
                Ok(res)
            },
        )
        .await
        .map_err(|error| FeederError::from_service(error, Lane::FeederControl))?
    }

    /// Atomically constructs and publishes a new graph topology on a blocking worker.
    ///
    /// The import holds the process's import permit instead of a lane
    /// permit. Parsing and candidate construction run off-lock; publication
    /// runs as one exclusive job of the default graph, whose failure mark
    /// covers the swap.
    pub(crate) async fn import(
        &self,
        target: &Target,
        permit: ImportPermit,
        raw_bytes: axum::body::Bytes,
        if_match: Option<String>,
    ) -> Result<ImportResponse, FeederError> {
        // The default graph is never loading or deleting; a created graph
        // that started deleting after its lookup is gone. An import takes
        // no tenant pending-job slot: the single import permit bounds it.
        let is_default = target.is_default();
        // Refused during a planned move's cutover (ADR 0028 decision 3).
        let ticket = self
            .admit_write(target)
            .map_err(|error| FeederError::from_service(error, Lane::FeederData))?;
        let admitted = target
            .handle(self)
            .admit_import(&permit.permit)
            .map_err(|error| import_refusal(error, is_default))?;
        let job_guard = self.lifecycle.track_job();
        let service = self.clone();
        let worker_target = target.clone();
        let expected_graph_id = target.graph_id();
        // Only the default graph publishes a readiness word (`/ready`).
        let published_atomic = self.published_readiness.clone();
        let panic_telemetry = self.telemetry_for(JobEffect::MayChangeState);
        let engine = self.info.engine;
        let topology_lifecycle = self.info.topology_lifecycle;
        let inspection = self.info.inspection;
        let limits = knotrel_core::GraphLimits {
            max_nodes: self.info.max_nodes,
            max_edges: self.info.max_edges,
        };
        let instance_id = Arc::clone(&self.instance_id);

        // A failed graph refuses the import when it takes the lock, after
        // the body was read, as before; until then it is not initial.
        let is_initial = is_default
            && self
                .graph
                .read_now(|state| state.sync.generation() == 0)
                .unwrap_or(false);
        if is_initial {
            let current = PublishedReadiness::unpack(published_atomic.load(Ordering::Acquire));
            let loading_word = PublishedReadiness::pack(
                SyncStatus::Loading,
                current.seq.wrapping_add(1),
                current.deadline_millis,
            );
            published_atomic.store(loading_word, Ordering::Release);
        }

        let job = ImportJob {
            import: permit,
            _job_guard: job_guard,
        };
        let graph_job = admitted.start().await;
        let clock = JobClock::submit(self.telemetry.as_ref(), JobKind::ImportPublish);
        // The worker logs inside the submitting request's span (M6.3).
        let span = tracing::Span::current();
        let handle = tokio::task::spawn_blocking(move || {
            let _span = span.enter();
            JobClock::start(clock.as_ref());
            // Dropped last, after the lock and the request state, so the
            // `publish` phase and the terminal result include them. Bound as
            // a whole so the closure captures it as one value.
            let mut job = job;
            // Pins the graph until the worker ends.
            let graph_job = graph_job;
            // Given back when the worker ends: a cutover waits for it.
            let _ticket = ticket;
            job.import.observe(ImportObservation::enter_worker);
            // An unloaded graph is loaded first: the import's checks and a
            // replacement need its state.
            service
                .make_resident(&graph_job)
                .map_err(|error| FeederError::from_service(error, Lane::FeederData))?;
            let lifecycle = &service.lifecycle;
            let telemetry = &service.telemetry;
            // The default graph's gauges (size, last-applied age, catch-up).
            let gauges = telemetry.as_deref().filter(|_| is_default);
            let mut panic_guard = WorkerPanicGuard {
                graph: worker_target.handle(&service),
                panic_telemetry,
                success: false,
            };

            struct InitialLoadingGuard {
                published: Arc<AtomicU64>,
                is_initial: bool,
                success: bool,
            }
            impl Drop for InitialLoadingGuard {
                fn drop(&mut self) {
                    if self.is_initial && !self.success {
                        let current_word = self.published.load(Ordering::Acquire);
                        let current = PublishedReadiness::unpack(current_word);
                        if current.status == SyncStatus::Loading {
                            let uninit_word = PublishedReadiness::pack(
                                SyncStatus::Uninitialized,
                                current.seq.wrapping_add(1),
                                current.deadline_millis,
                            );
                            let _ = self.published.compare_exchange(
                                current_word,
                                uninit_word,
                                Ordering::AcqRel,
                                Ordering::Acquire,
                            );
                        }
                    }
                }
            }

            let mut initial_guard = InitialLoadingGuard {
                published: published_atomic.clone(),
                is_initial,
                success: false,
            };

            lifecycle.check_worker_hook();
            job.import.observe(ImportObservation::begin_prepare);

            // 1. Off-lock JSON parsing with a streaming deserializer (see
            // `parse_import_body`), reading the body in place. The body is
            // released before candidate building, so peak memory does not
            // hold it alongside the parsed request and the candidate graph.
            let req: ImportRequest = {
                let parsed = crate::api::parse_import_body(&raw_bytes);
                drop(raw_bytes);
                parsed.map_err(|message| match message {
                    Some(message) => FeederError::UnprocessableJson(message),
                    None => FeederError::MalformedJson,
                })?
            };

            if *req.instance_id != *instance_id {
                return Err(FeederError::StaleInstanceId(format!(
                    "request instance_id does not match the server's instance_id '{instance_id}'"
                )));
            }

            if req.graph_id != *expected_graph_id {
                return Err(FeederError::InvalidGraphId(if is_default {
                    format!("unsupported graph_id; only '{DEFAULT_GRAPH_ID}' is supported")
                } else {
                    "graph_id must equal the graph in the path".to_owned()
                }));
            }

            check_source_position("source_position", &req.source_position)?;

            // 2. Off-lock candidate building
            let engine_config = engine_from_label(engine);
            let candidate = build_import_candidate(
                req.nodes,
                req.edges,
                engine_config,
                limits,
                topology_lifecycle,
                inspection,
            )?;
            // The new graph's bytes are reserved before it replaces the
            // current one, whose bytes stay counted until then (ADR 0020
            // decision 5). A refusal changes nothing. Held until the
            // publication has settled the graph's new size.
            let handle = worker_target.handle(&service);
            let _reservation = crate::residency::reserve(
                &service,
                handle.tenant(),
                Some(handle.id()),
                candidate.allocated_bytes(),
            )
            .map_err(FeederError::Memory)?;

            job.import.observe(ImportObservation::begin_publish);
            let timer = LockTimer::new(clock.as_ref(), lifecycle);
            let published = graph_job.write_fenced(&timer, |state| {
                state.validate_session_and_lease(&req.feeder_session_id, req.feeder_epoch)?;

                match req.mode {
                    ImportMode::CreateOnly => {
                        if state.sync.generation() != 0 {
                            return Err(FeederError::GraphAlreadyInitialized);
                        }
                    }
                    ImportMode::Replace => {
                        if state.sync.generation() == 0 {
                            return Err(FeederError::PreconditionFailed(
                                "replacement requires an initialized graph (generation > 0)".into(),
                            ));
                        }
                        let Some(ref expected_etag) = if_match else {
                            return Err(FeederError::PreconditionFailed(
                                "If-Match header is mandatory when mode is replace".into(),
                            ));
                        };
                        validate_replacement_precondition(state, expected_etag)?;
                    }
                }

                // 4. ATOMIC PUBLICATION (under the job's failure mark)
                let before = state.sync_point();
                // Advances the generation (refused, with nothing changed, when
                // exhausted) and resets the version, sequence, window and
                // expiry fence; the status becomes `catching_up`.
                state
                    .sync
                    .begin_generation(req.source_id, req.source_epoch, req.source_position.clone())
                    .map_err(|_| FeederError::GenerationExhausted)?;
                // The replaced graph is destroyed after the lock is released
                // (one free per adjacency and incident list), not in the
                // critical section; queued requests already see the new
                // generation.
                let replaced = std::mem::replace(&mut state.graph, candidate);
                // Starts this generation's catch-up interval, superseding any
                // unfinished one of the replaced generation.
                let kind = match req.mode {
                    ImportMode::CreateOnly => CatchupKind::Initial,
                    ImportMode::Replace => CatchupKind::Replacement,
                };
                state.catchup = CatchupInterval::start(gauges, kind);
                state.completed_catchup = None;
                state.restored = None;

                initial_guard.success = true;
                panic_guard.success = true;
                job.import.observe(ImportObservation::published);
                let word = state.current_readiness_word();
                if is_default {
                    published_atomic.store(word, Ordering::Release);
                }

                let node_count = state.graph.node_count();
                let edge_count = state.graph.edge_count();
                if let Some(telemetry) = gauges {
                    telemetry.publish_graph_counts(&state.graph);
                    telemetry.mark_applied();
                }
                tracing::info!(
                    mode = match req.mode {
                        ImportMode::CreateOnly => "create_only",
                        ImportMode::Replace => "replace",
                    },
                    from_generation = before.generation,
                    generation = state.sync.generation(),
                    node_count,
                    edge_count,
                    source_id = %crate::logging::sanitize(state.sync.source_id().unwrap_or("")),
                    source_position = %crate::logging::sanitize(&req.source_position),
                    "graph published by import"
                );
                before.log_transition(
                    state.sync_point(),
                    "import_publish",
                    Some(&req.source_position),
                );

                let response = ImportResponse {
                    result: FeederResult::Published,
                    instance_id: req.instance_id,
                    graph_id: req.graph_id,
                    generation: state.sync.generation(),
                    state_version: "0".to_string(),
                    node_count,
                    edge_count,
                    lifecycle: state.graph.lifecycle_counts(),
                    source_position: req.source_position,
                    status: SyncStatus::CatchingUp,
                };
                Ok((response, replaced))
            });
            let (response, replaced) = match published {
                Ok(published) => published?,
                Err(FencedError::Refused(refusal)) => {
                    return Err(FeederError::Cluster(fenced_refusal(refusal)));
                }
                // Published (or refused by its own checks) without a
                // confirmed lease: the outcome is unknown.
                Err(FencedError::Unconfirmed(published)) => {
                    drop(published);
                    return Err(FeederError::Cluster(ClusterRefusal::CommitUnconfirmed));
                }
                Err(_) => {
                    if let Some(telemetry) = telemetry {
                        telemetry.reject(Rejection::Unavailable);
                    }
                    return Err(FeederError::Unavailable);
                }
            };
            lifecycle.check_worker_post_lock_hook();
            // Still inside the worker: job accounting and drain include it.
            drop(replaced);
            Ok(response)
        });
        let pending = PendingOutcome::arm(self.telemetry_for(JobEffect::MayChangeState));
        let joined = handle.await;
        pending.disarm();
        self.wake_evictor();
        joined.map_err(|error| {
            tracing::error!(panicked = error.is_panic(), "import worker thread failed");
            target.handle(self).fail();
            FeederError::Unavailable
        })?
    }

    /// Executes a request on a blocking worker, preserving batch isolation.
    ///
    /// Admission is nonblocking: rejected work never enters Tokio's blocking
    /// queue. Moving the permit into the closure bounds queued plus running
    /// jobs even if the caller drops its future. The graph lock is acquired
    /// only inside that closure, keeping traversal and lock contention off
    /// async executor threads: shared when every operation is a query,
    /// exclusive otherwise. One guard spans the entire batch, so no other
    /// request can observe its intermediate states. Per-operation errors do not roll
    /// back earlier updates. A panic permanently marks the graph unavailable,
    /// including to queued jobs, until this service instance is replaced.
    ///
    /// On a durable graph a request containing a mutation takes the durable
    /// write path ([`Service::execute_durable`]), with its optional
    /// `Idempotency-Key`; elsewhere the key is ignored.
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the unkeyed form; handlers pass the key")
    )]
    pub(crate) async fn execute(
        &self,
        target: &Target,
        operations: Vec<Operation>,
    ) -> Result<ExecutionResult, ServiceError> {
        self.execute_keyed(target, operations, None).await
    }

    /// [`Service::execute`] with the request's `Idempotency-Key`, used only
    /// by a durable graph.
    pub(crate) async fn execute_keyed(
        &self,
        target: &Target,
        operations: Vec<Operation>,
        key: Option<String>,
    ) -> Result<ExecutionResult, ServiceError> {
        self.execute_with(target, JobKind::Batch, operations, key)
            .await
    }

    /// Executes one `/v1/operations` request; see [`Service::execute`].
    #[cfg_attr(
        not(test),
        expect(dead_code, reason = "the unkeyed form; handlers pass the key")
    )]
    pub(crate) async fn execute_operation(
        &self,
        target: &Target,
        operation: Operation,
    ) -> Result<ExecutionResult, ServiceError> {
        self.execute_operation_keyed(target, operation, None).await
    }

    /// [`Service::execute_operation`] with the request's `Idempotency-Key`,
    /// used only by a durable graph.
    pub(crate) async fn execute_operation_keyed(
        &self,
        target: &Target,
        operation: Operation,
        key: Option<String>,
    ) -> Result<ExecutionResult, ServiceError> {
        self.execute_with(target, JobKind::Operation, vec![operation], key)
            .await
    }

    async fn execute_with(
        &self,
        target: &Target,
        kind: JobKind,
        operations: Vec<Operation>,
        key: Option<String>,
    ) -> Result<ExecutionResult, ServiceError> {
        let mode = target.mode(self);
        let graph_id = target.graph_id();
        let instance_id = Arc::clone(&self.instance_id);
        let telemetry = self.telemetry.clone();
        // A request whose operations are all queries runs under the shared
        // guard; one mutation makes the whole request a writer.
        let queries: Option<Vec<Query>> = operations.iter().map(Operation::as_query).collect();
        if let Some(queries) = queries {
            return self
                .run_read_on(target, kind, true, move |state| {
                    if let Some(refused) =
                        state.refuse_unsynchronized(mode, &instance_id, queries.len())
                    {
                        return refused.with_graph_id(graph_id);
                    }
                    let outcomes = queries
                        .into_iter()
                        .map(|query| match telemetry.as_deref() {
                            None => query.evaluate(&state.graph),
                            Some(telemetry) => {
                                let op = GraphOp::of(&Operation::from(query));
                                let outcome = query.evaluate(&state.graph);
                                telemetry.count_operation(op, &outcome);
                                outcome
                            }
                        })
                        .collect();
                    let mut metadata = state.response_metadata(mode, &instance_id);
                    metadata.graph_id = graph_id;
                    ExecutionResult { outcomes, metadata }
                })
                .await;
        }
        if target.is_durable(self) {
            return self.execute_durable(target, kind, operations, key).await;
        }
        let lane = Lane::Shared;
        let ops = batch_ops(&operations);
        self.run_on_growing(
            target,
            lane,
            kind,
            JobEffect::MayChangeState,
            move |state| state.graph.growth_bound(&ops),
            move |state| {
                if let Some(refused) =
                    state.refuse_unsynchronized(mode, &instance_id, operations.len())
                {
                    return refused.with_graph_id(graph_id);
                }
                // Each operation is counted once when it returns, so a panic keeps
                // earlier counts and invents no outcome for the interrupted one.
                let outcomes = operations
                    .into_iter()
                    .map(|operation| match telemetry.as_deref() {
                        None => state.apply(operation),
                        Some(telemetry) => {
                            let op = GraphOp::of(&operation);
                            let outcome = state.apply(operation);
                            telemetry.count_operation(op, &outcome);
                            outcome
                        }
                    })
                    .collect();
                let mut metadata = state.response_metadata(mode, &instance_id);
                metadata.graph_id = graph_id;
                ExecutionResult { outcomes, metadata }
            },
        )
        .await
    }

    /// Admits a write of a created graph through its move's write gate, in
    /// cluster mode: `None` without cluster mode and for the default graph.
    ///
    /// # Errors
    ///
    /// [`ClusterRefusal::Lagging`] while the replicas lag too much;
    /// [`ClusterRefusal::Moving`] while the graph is in the write cutover
    /// of a planned move from this node.
    pub(crate) fn admit_write(
        &self,
        target: &Target,
    ) -> Result<Option<crate::migration::source::WriteTicket>, ServiceError> {
        let (Some(cluster), Target::Graph(scoped)) = (self.cluster(), target) else {
            return Ok(None);
        };
        if cluster.leading().is_lagging(scoped.handle.id()) {
            return Err(ServiceError::Cluster(ClusterRefusal::Lagging));
        }
        cluster
            .gates()
            .admit(scoped.handle.id().as_str(), cluster.now())
            .map(Some)
            .map_err(|retry_after| ServiceError::Cluster(ClusterRefusal::Moving { retry_after }))
    }

    /// The telemetry a durable write counts in: only the default graph has
    /// `gauges`.
    pub(crate) fn durable_telemetry(&self, gauges: bool) -> Option<&ServiceTelemetry> {
        self.telemetry.as_deref().filter(|_| gauges)
    }

    /// The durable write path of a request containing a mutation (ADR 0019).
    ///
    /// The batch joins a group commit
    /// ([`knotrel_runtime::Job::write_planned_fenced`]) with every write
    /// queued on the graph. A batch of `add_node`, `link` and `cut` is planned
    /// under the shared lock, its record is synced with no graph lock, and it
    /// is then applied under the exclusive lock (ADR 0049), so queries run
    /// during the sync. Any other batch is applied, staged and synced under
    /// the exclusive lock. Either way the change is visible only once it is
    /// durable, and the response follows. A retry with a committed
    /// `Idempotency-Key` answers the stored outcomes; the same key with
    /// another request answers [`ServiceError::IdempotencyKeyReused`]. A
    /// failed write or sync fails the graph under the lock and answers
    /// [`ServiceError::DurabilityFailed`]. When the log has grown past
    /// `KNOTREL_WAL_CHECKPOINT_BYTES`, an automatic checkpoint is started
    /// after the response is ready.
    async fn execute_durable(
        &self,
        target: &Target,
        kind: JobKind,
        operations: Vec<Operation>,
        key: Option<String>,
    ) -> Result<ExecutionResult, ServiceError> {
        use crate::durable::{RequestKind, encode_operations, request_digest};
        let request = match kind {
            JobKind::Operation => RequestKind::Operation,
            _ => RequestKind::Batch,
        };
        let deadline = tokio::time::Instant::now() + self.load_wait * 9 / 10;
        let encoded = encode_operations(request, &operations);
        let stamp = key.map(|key| knotrel_storage::wal::IdempotencyStamp {
            request_digest: request_digest(&encoded),
            key,
        });
        let ticket = self.admit_write(target)?;
        let (admitted, job_guard) = self.admit_on(target, Lane::Shared)?;
        let job = admitted.start().await;
        let worker_target = target.clone();
        let service = self.clone();
        let graph_id = target.graph_id();
        let instance_id = Arc::clone(&self.instance_id);
        let panic_telemetry = self.telemetry_for(JobEffect::MayChangeState);
        let clock = JobClock::submit(self.telemetry.as_ref(), kind);
        let span = tracing::Span::current();
        let handle = tokio::task::spawn_blocking(move || {
            let _span = span.enter();
            JobClock::start(clock.as_ref());
            let _job_guard = job_guard;
            // Given back when the worker ends, even without a caller: a
            // cutover waits for it (ADR 0028 decision 3).
            let _ticket = ticket;
            let job = job;
            service.make_resident(&job)?;
            let mut panic_guard = WorkerPanicGuard {
                graph: worker_target.handle(&service),
                panic_telemetry,
                success: false,
            };
            let lifecycle = &service.lifecycle;
            lifecycle.check_worker_hook();
            let timer = LockTimer::new(clock.as_ref(), lifecycle);
            let worker = service.clone();
            let gauges = worker_target.is_default();
            // Built here, so that the answer's buffer is allocated by this
            // thread and not by the writer that runs the group.
            let write = crate::plan::DurableWrite::new(
                operations,
                encoded,
                stamp,
                worker,
                gauges,
                instance_id,
            );
            let answer = job.write_planned_fenced(&timer, write);
            lifecycle.check_worker_post_lock_hook();
            panic_guard.success = true;
            match answer {
                Ok(answer) => Ok(answer),
                Err(FencedError::Refused(refusal)) => {
                    Err(ServiceError::Cluster(fenced_refusal(refusal)))
                }
                // Committed (synced) or refused by its own checks, but not
                // confirmed: the outcome is unknown, and a retry with the
                // same key on the current owner finds it (ADR 0027).
                Err(FencedError::Unconfirmed(_)) => {
                    Err(ServiceError::Cluster(ClusterRefusal::CommitUnconfirmed))
                }
                Err(FencedError::Job(knotrel_runtime::GroupWriteError::Memory(error))) => {
                    Err(service.refuse_growth(error))
                }
                Err(FencedError::Job(knotrel_runtime::GroupWriteError::Commit(error)))
                    if error.is_unconfirmed() =>
                {
                    tracing::warn!(
                        "this node lost the graph while a commit was waiting for the replicas"
                    );
                    Err(ServiceError::Cluster(ClusterRefusal::CommitUnconfirmed))
                }
                Err(FencedError::Job(knotrel_runtime::GroupWriteError::Commit(error))) => {
                    tracing::error!(%error, "durable graph failed: commit failed; serving nothing until recovered from disk");
                    Err(ServiceError::DurabilityFailed)
                }
                Err(_) => Err(service.refuse_failed()),
            }
        });
        let joined = self.join_worker_on(target, JobEffect::MayChangeState, handle);
        let answer = if self.waits_for_replicas(target) {
            // The write goes on without its caller, whose answer must say
            // that its outcome is unknown (ADR 0056 decision 2): it is given
            // before the request timeout, which cannot.
            tokio::time::timeout_at(deadline, joined)
                .await
                .unwrap_or(Err(ServiceError::Cluster(
                    ClusterRefusal::CommitUnconfirmed,
                )))?
        } else {
            joined.await?
        };
        match answer {
            DurableAnswer::Applied {
                result,
                checkpoint_due,
            } => {
                if checkpoint_due {
                    self.spawn_checkpoint(target.clone());
                }
                Ok(result.with_graph_id(graph_id))
            }
            DurableAnswer::Replayed(result) => Ok(result.with_graph_id(graph_id)),
            DurableAnswer::KeyReused => Err(ServiceError::IdempotencyKeyReused),
        }
    }

    /// Whether the writes of `target` are committed by its replicas too.
    fn waits_for_replicas(&self, target: &Target) -> bool {
        self.cluster().is_some_and(|cluster| {
            let handle = target.handle(self);
            cluster.leading().waits_for_replicas(handle.id())
        })
    }

    /// Starts an automatic checkpoint of a durable graph in the background.
    /// A refusal (another checkpoint in progress, a busy lane) or a failure
    /// is logged; the log keeps growing until the next one succeeds.
    fn spawn_checkpoint(&self, target: Target) {
        let service = self.clone();
        tokio::spawn(async move {
            let refusal = match service.checkpoint(&target).await {
                Ok(Ok(_) | Err(crate::snapshot::SnapshotRefusal::InProgress)) => return,
                Ok(Err(refusal)) => format!("{refusal:?}"),
                Err(error) => format!("{error:?}"),
            };
            tracing::warn!(refusal, "automatic checkpoint not taken");
        });
    }

    /// Takes a checkpoint of a durable graph (ADR 0019 decision 7): the
    /// position, the idempotency window and a copy of the engine are taken
    /// under the read lock (writers wait only for the copy); the image is
    /// then published off-lock, and the log segments covered by the two
    /// newest checkpoints are removed, respecting truncation holds.
    ///
    /// # Errors
    ///
    /// The outer error if the job was not admitted or the graph failed; the
    /// inner one if the graph is not durable
    /// ([`crate::snapshot::SnapshotRefusal::Disabled`]), a checkpoint of it
    /// is already in progress, or the publication failed (earlier
    /// checkpoints are kept).
    pub(crate) async fn checkpoint(
        &self,
        target: &Target,
    ) -> Result<
        Result<crate::snapshot::SnapshotCreated, crate::snapshot::SnapshotRefusal>,
        ServiceError,
    > {
        use crate::snapshot::{SnapshotCreated, SnapshotRefusal};
        let tenant = target.tenant();
        let captured = self
            .run_read_on(target, JobKind::Snapshot, false, move |state| {
                let Some(log) = state.durable.as_ref() else {
                    return Err(SnapshotRefusal::Disabled);
                };
                let Some(ticket) = log.begin_checkpoint() else {
                    return Err(SnapshotRefusal::InProgress);
                };
                let copy = crate::durable::CheckpointCopy::capture(
                    &state.graph,
                    log.graph_id(),
                    tenant.as_deref(),
                    log.position(),
                );
                Ok((ticket, copy))
            })
            .await?;
        let (ticket, copy) = match captured {
            Ok(captured) => captured,
            Err(refusal) => return Ok(Err(refusal)),
        };
        let span = tracing::Span::current();
        let published = tokio::task::spawn_blocking(move || {
            let _span = span.enter();
            let image = copy.into_image().map_err(|error| error.to_string())?;
            ticket.publish(&image).map_err(|error| error.to_string())
        })
        .await
        .map_err(|join| format!("checkpoint publication stopped unexpectedly: {join}"))
        .and_then(|published| published);
        Ok(match published {
            Ok(report) => {
                if let Some(error) = &report.retention_error {
                    tracing::warn!(%error, "log segment removal failed; segments kept until the next checkpoint");
                }
                tracing::info!(
                    position = %report.position,
                    snapshot_id = %report.published.snapshot.id,
                    size_bytes = report.published.snapshot.size_bytes,
                    removed_segments = report.removed_segments,
                    "checkpoint published"
                );
                Ok(SnapshotCreated::from(&report.published))
            }
            Err(reason) => {
                tracing::error!(
                    reason,
                    "checkpoint failed; earlier checkpoints are unchanged"
                );
                Err(SnapshotRefusal::Failed(reason))
            }
        })
    }

    /// The published sync status that overrides a graph without a generation:
    /// `loading` while the default graph restores from a snapshot. Created
    /// graphs publish no readiness word: while one restores it is registered
    /// as loading and refuses work (503).
    fn loading_override(&self, target: &Target) -> bool {
        target.is_default() && self.sync_status() == SyncStatus::Loading
    }

    /// Takes a coherent snapshot through the same bounded admission as writes,
    /// under the shared graph guard.
    pub(crate) async fn stats(&self, target: &Target) -> Result<StatsResult, ServiceError> {
        let mode = target.mode(self);
        let graph_id = target.graph_id();
        let instance_id = Arc::clone(&self.instance_id);
        let loading = self.loading_override(target);
        self.run_read_on(target, JobKind::Stats, false, move |state| {
            let mut snapshot = state.snapshot(mode, &instance_id);
            if loading && state.sync.generation() == 0 {
                snapshot.sync_status = Some(SyncStatus::Loading);
            }
            let mut metadata = state.response_metadata(mode, &instance_id);
            if loading && state.sync.generation() == 0 {
                metadata.sync_status = Some(SyncStatus::Loading);
            }
            metadata.graph_id = graph_id;
            StatsResult { snapshot, metadata }
        })
        .await
    }

    /// Takes a snapshot of the default graph (`POST /v1/snapshots`, ADR 0016).
    ///
    /// One at a time. A read job on the shared lane copies the graph and its
    /// progress under the read lock; encoding, `fsync`, rename and retention
    /// then run off-lock on a blocking thread. The graph must have a
    /// generation and not be desynchronized: in `catching_up`, `ready` and
    /// `stale` the graph is exactly the graph at its applied position. A
    /// caller that goes away does not stop a started publication; the
    /// in-progress mark is cleared when it ends.
    pub(crate) async fn create_snapshot(
        &self,
    ) -> Result<
        Result<crate::snapshot::SnapshotCreated, crate::snapshot::SnapshotRefusal>,
        ServiceError,
    > {
        self.create_snapshot_on(&Target::Default, self.snapshots.as_ref())
            .await
    }

    /// [`Self::create_snapshot`] of `target` into `dir`: the default graph's
    /// snapshot directory, or a created `external/snapshot` graph's
    /// (`POST /v1/graphs/{graph_id}/snapshots`, ADR 0022 decision 3).
    pub(crate) async fn create_snapshot_on(
        &self,
        target: &Target,
        dir: Option<&Arc<crate::snapshot::SnapshotDir>>,
    ) -> Result<
        Result<crate::snapshot::SnapshotCreated, crate::snapshot::SnapshotRefusal>,
        ServiceError,
    > {
        use crate::metrics::{SnapshotOperation, SnapshotOutcome};
        use crate::snapshot::{GraphCopy, SnapshotCreated, SnapshotRefusal};
        if target.is_durable(self) {
            // A durable graph's snapshot is a checkpoint (ADR 0019).
            return self.checkpoint(target).await;
        }
        let Some(dir) = dir else {
            return Ok(Err(SnapshotRefusal::Disabled));
        };
        let Some(in_progress) = dir.try_begin() else {
            return Ok(Err(SnapshotRefusal::InProgress));
        };
        let copy = self
            .run_read_on(target, JobKind::Snapshot, false, |state| {
                if state.sync.generation() == 0 {
                    Err(SnapshotRefusal::Uninitialized)
                } else if state.effective_sync_status() == SyncStatus::Desynchronized {
                    Err(SnapshotRefusal::Desynchronized)
                } else {
                    Ok(GraphCopy::capture(&state.graph, &state.sync))
                }
            })
            .await?;
        let copy = match copy {
            Ok(copy) => copy,
            Err(refusal) => return Ok(Err(refusal)),
        };
        let span = tracing::Span::current();
        let published = tokio::task::spawn_blocking(move || {
            let _span = span.enter();
            // The mark is held until the publication ends, even if the
            // caller has gone.
            in_progress.dir().publish(copy)
        })
        .await
        // A panicking publication is a failed one: earlier snapshots are
        // unchanged and the graph was never touched.
        .map_err(|join| format!("snapshot publication stopped unexpectedly: {join}"))
        .and_then(|published| published.map_err(|error| error.to_string()));
        let telemetry = self.telemetry.as_deref();
        let result = match published {
            Ok(report) => {
                if let Some(error) = &report.prune_error {
                    tracing::warn!(%error, snapshot_id = %report.snapshot.id, "snapshot retention failed; older snapshots kept until the next publication");
                }
                tracing::info!(
                    snapshot_id = %report.snapshot.id,
                    size_bytes = report.snapshot.size_bytes,
                    generation = report.snapshot.header.progress.generation,
                    pruned = report.pruned,
                    "snapshot published"
                );
                if let Some(telemetry) = telemetry {
                    telemetry.snapshot(
                        SnapshotOperation::Create,
                        SnapshotOutcome::Success,
                        report.snapshot.size_bytes,
                    );
                }
                Ok(SnapshotCreated::from(&report))
            }
            Err(reason) => {
                tracing::error!(reason, "snapshot failed; earlier snapshots are unchanged");
                Err(SnapshotRefusal::Failed(reason))
            }
        };
        if result.is_err()
            && let Some(telemetry) = telemetry
        {
            telemetry.snapshot(SnapshotOperation::Create, SnapshotOutcome::Failure, 0);
        }
        Ok(result)
    }

    /// Whether the inspection routes are enabled.
    pub(crate) fn inspection(&self) -> bool {
        self.info.inspection
    }

    /// Runs one read-only inspection job under the shared graph lock, with
    /// the same admission, worker and failure handling as [`Self::stats`].
    /// The version metadata is captured under the same lock acquisition.
    pub(crate) async fn inspect<T: Send + 'static>(
        &self,
        target: &Target,
        read: impl FnOnce(&ServiceGraph) -> Result<T, crate::graph::InspectError> + Send + 'static,
    ) -> Result<(Result<T, crate::graph::InspectError>, ResponseMetadata), ServiceError> {
        let mode = target.mode(self);
        let graph_id = target.graph_id();
        let instance_id = Arc::clone(&self.instance_id);
        let loading = self.loading_override(target);
        self.run_read_on(target, JobKind::Inspect, false, move |state| {
            let result = read(&state.graph);
            let mut metadata = state.response_metadata(mode, &instance_id);
            if loading && state.sync.generation() == 0 {
                metadata.sync_status = Some(SyncStatus::Loading);
            }
            metadata.graph_id = graph_id;
            (result, metadata)
        })
        .await
    }

    /// Runs one feeder job (events, gap or barrier) on the feeder data lane.
    ///
    /// Every feeder job runs as a writer, so a panic fails the graph before
    /// the lock is released; `mutate` says whether it can change the graph
    /// and therefore republishes the graph counts.
    async fn execute_feeder_worker<T, F>(
        &self,
        target: &Target,
        worker_name: &'static str,
        kind: JobKind,
        mutate: bool,
        growth: impl FnOnce(&GraphState) -> Growth + Send + 'static,
        op: F,
    ) -> Result<T, FeederError>
    where
        T: Send + 'static,
        F: FnOnce(&mut GraphState, ServerMode, &str) -> Result<T, FeederError> + Send + 'static,
    {
        let mode = target.mode(self);

        if target.handle(self).is_failed() {
            self.count_rejection(Rejection::Unavailable);
            return Err(FeederError::Unavailable);
        }

        // Events and gaps are refused during a planned move's cutover
        // (ADR 0028 decision 3); a barrier changes no data.
        let ticket = if mutate {
            self.admit_write(target)
                .map_err(|error| FeederError::from_service(error, Lane::FeederData))?
        } else {
            None
        };
        // Counted as `busy` (or `tenant_quota`) by `admit_on`; answered 503
        // `busy`.
        let (admitted, job_guard) = self
            .admit_on(target, Lane::FeederData)
            .map_err(|error| FeederError::from_service(error, Lane::FeederData))?;
        let job = admitted.start().await;
        let worker_target = target.clone();
        // One shared handle gives the worker every field it needs with a
        // single reference-count increment.
        let service = self.clone();
        let panic_telemetry = self.telemetry_for(JobEffect::MayChangeState);
        let clock = JobClock::submit(self.telemetry.as_ref(), kind);
        // The worker logs inside the submitting request's span (M6.3).
        let span = tracing::Span::current();

        let handle = tokio::task::spawn_blocking(move || {
            let _span = span.enter();
            JobClock::start(clock.as_ref());
            let _job_guard = job_guard;
            // Given back when the worker ends: a cutover waits for it.
            let _ticket = ticket;
            // Holds the lane permit until the worker ends.
            let job = job;
            service
                .make_resident(&job)
                .map_err(|error| FeederError::from_service(error, Lane::FeederData))?;
            let mut panic_guard = WorkerPanicGuard {
                graph: worker_target.handle(&service),
                panic_telemetry,
                success: false,
            };
            let lifecycle = &service.lifecycle;
            let telemetry = &service.telemetry;
            let is_default = worker_target.is_default();
            lifecycle.check_worker_hook();
            // Declared before the lock, so it observes after the lock is
            // released, also when unwinding.
            let mut catchup = CatchupRecorder::new(telemetry.clone());
            let timer = LockTimer::new(clock.as_ref(), lifecycle);
            let outcome = job.write_reserving_fenced(&timer, growth, |state| {
                let before = state.sync_point();
                let result = op(state, mode, &service.instance_id);
                before.log_transition(
                    state.sync_point(),
                    worker_name,
                    state.sync.source_position(),
                );
                catchup.record(state.completed_catchup.take());
                if let Err(error) = &result {
                    count_feeder_rejection(telemetry.as_deref(), error);
                }
                let word = state.current_readiness_word();
                if is_default {
                    service.published_readiness.store(word, Ordering::Release);
                }
                if mutate {
                    // Also after a partial failure: its applied prefix is live.
                    publish_graph_counts(telemetry.as_deref().filter(|_| is_default), state);
                }
                result
            });
            let result = match outcome {
                Ok(result) => result,
                Err(FencedError::Refused(refusal)) => {
                    return Err(FeederError::Cluster(fenced_refusal(refusal)));
                }
                Err(FencedError::Unconfirmed(_)) => {
                    return Err(FeederError::Cluster(ClusterRefusal::CommitUnconfirmed));
                }
                Err(FencedError::Job(knotrel_runtime::WriteError::Memory(error))) => {
                    return Err(FeederError::from_service(
                        service.refuse_growth(error),
                        Lane::FeederData,
                    ));
                }
                Err(_) => {
                    if let Some(telemetry) = telemetry {
                        telemetry.reject(Rejection::Unavailable);
                    }
                    return Err(FeederError::Unavailable);
                }
            };
            lifecycle.check_worker_post_lock_hook();
            panic_guard.success = true;
            result
        });
        let pending = PendingOutcome::arm(self.telemetry_for(JobEffect::MayChangeState));
        let joined = handle.await;
        pending.disarm();
        joined.map_err(|error| {
            tracing::error!(
                panicked = error.is_panic(),
                "{worker_name} worker thread failed"
            );
            target.handle(self).fail();
            FeederError::Unavailable
        })?
    }

    /// Applies an ordered stream of feeder events under the graph mutex.
    pub(crate) async fn apply_events(
        &self,
        target: &Target,
        req: FeederEventsRequest,
    ) -> Result<FeederEventsResult, FeederError> {
        let telemetry = self.telemetry.clone();
        self.execute_feeder_worker(
            target,
            "events",
            JobKind::FeederEvents,
            true,
            {
                let ops = event_ops(&req.events);
                let events = EventsFootprint::of(&req.events);
                move |state: &GraphState| state.events_growth(&ops, &events)
            },
            move |state, mode, inst| state.apply_events(req, mode, inst, telemetry.as_deref()),
        )
        .await
    }

    /// Acknowledges an unrecoverable source gap, moving server to Desynchronized under mutex.
    pub(crate) async fn declare_gap(
        &self,
        target: &Target,
        req: GapRequest,
    ) -> Result<(GapResponse, ResponseMetadata), FeederError> {
        let telemetry = self.telemetry.clone();
        self.execute_feeder_worker(
            target,
            "gap",
            JobKind::FeederGap,
            true,
            |_| Growth::NONE,
            move |state, mode, inst| state.declare_gap(req, mode, inst, telemetry.as_deref()),
        )
        .await
    }

    /// Verifies a synchronization barrier under the graph mutex.
    pub(crate) async fn declare_barrier(
        &self,
        target: &Target,
        req: BarrierRequest,
    ) -> Result<(BarrierResponse, ResponseMetadata), FeederError> {
        self.execute_feeder_worker(
            target,
            "barrier",
            JobKind::FeederBarrier,
            false,
            |_| Growth::NONE,
            move |state, mode, inst| state.declare_barrier(req, mode, inst),
        )
        .await
    }

    /// Transitions sync_status from Ready to Stale if and only if the exact observed
    /// publication has not been superseded by a newer publication.
    pub(crate) fn try_mark_stale_from_expired_lease(&self, observed_word: u64) -> bool {
        let observed = PublishedReadiness::unpack(observed_word);
        if observed.status != SyncStatus::Ready {
            return false;
        }
        let stale_word =
            PublishedReadiness::pack(SyncStatus::Stale, observed.seq, observed.deadline_millis);
        let marked = self
            .published_readiness
            .compare_exchange(
                observed_word,
                stale_word,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok();
        if marked {
            tracing::warn!(
                from = SyncStatus::Ready.as_str(),
                to = SyncStatus::Stale.as_str(),
                "feeder lease expired; readiness is stale"
            );
        }
        marked
    }

    /// Permits of `lane` currently held and the lane's permit limit, as
    /// `(held, capacity)`.
    ///
    /// One atomic load, no lock: callable from a scrape at any time. Held
    /// permits are never more than the limit, because no permit is ever
    /// added to or forgotten from a lane; `held == capacity` exactly when the
    /// next admission on the lane would be refused (or an import permit
    /// acquisition, for [`Lane::Import`]). A held permit belongs to a job
    /// admitted on the lane and not yet finished by its worker, or for the
    /// import lane to an import from permit acquisition (before body
    /// receipt) to its end.
    pub(crate) fn lane_occupancy(&self, lane: Lane) -> (usize, usize) {
        match lane.runtime_lane() {
            Some(lane) => self.graph.lane_occupancy(lane),
            None => self.runtime.import_occupancy(),
        }
    }

    /// Admits one job on `lane` of `target`: refuses it when the graph is
    /// unavailable or every permit of that lane is taken. Each lane has its
    /// own permits, so a full lane never refuses work of another lane. The
    /// admitted job owns its permit and moves into the worker; the permit
    /// returns when the worker ends, whatever the outcome (success, error,
    /// panic, a caller that disconnected or timed out).
    ///
    /// The default graph goes through the runtime's admission like any
    /// other graph; it is never loading or deleting, and those refusals are
    /// answered `unavailable` should they occur.
    ///
    /// A created graph's job also takes one of its tenant's pending-job
    /// slots: a tenant at its quota is refused with
    /// [`ServiceError::TenantQuota`] and counted as the `tenant_quota`
    /// rejection, which carries no graph or tenant label. A created graph
    /// that started deleting after its lookup answers
    /// [`ServiceError::GraphGone`], which is not a rejection (the graph is
    /// simply no longer there).
    fn admit_on(
        &self,
        target: &Target,
        lane: Lane,
    ) -> Result<(Admitted<GraphState>, crate::lifecycle::JobGuard), ServiceError> {
        let runtime_lane = lane
            .runtime_lane()
            .expect("imports take the import permit, not a lane");
        let admitted = target
            .handle(self)
            .admit(runtime_lane)
            .map_err(|error| match error {
                AdmitError::Busy(_) => {
                    tracing::warn!(
                        lane = lane.label(),
                        "request capacity exhausted; rejecting with 503 busy"
                    );
                    self.count_rejection(Rejection::busy(lane));
                    ServiceError::Busy
                }
                // The local default tenant's default graph has no quota, so
                // only created graphs reach this.
                AdmitError::TenantQuota => {
                    tracing::warn!(lane = lane.label(), "tenant quota reached; 503 busy");
                    self.count_rejection(Rejection::TenantQuota);
                    ServiceError::TenantQuota
                }
                // A created `external/snapshot` graph is loading while it is
                // restored at startup: refused for now (503 `unavailable`),
                // not failed. The default graph is never loading or deleting.
                AdmitError::Loading => {
                    self.count_rejection(Rejection::Unavailable);
                    ServiceError::Loading
                }
                AdmitError::Deleting if !target.is_default() => ServiceError::GraphGone,
                AdmitError::Fenced(refusal) => {
                    self.count_rejection(Rejection::Unavailable);
                    ServiceError::Cluster(fenced_refusal(refusal))
                }
                _ => {
                    self.count_rejection(Rejection::Unavailable);
                    ServiceError::Unavailable
                }
            })?;
        Ok((admitted, self.lifecycle.track_job()))
    }

    /// Waits for a slot of the graph's B2 query limiter, recording the wait
    /// and the number of waiting requests when metrics are enabled. The
    /// waiting count is decremented also when the caller's future is dropped
    /// mid-wait.
    async fn wait_query_limiter(&self, admitted: &mut Admitted<GraphState>) {
        let waiting = crate::metrics::LimiterWait::begin(self.telemetry.as_ref());
        admitted.acquire_query_slot().await;
        waiting.finish();
    }

    /// Awaits a graph worker of a job on `target`. A worker that panicked or
    /// was aborted marks that graph unavailable; its error is never logged,
    /// because a panic message may embed request data.
    async fn join_worker_on<R>(
        &self,
        target: &Target,
        effect: JobEffect,
        handle: tokio::task::JoinHandle<Result<R, ServiceError>>,
    ) -> Result<R, ServiceError> {
        let pending = PendingOutcome::arm(self.telemetry_for(effect));
        let joined = handle.await;
        pending.disarm();
        joined.map_err(|error| {
            tracing::error!(panicked = error.is_panic(), "graph worker thread failed");
            target.handle(self).fail();
            ServiceError::Unavailable
        })?
    }

    /// Makes the graph of `job` resident before its work runs (ADR 0020
    /// decisions 4 and 7): returns at once for a resident graph; loads an
    /// unloaded `bounded` graph, sharing one load with every job waiting
    /// for it, until the request timeout from now. A load outlives a
    /// caller that timed out: it finishes for the jobs still waiting.
    /// Without a loader (no memory budget or no data directory) every
    /// graph is resident and this does nothing.
    ///
    /// Work outside the service job paths (restore, replace) takes a job
    /// with `block_on(handle.admit(lane)?.start())` and calls this on it:
    /// the job's pin keeps the graph resident until it is dropped, which a
    /// bare `GraphHandle` does not.
    pub(crate) fn make_resident(
        &self,
        job: &knotrel_runtime::Job<GraphState>,
    ) -> Result<(), ServiceError> {
        if self.loader.is_none() {
            return Ok(());
        }
        let deadline = Instant::now() + self.load_wait;
        job.ensure_resident(deadline)
            .map_err(|error| self.refuse_residency(&error))
    }

    /// The answer to a job whose graph could not be made resident.
    fn refuse_residency(&self, error: &knotrel_runtime::ResidencyError) -> ServiceError {
        use knotrel_runtime::ResidencyError;
        if let Some(refusal) = crate::residency::residency_refusal(error) {
            self.count_memory_refusal(refusal);
            tracing::warn!(
                code = refusal.code().as_str(),
                "graph load refused for memory"
            );
            return ServiceError::Memory(refusal);
        }
        match error {
            ResidencyError::LoadFailed(_) => ServiceError::GraphLoadFailed,
            ResidencyError::Deleted => ServiceError::GraphGone,
            _ => self.refuse_failed(),
        }
    }

    /// Answers a job that found the graph failed when it took the lock.
    fn refuse_failed(&self) -> ServiceError {
        tracing::warn!("graph worker state marked as failed; rejecting work");
        if let Some(telemetry) = self.telemetry.as_deref() {
            telemetry.reject(Rejection::Unavailable);
        }
        ServiceError::Unavailable
    }

    // One admission/cancellation/poisoning policy for reads and writes. The
    // admitted job stays with the blocking closure even if its caller is gone.

    /// [`Service::run_in`] on the shared lane (tests).
    #[cfg(test)]
    async fn run<R: Send + 'static>(
        &self,
        kind: JobKind,
        effect: JobEffect,
        work: impl FnOnce(&mut GraphState) -> R + Send + 'static,
    ) -> Result<R, ServiceError> {
        self.run_in(Lane::Shared, kind, effect, work).await
    }

    /// Exclusive path of every state-changing job on the default graph, with
    /// admission on `lane`.
    ///
    /// The runtime's job marks the graph failed before running `work` and
    /// clears the mark only when `work` returns, under the lock, so jobs
    /// queued behind a panicking worker never see the state it left.
    #[cfg(test)]
    async fn run_in<R: Send + 'static>(
        &self,
        lane: Lane,
        kind: JobKind,
        effect: JobEffect,
        work: impl FnOnce(&mut GraphState) -> R + Send + 'static,
    ) -> Result<R, ServiceError> {
        self.run_on(&Target::Default, lane, kind, effect, work)
            .await
    }

    /// The exclusive path of a state-changing job on `target`, with admission
    /// on `lane` (see [`Service::admit_on`]). Only the default graph publishes its
    /// node and edge counts.
    async fn run_on<R: Send + 'static>(
        &self,
        target: &Target,
        lane: Lane,
        kind: JobKind,
        effect: JobEffect,
        work: impl FnOnce(&mut GraphState) -> R + Send + 'static,
    ) -> Result<R, ServiceError> {
        self.run_on_growing(target, lane, kind, effect, |_| Growth::NONE, work)
            .await
    }

    /// [`Service::run_on`] for a batch that can grow the graph: `growth`
    /// runs under the lock on the unchanged state and bounds the batch's
    /// growth, which is reserved over the graph, tenant and global budgets
    /// before `work` (ADR 0023 decision 2). A refused reservation answers
    /// [`ServiceError::Memory`] and `work` does not run. Without a memory
    /// budget it is [`Service::run_on`].
    async fn run_on_growing<R: Send + 'static>(
        &self,
        target: &Target,
        lane: Lane,
        kind: JobKind,
        effect: JobEffect,
        growth: impl FnOnce(&GraphState) -> Growth + Send + 'static,
        work: impl FnOnce(&mut GraphState) -> R + Send + 'static,
    ) -> Result<R, ServiceError> {
        let (admitted, job_guard) = self.admit_on(target, lane)?;
        let job = admitted.start().await;
        let worker_target = target.clone();
        // One shared handle gives the worker the graph, lifecycle and
        // telemetry with a single reference-count increment.
        let service = self.clone();
        let panic_telemetry = self.telemetry_for(effect);
        let clock = JobClock::submit(self.telemetry.as_ref(), kind);
        // The worker logs inside the submitting request's span (M6.3).
        let span = tracing::Span::current();
        let handle = tokio::task::spawn_blocking(move || {
            let _span = span.enter();
            JobClock::start(clock.as_ref());
            let _job_guard = job_guard;
            // Holds the lane permit until the worker ends.
            let job = job;
            service.make_resident(&job)?;
            let mut panic_guard = WorkerPanicGuard {
                graph: worker_target.handle(&service),
                panic_telemetry,
                success: false,
            };
            let lifecycle = &service.lifecycle;
            let telemetry = service
                .telemetry
                .as_deref()
                .filter(|_| worker_target.is_default());
            lifecycle.check_worker_hook();
            let timer = LockTimer::new(clock.as_ref(), lifecycle);
            let result = job
                .write_reserving_fenced(&timer, growth, |graph| {
                    let before = graph.sync_point();
                    let result = work(graph);
                    if effect == JobEffect::MayChangeState {
                        before.log_transition(
                            graph.sync_point(),
                            kind.label(),
                            graph.sync.source_position(),
                        );
                        publish_graph_counts(telemetry, graph);
                    }
                    result
                })
                .map_err(|error| match error {
                    FencedError::Refused(refusal) => ServiceError::Cluster(fenced_refusal(refusal)),
                    FencedError::Unconfirmed(_) if effect == JobEffect::ReadOnly => {
                        ServiceError::Cluster(ClusterRefusal::OwnerUnavailable)
                    }
                    FencedError::Unconfirmed(_) => {
                        ServiceError::Cluster(ClusterRefusal::CommitUnconfirmed)
                    }
                    FencedError::Job(knotrel_runtime::WriteError::Memory(error)) => {
                        service.refuse_growth(error)
                    }
                    FencedError::Job(_) => service.refuse_failed(),
                    // A future refusal kind: its outcome is not known here.
                    _ => ServiceError::Cluster(ClusterRefusal::CommitUnconfirmed),
                })?;
            lifecycle.check_worker_post_lock_hook();
            panic_guard.success = true;
            Ok(result)
        });
        self.join_worker_on(target, effect, handle).await
    }

    /// Shared path for read-only jobs (all-query requests and stats).
    ///
    /// Admission, accounting and cancellation are those of [`Service::run_on`].
    /// Readers cannot write the runtime's failure mark under the shared
    /// lock; a reader that unwinds marks the graph failed *before* the
    /// shared guard is released instead, so every job that acquires the lock
    /// afterwards, queued or newly admitted, is refused. Readers already
    /// holding the shared guard finish normally; a reader cannot have changed
    /// the state they observe.
    #[cfg(test)]
    async fn run_read<R: Send + 'static>(
        &self,
        kind: JobKind,
        work: impl FnOnce(&GraphState) -> R + Send + 'static,
    ) -> Result<R, ServiceError> {
        self.run_read_in(kind, false, work).await
    }

    /// [`Service::run_read`] for all-query requests, through the B2 limiter
    /// when it is configured (tests).
    #[cfg(test)]
    async fn run_read_limited<R: Send + 'static>(
        &self,
        kind: JobKind,
        work: impl FnOnce(&GraphState) -> R + Send + 'static,
    ) -> Result<R, ServiceError> {
        self.run_read_in(kind, true, work).await
    }

    #[cfg(test)]
    async fn run_read_in<R: Send + 'static>(
        &self,
        kind: JobKind,
        limited: bool,
        work: impl FnOnce(&GraphState) -> R + Send + 'static,
    ) -> Result<R, ServiceError> {
        self.run_read_on(&Target::Default, kind, limited, work)
            .await
    }

    /// Runs `work` on a read worker for `target`'s state.
    ///
    /// With `limited` (all-query requests) and the B2 limiter configured,
    /// the admitted request awaits a limiter slot before its worker starts
    /// (asynchronously, holding no worker thread and no lock), and the worker
    /// keeps that slot until it ends, whatever the outcome. A caller that
    /// times out or disconnects while waiting has run nothing, and both
    /// permits are released.
    async fn run_read_on<R: Send + 'static>(
        &self,
        target: &Target,
        kind: JobKind,
        limited: bool,
        work: impl FnOnce(&GraphState) -> R + Send + 'static,
    ) -> Result<R, ServiceError> {
        let (mut admitted, job_guard) = self.admit_on(target, Lane::Shared)?;
        if limited && admitted.has_query_limiter() {
            self.wait_query_limiter(&mut admitted).await;
        }
        let job = admitted.start().await;
        let service = self.clone();
        let worker_target = target.clone();
        let clock = JobClock::submit(self.telemetry.as_ref(), kind);
        let span = tracing::Span::current();
        let handle = tokio::task::spawn_blocking(move || {
            let _span = span.enter();
            JobClock::start(clock.as_ref());
            let _job_guard = job_guard;
            // Holds the lane permit and the limiter slot until the worker ends.
            let job = job;
            service.make_resident(&job)?;
            let mut panic_guard = WorkerPanicGuard {
                graph: worker_target.handle(&service),
                panic_telemetry: None,
                success: false,
            };
            let lifecycle = &service.lifecycle;
            lifecycle.check_worker_hook();
            let timer = LockTimer::new(clock.as_ref(), lifecycle);
            let result = job.read_fenced(&timer, work).map_err(|error| match error {
                // Not served: the value may come from a superseded owner.
                FencedError::Job(GraphUnavailable) => service.refuse_failed(),
                FencedError::Refused(refusal) => ServiceError::Cluster(fenced_refusal(refusal)),
                _ => ServiceError::Cluster(ClusterRefusal::OwnerUnavailable),
            })?;
            lifecycle.check_worker_post_lock_hook();
            panic_guard.success = true;
            Ok(result)
        });
        self.join_worker_on(target, JobEffect::ReadOnly, handle)
            .await
    }
}

/// Test access to the default graph's admission semaphores, which the
/// runtime owns (unsupported `test-support` API of knotrel-runtime).
#[cfg(test)]
impl ServiceInner {
    fn permits(&self) -> &Arc<tokio::sync::Semaphore> {
        self.graph
            .lane_semaphore_for_test(knotrel_runtime::Lane::Shared)
    }

    fn feeder_permits(&self) -> &Arc<tokio::sync::Semaphore> {
        self.graph
            .lane_semaphore_for_test(knotrel_runtime::Lane::FeederData)
    }

    fn feeder_control_permits(&self) -> &Arc<tokio::sync::Semaphore> {
        self.graph
            .lane_semaphore_for_test(knotrel_runtime::Lane::FeederControl)
    }

    fn query_limiter(&self) -> Option<&Arc<tokio::sync::Semaphore>> {
        self.graph.query_limiter_for_test()
    }

    /// Available import permits (the runtime's process-wide permit).
    fn import_permits(&self) -> ImportPermitsProbe<'_> {
        ImportPermitsProbe(&self.runtime)
    }
}

/// Reports the runtime's free import permits like a semaphore would.
#[cfg(test)]
struct ImportPermitsProbe<'a>(&'a Runtime<GraphState>);

#[cfg(test)]
impl ImportPermitsProbe<'_> {
    fn available_permits(&self) -> usize {
        let (held, capacity) = self.0.import_occupancy();
        capacity - held
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::WireNode;
    use std::time::Duration;
    use tokio::sync::Semaphore;

    #[test]
    fn residency_errors_map_to_service_errors() {
        use knotrel_runtime::{LoadError, ResidencyError};
        let service = Service::new(ConnectivityGraph::default(), 1, Lifecycle::new());
        for (error, expected) in [
            (
                ResidencyError::Busy,
                ServiceError::Memory(crate::residency::MemoryRefusal::Busy),
            ),
            (
                ResidencyError::LoadFailed(LoadError::new("disk")),
                ServiceError::GraphLoadFailed,
            ),
            (ResidencyError::Deleted, ServiceError::GraphGone),
            (ResidencyError::Unavailable, ServiceError::Unavailable),
        ] {
            let mapped = service.refuse_residency(&error);
            assert_eq!(format!("{mapped:?}"), format!("{expected:?}"), "{error:?}");
        }
        assert_eq!(
            format!(
                "{:?}",
                FeederError::from_service(ServiceError::GraphLoadFailed, Lane::FeederData)
            ),
            format!("{:?}", FeederError::GraphLoadFailed)
        );
    }

    #[tokio::test]
    async fn a_second_snapshot_is_refused_while_one_is_in_progress() {
        use axum::response::IntoResponse;
        let dir = std::env::temp_dir().join(format!(
            "knotrel-service-snapshot-busy-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::ServerConfig::default()
            .with_mode(ServerMode::SourceManaged)
            .with_snapshot_dir(&dir)
            .unwrap();
        let service =
            Service::with_config(ConnectivityGraph::default(), 2, Lifecycle::new(), &config);
        let mark = service.snapshots.as_ref().unwrap().try_begin().unwrap();
        assert!(matches!(
            service.create_snapshot().await,
            Ok(Err(crate::snapshot::SnapshotRefusal::InProgress))
        ));
        let response = crate::api::create_snapshot(axum::extract::State(service.clone()))
            .await
            .into_response();
        assert_eq!(response.status(), axum::http::StatusCode::CONFLICT);
        let body = axum::body::to_bytes(response.into_body(), 1 << 16)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&body).contains("snapshot_in_progress"));
        drop(mark);
        // With the mark cleared, the graph's own state decides: no generation yet.
        assert!(matches!(
            service.create_snapshot().await,
            Ok(Err(crate::snapshot::SnapshotRefusal::Uninitialized))
        ));
        drop((service, config));

        std::fs::remove_dir_all(&dir).unwrap();

        // Without admission capacity the copy is refused before any job.
        // Another directory: a restore at startup may still hold the first.
        let dir = dir.with_extension("busy");
        let _ = std::fs::remove_dir_all(&dir);
        let config = crate::ServerConfig::default()
            .with_mode(ServerMode::SourceManaged)
            .with_snapshot_dir(&dir)
            .unwrap();
        let service =
            Service::with_config(ConnectivityGraph::default(), 0, Lifecycle::new(), &config);
        let response = crate::api::create_snapshot(axum::extract::State(service.clone()))
            .await
            .into_response();
        assert_eq!(
            response.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
        let body = axum::body::to_bytes(response.into_body(), 1 << 16)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&body).contains("busy"));
        drop((service, config));
        std::fs::remove_dir_all(&dir).unwrap();
    }

    fn add(node: u64) -> Operation {
        Operation::AddNode {
            node: WireNode(node),
        }
    }

    fn link(source: u64, target: u64) -> Operation {
        Operation::Link {
            source: WireNode(source),
            target: WireNode(target),
        }
    }

    #[tokio::test]
    async fn saturated_service_rejects_without_mutating() {
        let service = Service::new(ConnectivityGraph::default(), 1, Lifecycle::new());
        let permit = service.permits().clone().acquire_owned().await.unwrap();
        assert!(matches!(
            service.execute(&Target::Default, vec![add(9)]).await,
            Err(ServiceError::Busy)
        ));
        drop(permit);
        assert!(matches!(
            service
                .execute(&Target::Default, vec![add(9)])
                .await
                .unwrap()[0],
            Outcome::Changed { changed: true }
        ));
    }

    #[tokio::test]
    async fn dropped_caller_does_not_release_a_running_workers_permit() {
        let service = Service::new(ConnectivityGraph::default(), 1, Lifecycle::new());
        let graph = service.graph.clone();
        let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        // Hold the graph from a dedicated thread so the worker stays pending
        // without blocking the async test executor or depending on a large graph.
        let holder = std::thread::spawn(move || {
            let _guard = graph.raw_write();
            locked_tx.send(()).unwrap();
            let _ = release_rx.recv();
        });
        locked_rx.await.unwrap();
        let caller_service = service.clone();
        let caller =
            tokio::spawn(
                async move { caller_service.execute(&Target::Default, vec![add(7)]).await },
            );
        tokio::time::timeout(Duration::from_secs(3), async {
            while service.permits().available_permits() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        caller.abort();
        let _ = caller.await;
        assert_eq!(service.permits().available_permits(), 0);
        release_tx.send(()).unwrap();
        holder.join().unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while service.permits().available_permits() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(service.graph.raw_write().graph.connected(7, 7), Ok(true));
    }

    #[test]
    fn a_memory_refusal_reaches_the_feeder_unchanged() {
        use crate::residency::MemoryRefusal;
        for refusal in MemoryRefusal::ALL {
            assert!(matches!(
                FeederError::from_service(ServiceError::Memory(refusal), Lane::FeederData),
                FeederError::Memory(mapped) if mapped == refusal
            ));
        }
    }

    #[test]
    fn decimal_version_carries_without_wrapping_or_losing_precision() {
        for (before, after) in [
            ("9", "10"),
            ("99", "100"),
            ("9007199254740992", "9007199254740993"),
            ("18446744073709551615", "18446744073709551616"),
            (
                "9999999999999999999999999999999999999999",
                "10000000000000000000000000000000000000000",
            ),
        ] {
            let mut state = GraphState::new(
                ConnectivityGraph::default().into(),
                crate::ServerConfig::DEFAULT_DEDUP_WINDOW_SIZE,
            );
            state.sync.fields_mut_for_test().version =
                knotrel_runtime::StateVersion::parse(before).unwrap();
            state.apply(add(1));
            assert_eq!(
                state.snapshot(ServerMode::Standalone, "").state_version,
                after
            );
            state.apply(add(1));
            assert_eq!(
                state.snapshot(ServerMode::Standalone, "").state_version,
                after
            );
        }
    }

    #[tokio::test]
    async fn stats_admission_does_not_block_info_and_worker_failure_fails_closed() {
        use axum::{
            Router,
            body::{Body, to_bytes},
            http::{Request, StatusCode},
            routing::get,
        };
        use tower::ServiceExt;
        let service = Service::new(ConnectivityGraph::default(), 1, Lifecycle::new());
        let app = Router::new()
            .route("/v1/stats", get(crate::api::stats))
            .route("/v1/info", get(crate::api::info))
            .with_state(service.clone());
        let permit = service.permits().clone().acquire_owned().await.unwrap();
        let response = app
            .clone()
            .oneshot(Request::get("/v1/stats").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
        let body: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
        assert_eq!(body["code"], "busy");
        let info = app
            .clone()
            .oneshot(Request::get("/v1/info").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(info.status(), StatusCode::OK);
        drop(permit);
        assert_eq!(
            service.stats(&Target::Default).await.unwrap().state_version,
            "0"
        );
        assert!(
            service
                .run(JobKind::Operation, JobEffect::MayChangeState, |_| {
                    panic!("test worker panic");
                })
                .await
                .is_err()
        );
        let response = app
            .clone()
            .oneshot(Request::get("/v1/stats").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(
            response.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(response.headers()["cache-control"], "no-store");
        let body: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 4096).await.unwrap()).unwrap();
        assert_eq!(body["code"], "unavailable");
        let response = app
            .oneshot(Request::get("/v1/info").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(service.permits().available_permits(), 1);
        assert_eq!(service.info().engine, "compact-bfs");
    }

    #[tokio::test]
    async fn panic_during_a_lifecycle_mutation_fails_closed() {
        let graph = ServiceGraph::empty(
            EngineConfig::CompactBfs,
            knotrel_core::GraphLimits::default(),
            true,
            false,
        );
        let service = Service::new(graph, 2, Lifecycle::new());
        assert!(
            service
                .execute(&Target::Default, vec![link(1, 2), link(2, 3)])
                .await
                .is_ok()
        );
        let writer = service.clone();
        let result = writer
            .run(
                JobKind::Operation,
                JobEffect::MayChangeState,
                move |state| {
                    let outcome = state.apply(Operation::SetNodeActive {
                        node: crate::api::WireNode(2),
                        active: false,
                    });
                    assert!(matches!(outcome, Outcome::Changed { changed: true }));
                    panic!("panic after a lifecycle mutation");
                },
            )
            .await;
        assert!(matches!(result, Err(ServiceError::Unavailable)));
        assert!(service.is_unavailable());
        assert!(matches!(
            service
                .execute(
                    &Target::Default,
                    vec![Operation::RemoveNode {
                        node: crate::api::WireNode(1)
                    }]
                )
                .await,
            Err(ServiceError::Unavailable)
        ));
        assert!(matches!(
            service.stats(&Target::Default).await,
            Err(ServiceError::Unavailable)
        ));
    }

    #[tokio::test]
    async fn panicked_writer_rejects_queued_and_future_work() {
        let service = Service::new(ConnectivityGraph::default(), 2, Lifecycle::new());
        let writer = service.clone();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let job = tokio::spawn(async move {
            writer
                .run(
                    JobKind::Operation,
                    JobEffect::MayChangeState,
                    move |state| {
                        state.apply(add(1));
                        started_tx.send(()).unwrap();
                        release_rx.recv().unwrap();
                        panic!("panic after partial mutation");
                    },
                )
                .await
        });
        started_rx.await.unwrap();
        let reader = service.clone();
        let queued = tokio::spawn(async move { reader.stats(&Target::Default).await });
        tokio::time::timeout(Duration::from_secs(3), async {
            while service.permits().available_permits() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // Dropping the requester must not disable the worker's failure tracking.
        job.abort();
        let _ = job.await;
        release_tx.send(()).unwrap();
        assert!(matches!(
            queued.await.unwrap(),
            Err(ServiceError::Unavailable)
        ));
        assert!(matches!(
            service.execute(&Target::Default, vec![add(2)]).await,
            Err(ServiceError::Unavailable)
        ));
        assert!(matches!(
            service.stats(&Target::Default).await,
            Err(ServiceError::Unavailable)
        ));
        assert!(service.is_unavailable());
        assert_eq!(
            crate::lifecycle::readiness(&crate::Lifecycle::ready(), &service)
                .await
                .status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
        tokio::time::timeout(Duration::from_secs(3), async {
            while service.permits().available_permits() != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(service.graph.raw_write().graph.node_count(), 1);
        assert_eq!(service.info().engine, "compact-bfs");
    }

    #[tokio::test]
    async fn worker_panic_after_caller_cancellation_marks_ready_unavailable() {
        let lifecycle = Lifecycle::ready();
        let service = Service::new(ConnectivityGraph::default(), 1, lifecycle.clone());
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let writer = service.clone();
        let job = tokio::spawn(async move {
            writer
                .run(
                    JobKind::Operation,
                    JobEffect::MayChangeState,
                    move |state| {
                        state.apply(add(1));
                        started_tx.send(()).unwrap();
                        release_rx.recv().unwrap();
                        panic!("test worker panic after caller cancel");
                    },
                )
                .await
        });
        started_rx.await.unwrap();
        // Cancel the awaiting caller before the panic occurs.
        job.abort();
        let _ = job.await;
        // Release worker so it panics on the blocking thread.
        release_tx.send(()).unwrap();
        // Wait until worker thread completes unwind and releases job guard.
        tokio::time::timeout(Duration::from_secs(3), async {
            while lifecycle.outstanding_jobs() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        // Without submitting any further graph jobs, /ready must become 503 unavailable!
        assert!(service.is_unavailable());
        let response = crate::lifecycle::readiness(&lifecycle, &service).await;
        assert_eq!(
            response.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[cfg(feature = "test-support")]
    #[tokio::test]
    async fn post_lock_hook_panic_after_caller_cancellation_marks_service_unavailable() {
        let lifecycle = Lifecycle::ready();
        let service = Service::new(ConnectivityGraph::default(), 1, lifecycle.clone());

        // Install post-lock pause hook on the lifecycle
        let mut pause_handle = lifecycle.pause_next_worker_after_lock();

        let writer = service.clone();
        let job = tokio::spawn(async move { writer.execute(&Target::Default, vec![add(1)]).await });

        // Wait until worker finishes mutation, drops graph lock, and pauses at post-lock hook
        pause_handle.wait_started().await;

        // Cancel the awaiting caller before the panic occurs in the post-lock hook
        job.abort();
        let _ = job.await;

        // Instruct the post-lock hook to panic on the blocking thread
        pause_handle.panic_on_release();

        // Wait until worker thread completes unwind and releases job guard
        tokio::time::timeout(Duration::from_secs(3), async {
            while lifecycle.outstanding_jobs() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        // Service must be permanently marked unavailable even though caller was cancelled
        assert!(service.is_unavailable());
        let response = crate::lifecycle::readiness(&lifecycle, &service).await;
        assert_eq!(
            response.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );

        // Future requests must immediately fail closed with Unavailable
        assert!(matches!(
            service.execute(&Target::Default, vec![add(2)]).await,
            Err(ServiceError::Unavailable)
        ));
    }

    #[tokio::test]
    async fn admitted_stats_wait_for_the_entire_locked_job_and_retain_permit_on_cancel() {
        let service = Service::new(ConnectivityGraph::default(), 2, Lifecycle::new());
        let writer = service.clone();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let job = tokio::spawn(async move {
            writer
                .run(
                    JobKind::Operation,
                    JobEffect::MayChangeState,
                    move |state| {
                        state.apply(add(1));
                        started_tx.send(()).unwrap();
                        release_rx.recv().unwrap();
                        state.apply(add(2));
                    },
                )
                .await
        });
        started_rx.await.unwrap();
        let reader = service.clone();
        let read = tokio::spawn(async move { reader.stats(&Target::Default).await });
        tokio::time::timeout(Duration::from_secs(3), async {
            while service.permits().available_permits() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert!(!read.is_finished()); // The snapshot cannot observe the first change alone.
        read.abort();
        let _ = read.await;
        assert_eq!(service.permits().available_permits(), 0);
        release_tx.send(()).unwrap();
        job.await.unwrap().unwrap();
        tokio::time::timeout(Duration::from_secs(3), async {
            while service.permits().available_permits() != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let snapshot = service.stats(&Target::Default).await.unwrap();
        assert_eq!(snapshot.node_count, 2);
        assert_eq!(snapshot.state_version, "2");
    }

    #[tokio::test]
    async fn queued_job_behind_blocked_worker_preserves_accounting_on_caller_cancellation() {
        let lifecycle = Lifecycle::ready();
        let service = Service::new(ConnectivityGraph::default(), 2, lifecycle.clone());

        let (w1_started_tx, w1_started_rx) = tokio::sync::oneshot::channel();
        let (w1_release_tx, w1_release_rx) = std::sync::mpsc::channel();
        let (w2_done_tx, w2_done_rx) = std::sync::mpsc::channel();

        let s1 = service.clone();
        let job1 = tokio::spawn(async move {
            s1.run(
                JobKind::Operation,
                JobEffect::MayChangeState,
                move |state| {
                    state.apply(add(1));
                    w1_started_tx.send(()).unwrap();
                    w1_release_rx.recv().unwrap();
                },
            )
            .await
        });
        w1_started_rx.await.unwrap();
        assert_eq!(lifecycle.outstanding_jobs(), 1);

        let s2 = service.clone();
        let job2 = tokio::spawn(async move {
            s2.run(
                JobKind::Operation,
                JobEffect::MayChangeState,
                move |state| {
                    state.apply(add(2));
                    w2_done_tx.send(()).unwrap();
                },
            )
            .await
        });

        // Wait until job2 is admitted and running in spawn_blocking (accounting = 2).
        tokio::time::timeout(Duration::from_secs(3), async {
            while lifecycle.outstanding_jobs() != 2 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        // Cancel job2's awaiting async caller.
        job2.abort();
        let _ = job2.await;

        // Accounting must remain 2 while job2 is queued/blocked behind job1.
        assert_eq!(lifecycle.outstanding_jobs(), 2);

        // Release job1 so job2 can acquire the lock and finish.
        w1_release_tx.send(()).unwrap();
        job1.await.unwrap().unwrap();
        w2_done_rx.recv().unwrap();

        // Once job2 finishes, accounting must drop to 0.
        tokio::time::timeout(Duration::from_secs(3), async {
            while lifecycle.outstanding_jobs() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(lifecycle.outstanding_jobs(), 0);
    }

    #[tokio::test]
    async fn early_rejection_due_to_failed_graph_decrements_job_accounting_to_zero() {
        let lifecycle = Lifecycle::ready();
        let service = Service::new(ConnectivityGraph::default(), 1, lifecycle.clone());

        // Mark graph as failed directly.
        service.graph.set_failure_mark_for_test();

        // Submitting an operation must be rejected with Unavailable.
        let result = service.execute(&Target::Default, vec![add(1)]).await;
        assert!(matches!(result, Err(ServiceError::Unavailable)));

        // Job guard must have been dropped, returning outstanding jobs to 0.
        assert_eq!(lifecycle.outstanding_jobs(), 0);
    }

    #[tokio::test]
    async fn in_worker_unavailable_refusal_is_counted_once_at_its_boundary() {
        let lifecycle = Lifecycle::ready();
        let config = crate::ServerConfig::default().with_metrics_enabled(true);
        let service = Service::with_config(ConnectivityGraph::default(), 1, lifecycle, &config);
        let telemetry = Arc::clone(service.telemetry().unwrap());

        // Passes the entry check; the worker refuses under the graph lock.
        service.graph.set_failure_mark_for_test();
        let result = service.execute(&Target::Default, vec![add(1)]).await;
        assert!(matches!(result, Err(ServiceError::Unavailable)));
        assert_eq!(telemetry.rejected_count(Rejection::Unavailable), 1);

        // The worker published the flag, so the entry check refuses next.
        let result = service.stats(&Target::Default).await;
        assert!(matches!(result, Err(ServiceError::Unavailable)));
        assert_eq!(telemetry.rejected_count(Rejection::Unavailable), 2);
        for reason in [
            Rejection::BusyShared,
            Rejection::ImportCapacity,
            Rejection::ShuttingDown,
        ] {
            assert_eq!(telemetry.rejected_count(reason), 0);
        }
        for cause in [
            Uncertainty::RequestTimeout,
            Uncertainty::Cancelled,
            Uncertainty::WorkerPanic,
        ] {
            assert_eq!(telemetry.uncertain_count(cause), 0);
        }
    }

    #[tokio::test]
    async fn import_on_a_failed_graph_is_refused_under_the_lock_and_counted_once() {
        let config = crate::ServerConfig::default()
            .with_mode(ServerMode::SourceManaged)
            .with_metrics_enabled(true);
        let service =
            Service::with_config(ConnectivityGraph::default(), 2, Lifecycle::ready(), &config);
        let telemetry = Arc::clone(service.telemetry().unwrap());
        let instance_id = service.instance_id().to_string();
        // The failure mark is under the lock only: the body is read and the
        // candidate built, then publication is refused.
        service.graph.set_failure_mark_for_test();
        let body = format!(
            r#"{{"mode":"create_only","instance_id":"{instance_id}","graph_id":"default","source_id":"s","source_epoch":"e","source_position":"p","feeder_session_id":"f","feeder_epoch":1,"nodes":["1"],"edges":[]}}"#
        );
        let permit = service.acquire_import_permit().unwrap();
        let result = service
            .import(
                &Target::Default,
                permit,
                axum::body::Bytes::from(body),
                None,
            )
            .await;
        assert_eq!(result.unwrap_err(), FeederError::Unavailable);
        assert_eq!(telemetry.rejected_count(Rejection::Unavailable), 1);
        assert!(service.is_unavailable());
        // The initial-load readiness word does not stay `loading`.
        assert_eq!(
            service.published_readiness().status,
            SyncStatus::Uninitialized
        );
        // The import permit was released.
        assert!(service.acquire_import_permit().is_ok());
    }

    #[tokio::test]
    async fn disabled_metrics_create_no_service_telemetry() {
        let service = Service::new(ConnectivityGraph::default(), 1, Lifecycle::ready());
        assert!(service.telemetry().is_none());
        service.graph.set_failure_mark_for_test();
        let result = service.execute(&Target::Default, vec![add(1)]).await;
        assert!(matches!(result, Err(ServiceError::Unavailable)));
        assert!(service.telemetry().is_none());

        let config = crate::ServerConfig::default();
        let service =
            Service::with_config(ConnectivityGraph::default(), 1, Lifecycle::ready(), &config);
        assert!(service.telemetry().is_none());
    }

    #[test]
    fn percent_encoding_and_decoding_round_trip() {
        let test_positions = [
            "pos-10",
            "0/16B3740",
            "epoch=3,pos=9912",
            "complex+cursor;part=1&part=2",
            "with spaces and \"quotes\"",
            "newline\r\nand\ttabs",
            "dots.and.more.dots",
            "special_chars~-_",
            "utf8-§-äöü-🚀",
        ];
        for original in test_positions {
            let encoded = percent_encode_position(original);
            // Must not contain unencoded dots, quotes, or whitespace
            assert!(!encoded.contains('.'));
            assert!(!encoded.contains('"'));
            assert!(!encoded.contains(' '));
            assert!(!encoded.contains('\r'));
            assert!(!encoded.contains('\n'));

            let decoded =
                percent_decode_position(&encoded).expect("failed to decode valid encoded position");
            assert_eq!(decoded, original);
        }
    }

    #[test]
    fn response_metadata_etag_formatting() {
        let meta_standalone = ResponseMetadata {
            instance_id: "inst-1".into(),
            graph_id: "default".into(),
            generation: 0,
            state_version: "42".into(),
            source_position: None,
            sync_status: None,
        };
        assert_eq!(meta_standalone.etag(), "\"0.42.\"");

        let meta_source_managed = ResponseMetadata {
            instance_id: "inst-1".into(),
            graph_id: "default".into(),
            generation: 3,
            state_version: "0".into(),
            source_position: Some("0/16B3740".into()),
            sync_status: Some(SyncStatus::CatchingUp),
        };
        assert_eq!(meta_source_managed.etag(), "\"3.0.0%2F16B3740\"");
    }

    #[test]
    fn generation_exhaustion_arithmetic_check() {
        let max_gen = u64::MAX;
        assert_eq!(max_gen.checked_add(1), None);
    }

    #[tokio::test]
    async fn service_level_actual_generation_exhaustion_on_import_publication_path() {
        use crate::ServerConfig;
        use axum::body::Bytes;
        use knotrel_core::EngineConfig;

        let lifecycle = Lifecycle::ready();
        let config =
            ServerConfig::new("127.0.0.1:0".parse().unwrap(), EngineConfig::CompactBfs, 32)
                .unwrap()
                .with_mode(ServerMode::SourceManaged);
        let graph = ConnectivityGraph::default();
        let service = Service::with_config(graph, 32, lifecycle, &config);

        // Seed live state: generation = u64::MAX, valid session & lease, baseline edge (1, 2)
        let session_id = "sess-exhaustion".to_string();
        let source_id = "stream-alpha".to_string();
        let source_position = "pos-initial".to_string();
        {
            let mut state = service.graph.raw_write();
            state.graph.link(1, 2).unwrap();
            state.sync.fields_mut_for_test().generation = u64::MAX;
            state.sync.fields_mut_for_test().version =
                knotrel_runtime::StateVersion::parse("42").unwrap();
            state.sync.fields_mut_for_test().source_id = Some(source_id.clone());
            state.sync.fields_mut_for_test().source_epoch = Some("ep-7".to_string());
            state.sync.fields_mut_for_test().source_position = Some(source_position.clone());
            state.sync.fields_mut_for_test().feeder_session_id = Some(session_id.clone());
            state.sync.fields_mut_for_test().feeder_epoch = 1;
            state.sync.fields_mut_for_test().lease_deadline =
                Some(monotonic_now() + Duration::from_secs(60));
        }
        service.set_sync_status_for_test(SyncStatus::CatchingUp);

        let matching_etag = format!(
            "\"{}.42.{}\"",
            u64::MAX,
            percent_encode_position(&source_position)
        );

        let import_payload = serde_json::json!({
            "mode": "replace",
            "instance_id": service.instance_id(),
            "graph_id": "default",
            "source_id": "stream-alpha",
            "source_epoch": "ep-7",
            "source_position": "pos-new",
            "feeder_session_id": session_id,
            "feeder_epoch": 1,
            "nodes": ["10", "20"],
            "edges": [{"source": "10", "target": "20"}]
        });
        let raw_bytes = Bytes::from(serde_json::to_vec(&import_payload).unwrap());

        let permit = service
            .acquire_import_permit()
            .expect("acquire import permit");
        let result = service
            .import(&Target::Default, permit, raw_bytes, Some(matching_etag))
            .await;

        // Must reject with GenerationExhausted
        assert!(
            matches!(result, Err(FeederError::GenerationExhausted)),
            "actual result: {:?}",
            result
        );

        // Topology preserved: 1 and 2 connected, 10 and 20 NOT published
        let state = service.graph.raw_write();
        assert_eq!(state.graph.connected(1, 2), Ok(true));
        assert_eq!(state.graph.node_count(), 2);
        assert_eq!(state.graph.edge_count(), 1);
        assert_eq!(state.sync.generation(), u64::MAX);
        assert_eq!(state.version_string(), "42");
        assert_eq!(state.sync.source_id(), Some("stream-alpha"));
        assert_eq!(state.sync.source_epoch(), Some("ep-7"));
        assert_eq!(state.sync.source_position(), Some("pos-initial"));
        assert_eq!(service.sync_status(), SyncStatus::CatchingUp);
    }

    #[tokio::test]
    async fn arbitrary_precision_revision_beyond_u64_max_with_multi_digit_carry() {
        use crate::ServerConfig;
        use knotrel_core::EngineConfig;

        let lifecycle = Lifecycle::ready();
        let config =
            ServerConfig::new("127.0.0.1:0".parse().unwrap(), EngineConfig::CompactBfs, 32)
                .unwrap()
                .with_mode(ServerMode::Standalone);
        let graph = ConnectivityGraph::default();
        let service = Service::with_config(graph, 32, lifecycle, &config);

        // Seed revision to a 22-digit number beyond u64::MAX ending in 599
        let seed_version = "1844674407370955161599";
        {
            let mut state = service.graph.raw_write();
            state.sync.fields_mut_for_test().version =
                knotrel_runtime::StateVersion::parse(seed_version).unwrap();
        }

        // 1. Effective mutation triggers multi-digit carry (599 -> 600)
        let res = service
            .execute(&Target::Default, vec![link(1, 2)])
            .await
            .expect("execute link");
        assert_eq!(res.outcomes.len(), 1);
        assert!(matches!(
            res.outcomes[0],
            Outcome::Changed { changed: true }
        ));
        assert_eq!(res.metadata.state_version, "1844674407370955161600");
        assert_eq!(res.metadata.etag(), "\"0.1844674407370955161600.\"");

        // 2. Duplicate link is a no-op; revision must remain unchanged
        let res_noop = service
            .execute(&Target::Default, vec![link(1, 2)])
            .await
            .expect("execute duplicate link");
        assert_eq!(res_noop.outcomes.len(), 1);
        assert!(matches!(
            res_noop.outcomes[0],
            Outcome::Changed { changed: false }
        ));
        assert_eq!(res_noop.metadata.state_version, "1844674407370955161600");
        assert_eq!(res_noop.metadata.etag(), "\"0.1844674407370955161600.\"");

        // 3. Rejected mutation (self-loop); error outcome; revision must remain unchanged
        let res_rejected = service
            .execute(&Target::Default, vec![link(1, 1)])
            .await
            .expect("execute self-loop link");
        assert_eq!(res_rejected.outcomes.len(), 1);
        assert!(matches!(
            res_rejected.outcomes[0],
            Outcome::Error {
                code: ErrorCode::SelfLoop,
                ..
            }
        ));
        assert_eq!(
            res_rejected.metadata.state_version,
            "1844674407370955161600"
        );
        assert_eq!(
            res_rejected.metadata.etag(),
            "\"0.1844674407370955161600.\""
        );

        // 4. Verify snapshot reflects the exact arbitrary-precision version
        let stats = service.stats(&Target::Default).await.expect("stats");
        assert_eq!(stats.snapshot.state_version, "1844674407370955161600");
        assert_eq!(stats.metadata.state_version, "1844674407370955161600");
        assert_eq!(stats.metadata.etag(), "\"0.1844674407370955161600.\"");
    }

    #[tokio::test]
    async fn feeder_events_sequence_exhaustion_and_arbitrary_precision_carry() {
        let _clock_guard = lock_clock_for_test().await;
        let config = crate::ServerConfig::default().with_mode(ServerMode::SourceManaged);
        let service =
            Service::with_config(ConnectivityGraph::default(), 2, Lifecycle::new(), &config);
        let instance_id = service.instance_id().to_string();

        let session_res = service
            .register_session(
                &Target::Default,
                crate::api::SessionRequest {
                    instance_id: instance_id.clone(),
                    feeder_session_id: "f-1".into(),
                    feeder_epoch: 1,
                    lease_duration_ms: 10000,
                },
            )
            .await
            .expect("session");
        assert_eq!(session_res.result, FeederResult::SessionAcquired);

        let import_bytes = format!(
            r#"{{"mode":"create_only","instance_id":"{instance_id}","graph_id":"default","source_id":"pg-1","source_epoch":"ep-1","source_position":"pos-0","feeder_session_id":"f-1","feeder_epoch":1,"nodes":["1","2"],"edges":[]}}"#
        );
        let permit = service.acquire_import_permit().expect("import permit");
        let _ = service
            .import(
                &Target::Default,
                permit,
                axum::body::Bytes::from(import_bytes),
                None,
            )
            .await
            .expect("import");

        service.seed_version_for_test("18446744073709551615");

        let ev1 = crate::api::FeederEventsRequest {
            instance_id: instance_id.clone(),
            graph_id: "default".into(),
            generation: 1,
            feeder_session_id: "f-1".into(),
            feeder_epoch: 1,
            source_id: "pg-1".into(),
            source_epoch: "ep-1".into(),
            events: vec![crate::api::FeederEvent {
                event_id: "e-1".into(),
                delivery_sequence: 1,
                prev_delivery_sequence: 0,
                source_position: "pos-1".into(),
                prev_source_position: "pos-0".into(),
                op: "link".into(),
                active: None,
                enabled: None,
                source: Some(crate::api::WireNode(1)),
                target: Some(crate::api::WireNode(2)),
                node: None,
            }],
        };
        let res = service
            .apply_events(&Target::Default, ev1)
            .await
            .expect("apply events");
        match res {
            FeederEventsResult::Applied { response, metadata } => {
                assert_eq!(response.state_version, "18446744073709551616");
                assert_eq!(metadata.state_version, "18446744073709551616");
                assert_eq!(metadata.etag(), "\"1.18446744073709551616.pos-1\"");
            }
            _ => panic!("expected applied"),
        }

        // Test checked arithmetic on sequence counter:
        // Set applied_delivery_sequence to u64::MAX - 1, apply event at u64::MAX -> succeeds
        service.seed_sequence_for_test(u64::MAX - 1);
        let ev_max = crate::api::FeederEventsRequest {
            instance_id: instance_id.clone(),
            graph_id: "default".into(),
            generation: 1,
            feeder_session_id: "f-1".into(),
            feeder_epoch: 1,
            source_id: "pg-1".into(),
            source_epoch: "ep-1".into(),
            events: vec![crate::api::FeederEvent {
                event_id: "e-max".into(),
                delivery_sequence: u64::MAX,
                prev_delivery_sequence: u64::MAX - 1,
                source_position: "pos-max".into(),
                prev_source_position: "pos-1".into(),
                op: "link".into(),
                active: None,
                enabled: None,
                source: Some(crate::api::WireNode(1)),
                target: Some(crate::api::WireNode(3)),
                node: None,
            }],
        };
        let res_max = service
            .apply_events(&Target::Default, ev_max)
            .await
            .expect("apply u64::MAX");
        match res_max {
            FeederEventsResult::Applied { response, .. } => {
                assert_eq!(response.applied_delivery_sequence, u64::MAX);
            }
            _ => panic!("expected applied"),
        }

        // Retained duplicate retry at u64::MAX within the deduplication window returns duplicate
        let ev_max_retry = crate::api::FeederEventsRequest {
            instance_id: instance_id.clone(),
            graph_id: "default".into(),
            generation: 1,
            feeder_session_id: "f-1".into(),
            feeder_epoch: 1,
            source_id: "pg-1".into(),
            source_epoch: "ep-1".into(),
            events: vec![crate::api::FeederEvent {
                event_id: "e-max".into(),
                delivery_sequence: u64::MAX,
                prev_delivery_sequence: u64::MAX - 1,
                source_position: "pos-max".into(),
                prev_source_position: "pos-1".into(),
                op: "link".into(),
                active: None,
                enabled: None,
                source: Some(crate::api::WireNode(1)),
                target: Some(crate::api::WireNode(3)),
                node: None,
            }],
        };
        let res_max_retry = service
            .apply_events(&Target::Default, ev_max_retry)
            .await
            .expect("retry u64::MAX");
        match res_max_retry {
            FeederEventsResult::Duplicate { response, .. } => {
                assert_eq!(response.current_applied_delivery_sequence, u64::MAX);
                assert_eq!(response.delivery_sequence, u64::MAX);
                assert_eq!(response.result, FeederResult::Duplicate);
                assert_eq!(response.status, DuplicateStatus::AlreadyApplied);
            }
            _ => panic!("expected duplicate for retained retry at u64::MAX"),
        }

        // Sequence exhaustion semantics and wire protocol boundary:
        // In the u64 wire protocol, delivery_sequence is bounded to [0, u64::MAX].
        // There is no 65-bit integer representable on the wire, so no valid wire payload
        // can supply a sequence strictly greater than u64::MAX (e.g. u64::MAX + 1).
        // Consequently, FeederError::SequenceExhausted is an internal defensive error variant
        // protecting checked arithmetic; it cannot be triggered through the u64 wire interface.
        //
        // When applied_delivery_sequence is u64::MAX, any incoming wire sequence satisfies
        // seq <= applied_delivery_sequence (since every u64 <= u64::MAX).
        // Therefore, incoming events at this boundary follow deduplication semantics:
        // - In-window matching retry (u64::MAX): succeeds as duplicate without mutation (tested above).
        // - Wrapped sequence zero (or any evicted sequence): falls outside the retained window
        //   and is rejected with UnverifiableDuplicate without mutating state.
        let ev_overflow = crate::api::FeederEventsRequest {
            instance_id: instance_id.clone(),
            graph_id: "default".into(),
            generation: 1,
            feeder_session_id: "f-1".into(),
            feeder_epoch: 1,
            source_id: "pg-1".into(),
            source_epoch: "ep-1".into(),
            events: vec![crate::api::FeederEvent {
                event_id: "e-overflow".into(),
                delivery_sequence: 0,
                prev_delivery_sequence: u64::MAX,
                source_position: "pos-overflow".into(),
                prev_source_position: "pos-max".into(),
                op: "add_node".into(),
                active: None,
                enabled: None,
                source: None,
                target: None,
                node: Some(crate::api::WireNode(5)),
            }],
        };
        let res_overflow = service.apply_events(&Target::Default, ev_overflow).await;
        assert!(matches!(
            res_overflow,
            Err(FeederError::UnverifiableDuplicate(_))
        ));

        // State remains strictly preserved at u64::MAX without mutating topology or sequence:
        let stats = service
            .stats(&Target::Default)
            .await
            .expect("stats")
            .snapshot;
        assert_eq!(service.applied_delivery_sequence(), u64::MAX);
        assert_eq!(stats.source_position.as_deref(), Some("pos-max"));
        assert_eq!(stats.node_count, 3);
        assert_eq!(stats.sync_status, Some(SyncStatus::CatchingUp));
    }

    #[tokio::test]
    async fn feeder_events_rejected_after_desynchronization() {
        let _clock_guard = lock_clock_for_test().await;
        let config = crate::ServerConfig::default().with_mode(ServerMode::SourceManaged);
        let service =
            Service::with_config(ConnectivityGraph::default(), 2, Lifecycle::new(), &config);
        let instance_id = service.instance_id().to_string();

        let session_res = service
            .register_session(
                &Target::Default,
                crate::api::SessionRequest {
                    instance_id: instance_id.clone(),
                    feeder_session_id: "f-1".into(),
                    feeder_epoch: 1,
                    lease_duration_ms: 10000,
                },
            )
            .await
            .expect("session");
        assert_eq!(session_res.result, FeederResult::SessionAcquired);

        let import_bytes = format!(
            r#"{{"mode":"create_only","instance_id":"{instance_id}","graph_id":"default","source_id":"pg-1","source_epoch":"ep-1","source_position":"pos-0","feeder_session_id":"f-1","feeder_epoch":1,"nodes":["1","2"],"edges":[]}}"#
        );
        let permit = service.acquire_import_permit().expect("import permit");
        let _ = service
            .import(
                &Target::Default,
                permit,
                axum::body::Bytes::from(import_bytes),
                None,
            )
            .await
            .expect("import");

        // Apply event 1
        service
            .apply_events(
                &Target::Default,
                crate::api::FeederEventsRequest {
                    instance_id: instance_id.clone(),
                    graph_id: "default".into(),
                    generation: 1,
                    feeder_session_id: "f-1".into(),
                    feeder_epoch: 1,
                    source_id: "pg-1".into(),
                    source_epoch: "ep-1".into(),
                    events: vec![crate::api::FeederEvent {
                        event_id: "e-1".into(),
                        delivery_sequence: 1,
                        prev_delivery_sequence: 0,
                        source_position: "pos-1".into(),
                        prev_source_position: "pos-0".into(),
                        op: "add_node".into(),
                        active: None,
                        enabled: None,
                        source: None,
                        target: None,
                        node: Some(crate::api::WireNode(3)),
                    }],
                },
            )
            .await
            .expect("event 1");

        // Transition to Desynchronized via declared gap
        service
            .declare_gap(
                &Target::Default,
                crate::api::GapRequest {
                    instance_id: instance_id.clone(),
                    graph_id: "default".into(),
                    generation: 1,
                    feeder_session_id: "f-1".into(),
                    feeder_epoch: 1,
                    failed_delivery_sequence: 5,
                    reason: Some("source gap".into()),
                },
            )
            .await
            .expect("gap");

        assert_eq!(service.sync_status(), SyncStatus::Desynchronized);

        // Attempt next valid mutation event at D=2 -> rejected with GraphDesynchronized
        let res_mutation = service
            .apply_events(
                &Target::Default,
                crate::api::FeederEventsRequest {
                    instance_id: instance_id.clone(),
                    graph_id: "default".into(),
                    generation: 1,
                    feeder_session_id: "f-1".into(),
                    feeder_epoch: 1,
                    source_id: "pg-1".into(),
                    source_epoch: "ep-1".into(),
                    events: vec![crate::api::FeederEvent {
                        event_id: "e-2".into(),
                        delivery_sequence: 2,
                        prev_delivery_sequence: 1,
                        source_position: "pos-2".into(),
                        prev_source_position: "pos-1".into(),
                        op: "add_node".into(),
                        active: None,
                        enabled: None,
                        source: None,
                        target: None,
                        node: Some(crate::api::WireNode(4)),
                    }],
                },
            )
            .await;
        assert_eq!(res_mutation.unwrap_err(), FeederError::GraphDesynchronized);

        // Attempt next valid progress event at D=2 -> rejected with GraphDesynchronized
        let res_progress = service
            .apply_events(
                &Target::Default,
                crate::api::FeederEventsRequest {
                    instance_id: instance_id.clone(),
                    graph_id: "default".into(),
                    generation: 1,
                    feeder_session_id: "f-1".into(),
                    feeder_epoch: 1,
                    source_id: "pg-1".into(),
                    source_epoch: "ep-1".into(),
                    events: vec![crate::api::FeederEvent {
                        event_id: "e-prog".into(),
                        delivery_sequence: 2,
                        prev_delivery_sequence: 1,
                        source_position: "pos-2".into(),
                        prev_source_position: "pos-1".into(),
                        op: "progress".into(),
                        active: None,
                        enabled: None,
                        source: None,
                        target: None,
                        node: None,
                    }],
                },
            )
            .await;
        assert_eq!(res_progress.unwrap_err(), FeederError::GraphDesynchronized);

        // Verify entire state preserved:
        let stats = service
            .stats(&Target::Default)
            .await
            .expect("stats")
            .snapshot;
        assert_eq!(stats.node_count, 3);
        assert_eq!(service.applied_delivery_sequence(), 1);
        assert_eq!(stats.source_position.as_deref(), Some("pos-1"));
        assert_eq!(stats.state_version, "1");
        assert_eq!(stats.sync_status, Some(SyncStatus::Desynchronized));
    }

    #[test]
    fn test_barrier_decision_table_b1_through_b9() {
        let _clock_guard = CLOCK_TEST_MUTEX.blocking_lock();
        let limits = knotrel_core::GraphLimits {
            max_nodes: Some(100),
            max_edges: Some(100),
        };
        let mut state = GraphState::new(
            ConnectivityGraph::with_limits(EngineConfig::CompactBfs, limits).into(),
            64,
        );
        let instance_id = "srv-inst-1";
        let session_id = "feed-1";

        // Setup session
        state
            .register_session(
                SessionRequest {
                    instance_id: instance_id.into(),
                    feeder_session_id: session_id.into(),
                    feeder_epoch: 1,
                    lease_duration_ms: 60_000,
                },
                instance_id.into(),
            )
            .unwrap();

        let make_req = |generation: u64, seq: u64, pos: Option<&str>| BarrierRequest {
            instance_id: instance_id.into(),
            graph_id: "default".into(),
            generation,
            feeder_session_id: session_id.into(),
            feeder_epoch: 1,
            barrier_delivery_sequence: seq,
            barrier_source_position: pos.map(Into::into),
        };

        // Case B3: Uninitialized (g = 0)
        let b3_res =
            state.declare_barrier(make_req(0, 0, None), ServerMode::SourceManaged, instance_id);
        assert!(matches!(b3_res, Err(FeederError::GraphUninitialized)));

        // Case B4: Loading (g = 0, status Loading)
        state.sync.fields_mut_for_test().status = SyncStatus::Loading;
        let b4_res =
            state.declare_barrier(make_req(0, 0, None), ServerMode::SourceManaged, instance_id);
        assert!(matches!(b4_res, Err(FeederError::GraphUninitialized)));

        // Publish generation 1
        state.sync.fields_mut_for_test().generation = 1;
        state.sync.fields_mut_for_test().status = SyncStatus::CatchingUp;
        state.sync.fields_mut_for_test().applied_delivery_sequence = 5;
        state.sync.fields_mut_for_test().source_position = Some("pos-5".into());

        // Case B8: Premature sequence (D_B = 6 > 5)
        let b8_res = state.declare_barrier(
            make_req(1, 6, Some("pos-5")),
            ServerMode::SourceManaged,
            instance_id,
        );
        assert_eq!(
            b8_res.unwrap_err(),
            FeederError::BarrierNotReached {
                expected: 5,
                received: 6
            }
        );
        assert_eq!(state.sync.status(), SyncStatus::CatchingUp);

        // Case B9: Older sequence (D_B = 4 < 5)
        let b9_res = state.declare_barrier(
            make_req(1, 4, Some("pos-5")),
            ServerMode::SourceManaged,
            instance_id,
        );
        assert_eq!(
            b9_res.unwrap_err(),
            FeederError::SupersededBarrier {
                expected: 5,
                received: 4
            }
        );
        assert_eq!(state.sync.status(), SyncStatus::CatchingUp);

        // Case B7: Equal sequence with position mismatch (D_B = 5, P_B = "pos-wrong")
        let b7_res = state.declare_barrier(
            make_req(1, 5, Some("pos-wrong")),
            ServerMode::SourceManaged,
            instance_id,
        );
        assert_eq!(
            b7_res.unwrap_err(),
            FeederError::BarrierPositionMismatch {
                expected: "pos-5".into(),
            }
        );
        assert_eq!(state.sync.status(), SyncStatus::CatchingUp);

        // Case B1: Exact match from CatchingUp (D_B = 5, P_B = "pos-5")
        let (b1_res, _) = state
            .declare_barrier(
                make_req(1, 5, Some("pos-5")),
                ServerMode::SourceManaged,
                instance_id,
            )
            .unwrap();
        assert_eq!(b1_res.result, FeederResult::Synchronized);
        assert_eq!(b1_res.status, SyncStatus::Ready);
        assert_eq!(state.sync.status(), SyncStatus::Ready);

        // Case B2: Exact match from Ready (idempotent)
        let (b2_res, _) = state
            .declare_barrier(
                make_req(1, 5, Some("pos-5")),
                ServerMode::SourceManaged,
                instance_id,
            )
            .unwrap();
        assert_eq!(b2_res.result, FeederResult::AlreadySynchronized);
        assert_eq!(b2_res.status, SyncStatus::Ready);
        assert_eq!(state.sync.status(), SyncStatus::Ready);

        // Case B5: Desynchronized
        state.sync.fields_mut_for_test().status = SyncStatus::Desynchronized;
        let b5_res = state.declare_barrier(
            make_req(1, 5, Some("pos-5")),
            ServerMode::SourceManaged,
            instance_id,
        );
        assert_eq!(b5_res.unwrap_err(), FeederError::GraphDesynchronized);
        assert_eq!(state.sync.status(), SyncStatus::Desynchronized);

        // Case B6 (failed graph) is enforced before `declare_barrier` runs:
        // the runtime refuses the job when it takes the graph lock. Covered
        // through the service by
        // `feeder_lanes::data_permits_return_after_errors_and_worker_failure`.
    }

    /// Reserved admission lanes for feeder requests (design document
    /// `docs/integrations/feeder-admission-design.md`, sections 3 and 3.1).
    mod feeder_lanes {
        use super::*;

        const SHARED: usize = 3;

        fn source_managed() -> Service {
            let config = crate::ServerConfig::default().with_mode(ServerMode::SourceManaged);
            Service::with_config(
                ConnectivityGraph::default(),
                SHARED,
                Lifecycle::ready(),
                &config,
            )
        }

        async fn hold_all(semaphore: &Arc<Semaphore>) -> tokio::sync::OwnedSemaphorePermit {
            let n = semaphore.available_permits() as u32;
            semaphore.clone().acquire_many_owned(n).await.unwrap()
        }

        fn session(service: &Service, epoch: u64, lease_ms: u64) -> SessionRequest {
            SessionRequest {
                instance_id: service.instance_id().to_owned(),
                feeder_session_id: "s".into(),
                feeder_epoch: epoch,
                lease_duration_ms: lease_ms,
            }
        }

        fn heartbeat(service: &Service, epoch: u64) -> HeartbeatRequest {
            HeartbeatRequest {
                instance_id: service.instance_id().to_owned(),
                feeder_session_id: "s".into(),
                feeder_epoch: epoch,
            }
        }

        fn barrier(service: &Service, generation: u64) -> BarrierRequest {
            BarrierRequest {
                instance_id: service.instance_id().to_owned(),
                graph_id: "default".into(),
                generation,
                feeder_session_id: "s".into(),
                feeder_epoch: 1,
                barrier_delivery_sequence: 0,
                barrier_source_position: None,
            }
        }

        fn seed_ready(service: &Service) {
            {
                let mut state = service.graph.raw_write();
                state.sync.fields_mut_for_test().generation = 1;
                state.sync.fields_mut_for_test().status = SyncStatus::Ready;
                state.sync.fields_mut_for_test().source_position = Some("p-0".into());
            }
            service.set_sync_status_for_test(SyncStatus::Ready);
        }

        async fn wait_available(semaphore: &Arc<Semaphore>, n: usize) {
            tokio::time::timeout(Duration::from_secs(5), async {
                while semaphore.available_permits() != n {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("lane did not return to the expected number of available permits");
        }

        #[test]
        fn lane_labels_name_the_lane_in_capacity_logs() {
            assert_eq!(Lane::Shared.label(), "shared");
            assert_eq!(Lane::FeederData.label(), "feeder_data");
            assert_eq!(Lane::FeederControl.label(), "feeder_control");
        }

        #[tokio::test]
        async fn info_reports_the_reserved_permits_only_in_source_managed_mode() {
            assert_eq!(source_managed().info().feeder_reserved_jobs, Some(4));
            let standalone = Service::new(ConnectivityGraph::default(), 2, Lifecycle::ready());
            assert_eq!(standalone.info().feeder_reserved_jobs, None);
            let custom = crate::ServerConfig::default()
                .with_mode(ServerMode::SourceManaged)
                .with_feeder_reserved_jobs(7)
                .unwrap();
            let service =
                Service::with_config(ConnectivityGraph::default(), 2, Lifecycle::ready(), &custom);
            assert_eq!(service.feeder_permits().available_permits(), 7);
            assert_eq!(
                service.feeder_control_permits().available_permits(),
                FEEDER_CONTROL_PERMITS
            );
        }

        /// `GET /v1/info` names this node and its client URL only in cluster
        /// mode, never the internal listener; without it no `cluster` member
        /// appears.
        #[tokio::test]
        async fn info_reports_the_cluster_node_only_in_cluster_mode() {
            let standalone = Service::new(ConnectivityGraph::default(), 2, Lifecycle::ready());
            let info = serde_json::to_value(standalone.info()).unwrap();
            assert!(info.get("cluster").is_none(), "{info}");

            let dir = std::env::temp_dir().join(format!(
                "knotrel-service-cluster-info-{}",
                std::process::id()
            ));
            let _ = std::fs::remove_dir_all(&dir);
            let cluster = crate::ClusterSettings::new(
                "n1",
                "https://n1.example:8080/",
                "10.0.0.1:7000".parse().unwrap(),
            )
            .unwrap()
            .with_etcd(
                vec!["https://etcd:2379".into()],
                crate::configuration::tests::TEST_ETCD_CA,
                crate::configuration::tests::TEST_ETCD_CERT,
                crate::configuration::tests::TEST_ETCD_KEY,
            )
            .unwrap();
            let config = crate::ServerConfig::default()
                .with_storage_format_upgrade(true)
                .with_data_dir(&dir)
                .unwrap()
                .with_cluster(cluster)
                .unwrap();
            let service =
                Service::with_config(ConnectivityGraph::default(), 2, Lifecycle::ready(), &config);
            let info = serde_json::to_value(service.info()).unwrap();
            assert_eq!(
                info["cluster"],
                serde_json::json!({"node": "n1", "url": "https://n1.example:8080"})
            );
            assert!(!info.to_string().contains("7000"), "{info}");
            drop((service, config));
            std::fs::remove_dir_all(&dir).unwrap();
        }

        /// Queries holding every shared permit refuse neither feeder data nor
        /// feeder control requests; a full data lane refuses data requests
        /// only; a full control lane refuses control requests only.
        #[tokio::test]
        async fn each_lane_is_refused_only_when_it_is_full() {
            let service = source_managed();
            let _queries = hold_all(service.permits()).await;
            assert_eq!(
                service.stats(&Target::Default).await.unwrap_err(),
                ServiceError::Busy
            );
            service
                .register_session(&Target::Default, session(&service, 1, 10_000))
                .await
                .unwrap();
            service
                .heartbeat(&Target::Default, heartbeat(&service, 1))
                .await
                .unwrap();
            // Admitted on the data lane (it fails later for its own reason).
            let not_busy = service
                .declare_barrier(&Target::Default, barrier(&service, 0))
                .await
                .unwrap_err();
            assert_ne!(not_busy, FeederError::LaneBusy(Lane::FeederData));

            let data = hold_all(service.feeder_permits()).await;
            assert_eq!(
                service
                    .declare_barrier(&Target::Default, barrier(&service, 0))
                    .await
                    .unwrap_err(),
                FeederError::LaneBusy(Lane::FeederData)
            );
            assert_eq!(
                service
                    .declare_gap(
                        &Target::Default,
                        crate::api::GapRequest {
                            instance_id: service.instance_id().to_owned(),
                            graph_id: "default".into(),
                            generation: 0,
                            feeder_session_id: "s".into(),
                            feeder_epoch: 1,
                            failed_delivery_sequence: 1,
                            reason: None,
                        }
                    )
                    .await
                    .unwrap_err(),
                FeederError::LaneBusy(Lane::FeederData)
            );
            service
                .heartbeat(&Target::Default, heartbeat(&service, 1))
                .await
                .unwrap();
            service
                .register_session(&Target::Default, session(&service, 1, 10_000))
                .await
                .unwrap();
            drop(data);

            let _control = hold_all(service.feeder_control_permits()).await;
            assert_eq!(
                service
                    .heartbeat(&Target::Default, heartbeat(&service, 1))
                    .await
                    .unwrap_err(),
                FeederError::LaneBusy(Lane::FeederControl)
            );
            assert_ne!(
                service
                    .declare_barrier(&Target::Default, barrier(&service, 0))
                    .await
                    .unwrap_err(),
                FeederError::LaneBusy(Lane::FeederData)
            );
        }

        /// Lane saturation and a concurrent import are distinct conditions:
        /// a held import permit refuses neither feeder lane, and full feeder
        /// lanes do not refuse the import permit (decision 4 of the 1.0
        /// contract freeze review).
        #[tokio::test]
        async fn lane_saturation_is_not_a_concurrent_import() {
            let service = source_managed();
            let import = service.acquire_import_permit().unwrap();
            assert!(matches!(
                service.acquire_import_permit(),
                Err(FeederError::ImportInProgress)
            ));
            service
                .register_session(&Target::Default, session(&service, 1, 10_000))
                .await
                .unwrap();
            service
                .heartbeat(&Target::Default, heartbeat(&service, 1))
                .await
                .unwrap();
            let error = service
                .declare_barrier(&Target::Default, barrier(&service, 0))
                .await
                .unwrap_err();
            assert!(!matches!(
                error,
                FeederError::ImportInProgress | FeederError::LaneBusy(_)
            ));
            drop(import);

            let _data = hold_all(service.feeder_permits()).await;
            let _control = hold_all(service.feeder_control_permits()).await;
            assert_eq!(
                service
                    .declare_barrier(&Target::Default, barrier(&service, 0))
                    .await
                    .unwrap_err(),
                FeederError::LaneBusy(Lane::FeederData)
            );
            assert_eq!(
                service
                    .heartbeat(&Target::Default, heartbeat(&service, 1))
                    .await
                    .unwrap_err(),
                FeederError::LaneBusy(Lane::FeederControl)
            );
            assert!(service.acquire_import_permit().is_ok());
        }

        /// The lease question (design section 3.1): with the shared lane full
        /// of queries and the data lane full of feeder jobs, heartbeats keep
        /// a 1 s lease alive for several lease periods, the status stays
        /// `ready`, and a session registration still succeeds.
        #[tokio::test]
        async fn lease_survives_saturated_query_and_data_lanes() {
            let _clock_guard = lock_clock_for_test().await;
            reset_clock();
            let service = source_managed();
            service
                .register_session(&Target::Default, session(&service, 1, 1_000))
                .await
                .unwrap();
            seed_ready(&service);
            let _queries = hold_all(service.permits()).await;
            let _data = hold_all(service.feeder_permits()).await;
            for _ in 0..12 {
                advance_clock(Duration::from_millis(300));
                assert!(
                    !service.is_lease_expired(),
                    "lease expired between heartbeats"
                );
                let renewed = service
                    .heartbeat(&Target::Default, heartbeat(&service, 1))
                    .await
                    .unwrap();
                assert_eq!(renewed.status, SyncStatus::Ready);
                assert_eq!(service.sync_status(), SyncStatus::Ready);
            }
            // 3.6 s, more than three leases: still renewed, never stale.
            let again = service
                .register_session(&Target::Default, session(&service, 1, 1_000))
                .await
                .unwrap();
            assert_eq!(again.status, SyncStatus::Ready);
            assert!(!service.is_lease_expired());
        }

        /// Control: the same scenario before the change would have refused the
        /// heartbeat. Without a heartbeat the lease does expire, so the test
        /// above exercises renewal, not a clock that never moves.
        #[tokio::test]
        async fn without_heartbeats_the_lease_expires() {
            let _clock_guard = lock_clock_for_test().await;
            reset_clock();
            let service = source_managed();
            service
                .register_session(&Target::Default, session(&service, 1, 1_000))
                .await
                .unwrap();
            seed_ready(&service);
            advance_clock(Duration::from_millis(1_001));
            assert!(service.is_lease_expired());
        }

        /// A data-lane permit returns after a protocol error and after a
        /// failed worker.
        #[tokio::test]
        async fn data_permits_return_after_errors_and_worker_failure() {
            let service = source_managed();
            let full = service.feeder_permits().available_permits();
            service
                .register_session(&Target::Default, session(&service, 1, 10_000))
                .await
                .unwrap();
            // Protocol error inside the worker: stale generation.
            let error = service
                .declare_barrier(&Target::Default, barrier(&service, 9))
                .await
                .unwrap_err();
            assert_ne!(error, FeederError::LaneBusy(Lane::FeederData));
            wait_available(service.feeder_permits(), full).await;
            // Failed worker: the job sees the failure marker and fails closed.
            service.graph.set_failure_mark_for_test();
            assert_eq!(
                service
                    .declare_barrier(&Target::Default, barrier(&service, 0))
                    .await
                    .unwrap_err(),
                FeederError::Unavailable
            );
            wait_available(service.feeder_permits(), full).await;
            assert_eq!(
                service
                    .heartbeat(&Target::Default, heartbeat(&service, 1))
                    .await
                    .unwrap_err(),
                FeederError::Unavailable
            );
            wait_available(service.feeder_control_permits(), FEEDER_CONTROL_PERMITS).await;
        }

        /// A cancelled caller and a caller that times out (the server's
        /// request timeout drops the handler future the same way) do not
        /// release the permit while the worker runs; the worker returns it.
        #[tokio::test]
        async fn permits_return_after_cancellation_and_timeout() {
            let service = source_managed();
            service
                .register_session(&Target::Default, session(&service, 1, 10_000))
                .await
                .unwrap();
            let full_data = service.feeder_permits().available_permits();
            let graph = service.graph.clone();
            let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let holder = std::thread::spawn(move || {
                let _guard = graph.raw_write();
                locked_tx.send(()).unwrap();
                let _ = release_rx.recv();
            });
            locked_rx.await.unwrap();

            // Cancelled data job.
            let s1 = service.clone();
            let cancelled =
                tokio::spawn(
                    async move { s1.declare_barrier(&Target::Default, barrier(&s1, 1)).await },
                );
            wait_available(service.feeder_permits(), full_data - 1).await;
            cancelled.abort();
            let _ = cancelled.await;
            // Timed-out control job.
            let s2 = service.clone();
            let timed_out = tokio::time::timeout(
                Duration::from_millis(50),
                s2.heartbeat(&Target::Default, heartbeat(&s2, 1)),
            )
            .await;
            assert!(
                timed_out.is_err(),
                "the heartbeat must still be waiting for the lock"
            );
            assert_eq!(service.feeder_permits().available_permits(), full_data - 1);
            assert_eq!(
                service.feeder_control_permits().available_permits(),
                FEEDER_CONTROL_PERMITS - 1
            );

            release_tx.send(()).unwrap();
            holder.join().unwrap();
            wait_available(service.feeder_permits(), full_data).await;
            wait_available(service.feeder_control_permits(), FEEDER_CONTROL_PERMITS).await;
        }

        /// Outstanding graph jobs are bounded by shared + reserved + control
        /// permits (imports have their own single permit), and the next job
        /// of every full lane is refused.
        #[tokio::test]
        async fn outstanding_jobs_are_bounded_by_the_sum_of_the_lanes() {
            let lifecycle = Lifecycle::ready();
            let config = crate::ServerConfig::default().with_mode(ServerMode::SourceManaged);
            let service = Service::with_config(
                ConnectivityGraph::default(),
                SHARED,
                lifecycle.clone(),
                &config,
            );
            let reserved = service.feeder_permits().available_permits();
            service
                .register_session(&Target::Default, session(&service, 1, 10_000))
                .await
                .unwrap();
            let graph = service.graph.clone();
            let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let holder = std::thread::spawn(move || {
                let _guard = graph.raw_write();
                locked_tx.send(()).unwrap();
                let _ = release_rx.recv();
            });
            locked_rx.await.unwrap();
            let mut jobs = Vec::new();
            for _ in 0..SHARED {
                let s = service.clone();
                jobs.push(tokio::spawn(async move {
                    let _ = s.stats(&Target::Default).await;
                }));
            }
            for _ in 0..reserved {
                let s = service.clone();
                jobs.push(tokio::spawn(async move {
                    let _ = s.declare_barrier(&Target::Default, barrier(&s, 1)).await;
                }));
            }
            for _ in 0..FEEDER_CONTROL_PERMITS {
                let s = service.clone();
                jobs.push(tokio::spawn(async move {
                    let _ = s.heartbeat(&Target::Default, heartbeat(&s, 1)).await;
                }));
            }
            let bound = SHARED + reserved + FEEDER_CONTROL_PERMITS;
            tokio::time::timeout(Duration::from_secs(5), async {
                while lifecycle.outstanding_jobs() != bound {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
            assert_eq!(
                service.stats(&Target::Default).await.unwrap_err(),
                ServiceError::Busy
            );
            assert_eq!(
                service
                    .declare_barrier(&Target::Default, barrier(&service, 1))
                    .await
                    .unwrap_err(),
                FeederError::LaneBusy(Lane::FeederData)
            );
            assert_eq!(
                service
                    .heartbeat(&Target::Default, heartbeat(&service, 1))
                    .await
                    .unwrap_err(),
                FeederError::LaneBusy(Lane::FeederControl)
            );
            assert_eq!(lifecycle.outstanding_jobs(), bound);
            release_tx.send(()).unwrap();
            holder.join().unwrap();
            for job in jobs {
                job.await.unwrap();
            }
            assert_eq!(lifecycle.outstanding_jobs(), 0);
            assert_eq!(service.permits().available_permits(), SHARED);
            assert_eq!(service.feeder_permits().available_permits(), reserved);
            assert_eq!(
                service.feeder_control_permits().available_permits(),
                FEEDER_CONTROL_PERMITS
            );
        }
    }

    #[tokio::test]
    async fn test_clock_advance_and_lease_expiry_staleness() {
        let _clock_guard = lock_clock_for_test().await;
        reset_clock();
        let limits = knotrel_core::GraphLimits {
            max_nodes: Some(100),
            max_edges: Some(100),
        };
        let lifecycle = Lifecycle::ready();
        let config = crate::ServerConfig::default().with_mode(ServerMode::SourceManaged);
        let service = Service::with_config(
            ConnectivityGraph::with_limits(EngineConfig::CompactBfs, limits),
            32,
            lifecycle.clone(),
            &config,
        );
        assert_eq!(service.info().mode, Some("source_managed"));

        let inst_id = service.instance_id().to_string();
        service
            .register_session(
                &Target::Default,
                SessionRequest {
                    instance_id: inst_id.clone(),
                    feeder_session_id: "sess-1".into(),
                    feeder_epoch: 1,
                    lease_duration_ms: 10_000,
                },
            )
            .await
            .unwrap();

        // Seed generation 1 in Ready
        {
            let mut state = service.graph.raw_write();
            state.sync.fields_mut_for_test().generation = 1;
            state.sync.fields_mut_for_test().status = SyncStatus::Ready;
            state.sync.fields_mut_for_test().applied_delivery_sequence = 10;
            state.sync.fields_mut_for_test().source_position = Some("pos-10".into());
        }
        service.set_sync_status_for_test(SyncStatus::Ready);

        assert!(!service.is_lease_expired());
        assert_eq!(service.sync_status(), SyncStatus::Ready);

        // Advance mock monotonic clock past the 10s lease
        advance_clock(Duration::from_millis(10_001));

        assert!(service.is_lease_expired());
        // Lock-free mark stale using observed publication
        let word = service.published_readiness_word();
        assert!(service.try_mark_stale_from_expired_lease(word));
        assert_eq!(service.sync_status(), SyncStatus::Stale);

        // Heartbeat renewal: extends deadline but returns and preserves Stale
        let hb_res = service
            .heartbeat(
                &Target::Default,
                HeartbeatRequest {
                    instance_id: inst_id.clone(),
                    feeder_session_id: "sess-1".into(),
                    feeder_epoch: 1,
                },
            )
            .await
            .unwrap();
        assert_eq!(hb_res.status, SyncStatus::Stale);
        assert_eq!(service.sync_status(), SyncStatus::Stale);
        assert!(!service.is_lease_expired());

        // Barrier with expired epoch 1 is fenced
        let barrier_err = service
            .declare_barrier(
                &Target::Default,
                BarrierRequest {
                    instance_id: inst_id.clone(),
                    graph_id: "default".into(),
                    generation: 1,
                    feeder_session_id: "sess-1".into(),
                    feeder_epoch: 1,
                    barrier_delivery_sequence: 10,
                    barrier_source_position: Some("pos-10".into()),
                },
            )
            .await
            .unwrap_err();
        assert_eq!(barrier_err, FeederError::FencedSession);

        // Feeder registers new epoch 2 to recover synchronization
        let sess2 = service
            .register_session(
                &Target::Default,
                SessionRequest {
                    instance_id: inst_id.clone(),
                    feeder_session_id: "sess-1".into(),
                    feeder_epoch: 2,
                    lease_duration_ms: 10_000,
                },
            )
            .await
            .unwrap();
        assert_eq!(sess2.feeder_epoch, 2);

        // Exact barrier under newly registered epoch 2 restores Ready
        let (barrier_res, _) = service
            .declare_barrier(
                &Target::Default,
                BarrierRequest {
                    instance_id: inst_id.clone(),
                    graph_id: "default".into(),
                    generation: 1,
                    feeder_session_id: "sess-1".into(),
                    feeder_epoch: 2,
                    barrier_delivery_sequence: 10,
                    barrier_source_position: Some("pos-10".into()),
                },
            )
            .await
            .unwrap();
        assert_eq!(barrier_res.result, FeederResult::Synchronized);
        assert_eq!(barrier_res.status, SyncStatus::Ready);
        assert_eq!(service.sync_status(), SyncStatus::Ready);

        reset_clock();
    }

    #[test]
    fn test_published_readiness_packing_roundtrip() {
        for status in [
            SyncStatus::Uninitialized,
            SyncStatus::Loading,
            SyncStatus::CatchingUp,
            SyncStatus::Ready,
            SyncStatus::Stale,
            SyncStatus::Desynchronized,
        ] {
            for seq in [0u16, 1, 42, 65535] {
                for deadline_ms in [0u64, 1, 1000, 10_000_000, 0x0FFF_FFFF_FFFF] {
                    let word = PublishedReadiness::pack(status, seq, deadline_ms);
                    let unpacked = PublishedReadiness::unpack(word);
                    assert_eq!(unpacked.status, status);
                    assert_eq!(unpacked.seq, seq);
                    assert_eq!(unpacked.deadline_millis, deadline_ms);
                }
            }
        }
    }

    #[test]
    fn published_readiness_bit_fields_cover_the_word_without_overlap() {
        let packed = PublishedReadiness::pack(
            SyncStatus::Desynchronized,
            u16::MAX,
            PublishedReadiness::MAX_DEADLINE_MILLIS,
        );
        assert_eq!(
            PublishedReadiness::unpack(packed),
            PublishedReadiness {
                status: SyncStatus::Desynchronized,
                seq: u16::MAX,
                deadline_millis: PublishedReadiness::MAX_DEADLINE_MILLIS,
            }
        );
    }

    /// An engine label that does not come from `EngineConfig::as_str` is a
    /// programming error and fails loudly instead of substituting an engine.
    #[test]
    #[should_panic(expected = "does not come from EngineConfig::as_str")]
    fn unknown_engine_labels_are_never_substituted() {
        let _ = engine_from_label("not-an-engine");
    }

    /// The defensive branch of a lifecycle event on a plain graph still
    /// reports `topology_lifecycle_disabled`.
    #[test]
    fn lifecycle_event_on_a_plain_graph_reports_lifecycle_disabled() {
        let result = lifecycle_event(Err(crate::graph::LifecycleFailure::Unsupported));
        assert_eq!(
            result,
            Err((
                ErrorCode::TopologyLifecycleDisabled,
                crate::api::LIFECYCLE_DISABLED_MESSAGE.to_owned()
            ))
        );
    }

    #[test]
    fn engine_labels_round_trip_for_import_candidates() {
        for engine in [
            EngineConfig::CompactBfs,
            EngineConfig::EulerTour,
            EngineConfig::Hdt,
            EngineConfig::ClusterForest,
        ] {
            assert_eq!(engine_from_label(engine.as_str()), engine);
        }
    }

    #[test]
    fn test_feeder_domain_op_and_dedup_window_edge_cases() {
        use crate::api::{FeederEvent, WireNode};

        // 1. CanonicalOp::from_feeder_event error branches
        let base_event = FeederEvent {
            event_id: "evt-1".into(),
            delivery_sequence: 1,
            prev_delivery_sequence: 0,
            source_position: "1".into(),
            prev_source_position: "0".into(),
            op: "link".into(),
            active: None,
            enabled: None,
            node: None,
            source: None,
            target: None,
        };

        // Link missing source/target
        assert!(canonical_op(&base_event, false).is_err());
        // Link with node
        let mut evt = base_event.clone();
        evt.source = Some(WireNode(1));
        evt.target = Some(WireNode(2));
        evt.node = Some(WireNode(3));
        assert!(canonical_op(&evt, false).is_err());

        // Cut missing source/target
        let mut cut_evt = base_event.clone();
        cut_evt.op = "cut".into();
        assert!(canonical_op(&cut_evt, false).is_err());
        // Cut with node
        cut_evt.source = Some(WireNode(1));
        cut_evt.target = Some(WireNode(2));
        cut_evt.node = Some(WireNode(3));
        assert!(canonical_op(&cut_evt, false).is_err());

        // AddNode missing node
        let mut node_evt = base_event.clone();
        node_evt.op = "add_node".into();
        assert!(canonical_op(&node_evt, false).is_err());
        // AddNode with source
        node_evt.node = Some(WireNode(1));
        node_evt.source = Some(WireNode(1));
        assert!(canonical_op(&node_evt, false).is_err());

        // Progress with node or source
        let mut prog_evt = base_event.clone();
        prog_evt.op = "progress".into();
        assert!(canonical_op(&prog_evt, false).is_ok());
        prog_evt.node = Some(WireNode(1));
        assert!(canonical_op(&prog_evt, false).is_err());

        // Unsupported op
        let mut unk_evt = base_event.clone();
        unk_evt.op = "unsupported".into();
        assert!(canonical_op(&unk_evt, false).is_err());

        // 2. DedupWindow check_sequence and ring replacement
        let mut window = DedupWindow::new(4);
        assert!(matches!(window.check_sequence(1, 0), DedupLookup::Future));
        // Sequence 0 is never committed: outside every window, also before the
        // first applied event of a generation (D1 regression).
        assert!(matches!(window.check_sequence(0, 0), DedupLookup::Evicted));
        assert!(matches!(window.check_sequence(0, 3), DedupLookup::Evicted));
        assert!(matches!(
            window.check_sequence(u64::MAX, 0),
            DedupLookup::Future
        ));
        assert!(matches!(window.check_sequence(5, 2), DedupLookup::Future));

        // Record entries and test eviction lookup
        window.record(DedupEntry {
            event_id: "e1".into(),
            delivery_sequence: 1,
            canonical_op: CanonicalOp::AddNode { node: 1 },
            source_position: "1".into(),
            changed: true,
        });
        assert!(window.contains_event_id("e1"));
        assert!(matches!(
            window.check_sequence(1, 1),
            DedupLookup::InWindow(_)
        ));
        assert!(matches!(window.check_sequence(5, 10), DedupLookup::Evicted));

        // Overwrite slot in ring
        window.record(DedupEntry {
            event_id: "e5".into(),
            delivery_sequence: 5,
            canonical_op: CanonicalOp::AddNode { node: 5 },
            source_position: "5".into(),
            changed: true,
        });
        assert!(!window.contains_event_id("e1"));
        assert!(window.contains_event_id("e5"));

        // 3. percent_decode_position error branches
        assert_eq!(percent_decode_position("%"), None);
        assert_eq!(percent_decode_position("%A"), None);
        assert_eq!(percent_decode_position("%ZZ"), None);

        // 4. FeederError from ServiceError
        for lane in [Lane::FeederData, Lane::FeederControl] {
            assert_eq!(
                FeederError::from_service(ServiceError::Busy, lane),
                FeederError::LaneBusy(lane)
            );
            assert_eq!(
                FeederError::from_service(ServiceError::Unavailable, lane),
                FeederError::Unavailable
            );
        }
    }

    #[tokio::test]
    async fn test_service_feeder_validation_error_paths() {
        let _clock_guard = lock_clock_for_test().await;
        use crate::ServerConfig;
        use crate::api::{FeederEvent, WireNode};

        let lifecycle = Lifecycle::ready();
        let config_sm = ServerConfig::default().with_mode(ServerMode::SourceManaged);
        let service_sm = Service::with_config(
            ConnectivityGraph::default(),
            2,
            lifecycle.clone(),
            &config_sm,
        );

        let config_standalone = ServerConfig::default().with_mode(ServerMode::Standalone);
        let service_standalone = Service::with_config(
            ConnectivityGraph::default(),
            2,
            lifecycle.clone(),
            &config_standalone,
        );

        // ModeMismatch on standalone
        let sess_req = SessionRequest {
            instance_id: service_standalone.instance_id().to_string(),
            feeder_session_id: "s1".into(),
            feeder_epoch: 1,
            lease_duration_ms: 5000,
        };
        assert!(matches!(
            service_standalone
                .register_session(&Target::Default, sess_req.clone())
                .await,
            Err(FeederError::ModeMismatch)
        ));

        let hb_req = HeartbeatRequest {
            instance_id: service_standalone.instance_id().to_string(),
            feeder_session_id: "s1".into(),
            feeder_epoch: 1,
        };
        assert!(matches!(
            service_standalone
                .heartbeat(&Target::Default, hb_req.clone())
                .await,
            Err(FeederError::ModeMismatch)
        ));

        // Stale instance_id
        let mut stale_sess = sess_req.clone();
        stale_sess.instance_id = "wrong-inst".into();
        assert!(matches!(
            service_sm
                .register_session(&Target::Default, stale_sess)
                .await,
            Err(FeederError::StaleInstanceId(_))
        ));

        let mut stale_hb = hb_req.clone();
        stale_hb.instance_id = "wrong-inst".into();
        assert!(matches!(
            service_sm.heartbeat(&Target::Default, stale_hb).await,
            Err(FeederError::StaleInstanceId(_))
        ));

        // Invalid lease duration
        let mut bad_lease = sess_req.clone();
        bad_lease.instance_id = service_sm.instance_id().to_string();
        bad_lease.lease_duration_ms = 500; // < 1000
        assert!(matches!(
            service_sm
                .register_session(&Target::Default, bad_lease.clone())
                .await,
            Err(FeederError::InvalidLeaseDuration)
        ));
        bad_lease.lease_duration_ms = 70_000; // > 60000
        assert!(matches!(
            service_sm
                .register_session(&Target::Default, bad_lease)
                .await,
            Err(FeederError::InvalidLeaseDuration)
        ));

        // Register valid session on source_managed
        let mut valid_sess = sess_req;
        valid_sess.instance_id = service_sm.instance_id().to_string();
        assert!(
            service_sm
                .register_session(&Target::Default, valid_sess)
                .await
                .is_ok()
        );

        // declare_gap on uninitialized graph (generation == 0)
        let gap_req = GapRequest {
            instance_id: service_sm.instance_id().to_string(),
            graph_id: "default".into(),
            generation: 1,
            feeder_session_id: "s1".into(),
            feeder_epoch: 1,
            failed_delivery_sequence: 1,
            reason: Some("gap".into()),
        };
        assert!(matches!(
            service_sm
                .declare_gap(&Target::Default, gap_req.clone())
                .await,
            Err(FeederError::GraphUninitialized)
        ));

        // apply_events on uninitialized graph
        let make_events_req = |events: Vec<FeederEvent>| FeederEventsRequest {
            instance_id: service_sm.instance_id().to_string(),
            graph_id: "default".into(),
            generation: 1,
            source_id: "src1".into(),
            source_epoch: "ep1".into(),
            feeder_session_id: "s1".into(),
            feeder_epoch: 1,
            events,
        };

        let evt = FeederEvent {
            event_id: "e1".into(),
            delivery_sequence: 1,
            prev_delivery_sequence: 0,
            source_position: "1".into(),
            prev_source_position: "0".into(),
            op: "add_node".into(),
            active: None,
            enabled: None,
            node: Some(WireNode(1)),
            source: None,
            target: None,
        };

        assert!(matches!(
            service_sm
                .apply_events(&Target::Default, make_events_req(vec![evt.clone()]))
                .await,
            Err(FeederError::GraphUninitialized)
        ));

        // Seed generation = 1 so apply_events passes the generation check
        service_sm.seed_generation_for_test(1);

        // Events limits validation: oversized
        assert!(matches!(
            service_sm
                .apply_events(
                    &Target::Default,
                    make_events_req(vec![evt.clone(); crate::MAX_BATCH_OPERATIONS + 1])
                )
                .await,
            Err(FeederError::InvalidRequest(_))
        ));

        // Long fields in event
        let mut long_pos_evt = evt.clone();
        long_pos_evt.source_position = "x".repeat(257);
        assert!(matches!(
            service_sm
                .apply_events(&Target::Default, make_events_req(vec![long_pos_evt]))
                .await,
            Err(FeederError::InvalidRequest(_))
        ));

        let mut long_prev_evt = evt.clone();
        long_prev_evt.prev_source_position = "x".repeat(257);
        assert!(matches!(
            service_sm
                .apply_events(&Target::Default, make_events_req(vec![long_prev_evt]))
                .await,
            Err(FeederError::InvalidRequest(_))
        ));

        let mut long_id_evt = evt.clone();
        long_id_evt.event_id = "x".repeat(65);
        assert!(matches!(
            service_sm
                .apply_events(&Target::Default, make_events_req(vec![long_id_evt]))
                .await,
            Err(FeederError::InvalidRequest(_))
        ));

        // Unavailable service check
        service_sm.mark_unavailable_for_test();
        assert!(matches!(
            service_sm.declare_gap(&Target::Default, gap_req).await,
            Err(FeederError::Unavailable)
        ));
        assert!(matches!(
            service_sm
                .apply_events(&Target::Default, make_events_req(vec![evt]))
                .await,
            Err(FeederError::Unavailable)
        ));
    }

    #[tokio::test]
    async fn test_service_import_validation_and_candidate_limits() {
        let _clock_guard = lock_clock_for_test().await;
        use crate::ServerConfig;
        use axum::body::Bytes;
        use knotrel_core::GraphLimits;

        let lifecycle = Lifecycle::ready();
        let limits = GraphLimits {
            max_nodes: Some(5),
            max_edges: Some(1),
        };
        let config = ServerConfig::default()
            .with_mode(ServerMode::SourceManaged)
            .with_graph_limits(limits);
        let service = Service::with_config(
            ConnectivityGraph::with_limits(knotrel_core::EngineConfig::default(), limits),
            2,
            lifecycle.clone(),
            &config,
        );

        // Register session so session check passes
        let inst = service.instance_id().to_string();
        let sess_req = SessionRequest {
            instance_id: inst.clone(),
            feeder_session_id: "s1".into(),
            feeder_epoch: 1,
            lease_duration_ms: 10000,
        };
        service
            .register_session(&Target::Default, sess_req)
            .await
            .unwrap();

        let base_import = |inst_id: &str, graph: &str, nodes: &str, edges: &str| {
            format!(
                r#"{{"instance_id":"{inst_id}","graph_id":"{graph}","source_id":"s1","source_epoch":"1","source_position":"0","feeder_session_id":"s1","feeder_epoch":1,"mode":"create_only","nodes":{nodes},"edges":{edges}}}"#
            )
        };

        // 1. Instance ID mismatch in import
        let permit = service.acquire_import_permit().unwrap();
        let body_mismatch = base_import("wrong", "default", "[]", "[]");
        let err = service
            .import(&Target::Default, permit, Bytes::from(body_mismatch), None)
            .await
            .unwrap_err();
        assert!(matches!(err, FeederError::StaleInstanceId(_)));

        // 2. Graph ID != "default"
        let permit = service.acquire_import_permit().unwrap();
        let body_graph = base_import(&inst, "other", "[]", "[]");
        let err = service
            .import(&Target::Default, permit, Bytes::from(body_graph), None)
            .await
            .unwrap_err();
        assert!(matches!(err, FeederError::InvalidGraphId(_)));

        // 3. Node limit exceeded in candidate
        let permit = service.acquire_import_permit().unwrap();
        let body_nodes = base_import(&inst, "default", r#"["1","2","3","4","5","6"]"#, "[]");
        let err = service
            .import(&Target::Default, permit, Bytes::from(body_nodes), None)
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            FeederError::Domain(ErrorCode::NodeLimitExceeded, _)
        ));

        // 4. Edge self loop in candidate
        let permit = service.acquire_import_permit().unwrap();
        let body_self_loop = base_import(
            &inst,
            "default",
            r#"["1"]"#,
            r#"[{"source":"1","target":"1"}]"#,
        );
        let err = service
            .import(&Target::Default, permit, Bytes::from(body_self_loop), None)
            .await
            .unwrap_err();
        assert!(matches!(err, FeederError::Domain(ErrorCode::SelfLoop, _)));

        // 5. Edge limit exceeded in candidate
        let permit = service.acquire_import_permit().unwrap();
        let body_edges = base_import(
            &inst,
            "default",
            r#"["1","2","3"]"#,
            r#"[{"source":"1","target":"2"},{"source":"2","target":"3"}]"#,
        );
        let err = service
            .import(&Target::Default, permit, Bytes::from(body_edges), None)
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            FeederError::Domain(ErrorCode::EdgeLimitExceeded, _)
        ));
    }

    #[tokio::test]
    async fn test_service_uncovered_branches_and_edge_cases() {
        let _clock_guard = lock_clock_for_test().await;
        use crate::api::FeederEvent;
        use knotrel_core::ConnectivityGraph;
        let lifecycle = Lifecycle::ready();
        let config = crate::ServerConfig::default().with_mode(ServerMode::SourceManaged);
        let service =
            Service::with_config(ConnectivityGraph::default(), 2, lifecycle.clone(), &config);

        // 1. DedupWindow ring wrap slot eviction and Evicted on empty/mismatch slot
        let mut dedup = DedupWindow::new(2);
        dedup.record(DedupEntry {
            delivery_sequence: 2,
            event_id: "e2".into(),
            source_position: "2".into(),
            canonical_op: CanonicalOp::AddNode { node: 1 },
            changed: true,
        });
        assert!(matches!(dedup.check_sequence(1, 2), DedupLookup::Evicted));

        dedup.record(DedupEntry {
            delivery_sequence: 4,
            event_id: "e4".into(),
            source_position: "4".into(),
            canonical_op: CanonicalOp::AddNode { node: 2 },
            changed: true,
        });
        assert!(!dedup.contains_event_id("e2"));
        assert!(dedup.contains_event_id("e4"));

        // 2. register_session branch tests:
        let inst = service.instance_id().to_string();
        let sess_req = SessionRequest {
            instance_id: inst.clone(),
            feeder_session_id: "s1".into(),
            feeder_epoch: 2,
            lease_duration_ms: 10000,
        };
        assert!(
            service
                .register_session(&Target::Default, sess_req)
                .await
                .is_ok()
        );

        let fenced_req = SessionRequest {
            instance_id: inst.clone(),
            feeder_session_id: "s1".into(),
            feeder_epoch: 1,
            lease_duration_ms: 10000,
        };
        assert!(matches!(
            service.register_session(&Target::Default, fenced_req).await,
            Err(FeederError::FencedSession)
        ));

        let diff_fenced_req = SessionRequest {
            instance_id: inst.clone(),
            feeder_session_id: "s2".into(),
            feeder_epoch: 2,
            lease_duration_ms: 10000,
        };
        assert!(matches!(
            service
                .register_session(&Target::Default, diff_fenced_req)
                .await,
            Err(FeederError::FencedSession)
        ));

        service.set_published_readiness_for_test(
            SyncStatus::Ready,
            crate::service::now_to_millis() + 60_000,
        );
        let higher_epoch_req = SessionRequest {
            instance_id: inst.clone(),
            feeder_session_id: "s1".into(),
            feeder_epoch: 3,
            lease_duration_ms: 10000,
        };
        assert!(
            service
                .register_session(&Target::Default, higher_epoch_req)
                .await
                .is_ok()
        );
        assert_eq!(service.sync_status(), SyncStatus::Stale);

        // 3. Heartbeat with no session
        let fresh_service =
            Service::with_config(ConnectivityGraph::default(), 2, lifecycle.clone(), &config);
        let hb_req = HeartbeatRequest {
            instance_id: fresh_service.instance_id().to_string(),
            feeder_session_id: "none".into(),
            feeder_epoch: 1,
        };
        assert!(matches!(
            fresh_service.heartbeat(&Target::Default, hb_req).await,
            Err(FeederError::SessionRequired)
        ));

        // 4. apply_events: generation mismatch
        service.seed_generation_for_test(1);
        let dummy_evt = FeederEvent {
            event_id: "e1".into(),
            delivery_sequence: 1,
            prev_delivery_sequence: 0,
            source_position: "1".into(),
            prev_source_position: "0".into(),
            op: "add_node".into(),
            active: None,
            enabled: None,
            node: Some(crate::api::WireNode(1)),
            source: None,
            target: None,
        };
        let make_events_req =
            |req_gen: u64, src: &str, events: Vec<FeederEvent>| FeederEventsRequest {
                instance_id: inst.clone(),
                graph_id: "default".into(),
                generation: req_gen,
                source_id: src.into(),
                source_epoch: "1".into(),
                feeder_session_id: "s1".into(),
                feeder_epoch: 3,
                events,
            };
        assert!(matches!(
            service
                .apply_events(
                    &Target::Default,
                    make_events_req(2, "s1", vec![dummy_evt.clone()])
                )
                .await,
            Err(FeederError::StaleGeneration(_))
        ));

        // 5. execute() in SourceManaged mode under Loading and Desynchronized
        service.set_sync_status_for_test(SyncStatus::Loading);
        let exec_res = service
            .execute(
                &Target::Default,
                vec![Operation::Connected {
                    source: WireNode(1),
                    target: WireNode(2),
                }],
            )
            .await
            .unwrap();
        assert!(matches!(
            exec_res.outcomes[0],
            Outcome::Error {
                code: ErrorCode::Loading,
                ..
            }
        ));

        service.set_sync_status_for_test(SyncStatus::Desynchronized);
        let exec_res = service
            .execute(
                &Target::Default,
                vec![Operation::Connected {
                    source: WireNode(1),
                    target: WireNode(2),
                }],
            )
            .await
            .unwrap();
        assert!(matches!(
            exec_res.outcomes[0],
            Outcome::Error {
                code: ErrorCode::Desynchronized,
                ..
            }
        ));

        // 6. stats() while Loading
        service.seed_generation_for_test(0);
        service.set_sync_status_for_test(SyncStatus::Loading);
        let stats_res = service.stats(&Target::Default).await.unwrap();
        assert_eq!(stats_res.snapshot.sync_status, Some(SyncStatus::Loading));

        // 7. import create_only when generation != 0 -> GraphAlreadyInitialized
        service.seed_generation_for_test(1);
        let permit = service.acquire_import_permit().unwrap();
        let body = format!(
            r#"{{"instance_id":"{inst}","graph_id":"default","source_id":"s1","source_epoch":"1","source_position":"0","feeder_session_id":"s1","feeder_epoch":3,"mode":"create_only","nodes":[],"edges":[]}}"#
        );
        let err = service
            .import(
                &Target::Default,
                permit,
                axum::body::Bytes::from(body),
                None,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, FeederError::GraphAlreadyInitialized));

        // 8. import replace when generation == 0 -> PreconditionFailed
        service.seed_generation_for_test(0);
        let permit = service.acquire_import_permit().unwrap();
        let body_replace = format!(
            r#"{{"instance_id":"{inst}","graph_id":"default","source_id":"s1","source_epoch":"1","source_position":"0","feeder_session_id":"s1","feeder_epoch":3,"mode":"replace","nodes":[],"edges":[]}}"#
        );
        let err = service
            .import(
                &Target::Default,
                permit,
                axum::body::Bytes::from(body_replace.clone()),
                Some("\"gen:1\"".into()),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, FeederError::PreconditionFailed(_)));

        // 9. import replace when if_match is None -> PreconditionFailed
        service.seed_generation_for_test(1);
        let permit = service.acquire_import_permit().unwrap();
        let err = service
            .import(
                &Target::Default,
                permit,
                axum::body::Bytes::from(body_replace),
                None,
            )
            .await
            .unwrap_err();
        assert!(matches!(err, FeederError::PreconditionFailed(_)));

        // 10. Cut self-loop in apply_events (source positions are 1 to 256
        // bytes, so the seeded state carries a non-empty one).
        service
            .graph
            .raw_write()
            .sync
            .fields_mut_for_test()
            .source_position = Some("0".into());
        let cut_self_loop_evt = FeederEvent {
            event_id: "e_cut_loop".into(),
            delivery_sequence: 1,
            prev_delivery_sequence: 0,
            source_position: "1".into(),
            prev_source_position: "0".into(),
            op: "cut".into(),
            active: None,
            enabled: None,
            node: None,
            source: Some(WireNode(1)),
            target: Some(WireNode(1)),
        };
        // Single event returns Err(FeederError::Domain)
        let single_err = service
            .apply_events(
                &Target::Default,
                make_events_req(1, "s1", vec![cut_self_loop_evt.clone()]),
            )
            .await;
        assert!(matches!(
            single_err,
            Err(FeederError::Domain(ErrorCode::SelfLoop, _))
        ));

        // Batch returns PartialFailure
        let valid_evt = FeederEvent {
            event_id: "e_valid".into(),
            delivery_sequence: 1,
            prev_delivery_sequence: 0,
            source_position: "1".into(),
            prev_source_position: "0".into(),
            op: "add_node".into(),
            active: None,
            enabled: None,
            node: Some(WireNode(1)),
            source: None,
            target: None,
        };
        let mut second_evt = cut_self_loop_evt;
        second_evt.delivery_sequence = 2;
        second_evt.prev_delivery_sequence = 1;
        second_evt.prev_source_position = "1".into();
        second_evt.source_position = "2".into();
        let batch_res = service
            .apply_events(
                &Target::Default,
                make_events_req(1, "s1", vec![valid_evt, second_evt]),
            )
            .await
            .unwrap();
        match batch_res {
            crate::service::FeederEventsResult::PartialFailure { failure, .. } => {
                assert_eq!(failure.error.code, ErrorCode::SelfLoop);
            }
            _ => panic!("expected partial failure for self-loop cut in batch"),
        }
    }

    mod graph_counts {
        use super::*;
        use axum::body::{Body, to_bytes};
        use axum::http::Request;
        use tower::ServiceExt;

        fn metrics_config() -> crate::ServerConfig {
            crate::ServerConfig::default().with_metrics_enabled(true)
        }

        fn metrics_router(service: &Service) -> axum::Router {
            crate::build_router_from_service(service.clone(), metrics_config(), Lifecycle::ready())
        }

        async fn scrape_counts(app: &axum::Router) -> (String, String) {
            let response = app
                .clone()
                .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
                .await
                .unwrap();
            let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
            let text = String::from_utf8(bytes.to_vec()).unwrap();
            let sample = |name: &str| {
                text.lines()
                    .find_map(|line| line.strip_prefix(&format!("{name} ")))
                    .unwrap_or_else(|| panic!("missing {name} in {text}"))
                    .to_owned()
            };
            (sample("knotrel_graph_nodes"), sample("knotrel_graph_edges"))
        }

        fn counts(nodes: &str, edges: &str) -> (String, String) {
            (nodes.to_owned(), edges.to_owned())
        }

        #[tokio::test]
        async fn embedded_nonempty_graph_is_reported_at_construction() {
            let mut graph = ConnectivityGraph::default();
            graph.link(1, 2).unwrap();
            graph.link(2, 3).unwrap();
            graph.add_node(9).unwrap();
            let service = Service::with_config(graph, 2, Lifecycle::ready(), &metrics_config());
            assert_eq!(
                scrape_counts(&metrics_router(&service)).await,
                counts("4", "2")
            );
        }

        #[tokio::test]
        async fn disabled_telemetry_publishes_nothing() {
            let service = Service::with_config(
                ConnectivityGraph::default(),
                2,
                Lifecycle::ready(),
                &crate::ServerConfig::default(),
            );
            service
                .execute(&Target::Default, vec![link(1, 2)])
                .await
                .unwrap();
            assert!(service.telemetry().is_none());
        }

        /// Without telemetry the counting branch is skipped and every entry,
        /// including those after a domain error, keeps its outcome.
        #[tokio::test]
        async fn disabled_telemetry_counts_no_outcomes() {
            let service = Service::with_config(
                ConnectivityGraph::default(),
                2,
                Lifecycle::ready(),
                &crate::ServerConfig::default(),
            );
            let result = service
                .execute(&Target::Default, vec![link(1, 2), link(3, 3), link(1, 2)])
                .await
                .unwrap();
            assert!(matches!(
                result.outcomes[..],
                [
                    Outcome::Changed { changed: true },
                    Outcome::Error {
                        code: ErrorCode::SelfLoop,
                        ..
                    },
                    Outcome::Changed { changed: false },
                ]
            ));
            assert!(service.telemetry().is_none());
        }

        /// The worker below is a real `run` job paused inside its locked
        /// region; `try_lock` proves the lock is held while the scrape completes.
        #[tokio::test]
        async fn scrape_completes_while_a_worker_holds_the_graph_lock() {
            let service = Service::with_config(
                ConnectivityGraph::default(),
                2,
                Lifecycle::ready(),
                &metrics_config(),
            );
            let app = metrics_router(&service);
            let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let worker = tokio::spawn({
                let service = service.clone();
                async move {
                    service
                        .run(
                            JobKind::Operation,
                            JobEffect::MayChangeState,
                            move |state| {
                                state.apply(link(1, 2));
                                locked_tx.send(()).unwrap();
                                let _ = release_rx.recv();
                            },
                        )
                        .await
                }
            });
            locked_rx.await.unwrap();
            assert!(service.graph.try_raw_write().is_none());

            let scraped = tokio::time::timeout(Duration::from_secs(5), scrape_counts(&app))
                .await
                .expect("scrape must not wait for the graph lock");
            assert_eq!(scraped, counts("0", "0"));
            assert!(service.graph.try_raw_write().is_none());

            release_tx.send(()).unwrap();
            worker.await.unwrap().unwrap();
            assert_eq!(scrape_counts(&app).await, counts("2", "1"));
        }
    }

    /// Rejection and desynchronization accounting reached only through
    /// direct state set-up: an expired lease and disabled telemetry.
    mod feeder_rejection_counts {
        use super::*;
        use crate::metrics::{Desynchronization, FeederRejection};

        fn seeded(metrics: bool, lease: Option<Instant>) -> Service {
            let config = crate::ServerConfig::default()
                .with_mode(ServerMode::SourceManaged)
                .with_metrics_enabled(metrics);
            let service =
                Service::with_config(ConnectivityGraph::default(), 2, Lifecycle::ready(), &config);
            {
                let mut state = service.graph.raw_write();
                state.sync.fields_mut_for_test().generation = 1;
                state.sync.fields_mut_for_test().source_id = Some("pg-1".into());
                state.sync.fields_mut_for_test().source_epoch = Some("ep-1".into());
                state.sync.fields_mut_for_test().source_position = Some("p-0".into());
                state.sync.fields_mut_for_test().feeder_session_id = Some("s".into());
                state.sync.fields_mut_for_test().feeder_epoch = 1;
                state.sync.fields_mut_for_test().lease_deadline = lease;
            }
            service.set_sync_status_for_test(SyncStatus::CatchingUp);
            service
        }

        fn gap(service: &Service) -> crate::api::GapRequest {
            crate::api::GapRequest {
                instance_id: service.instance_id().to_owned(),
                graph_id: "default".into(),
                generation: 1,
                feeder_session_id: "s".into(),
                feeder_epoch: 1,
                failed_delivery_sequence: 1,
                reason: None,
            }
        }

        #[tokio::test]
        async fn expired_lease_is_one_rejection_without_a_transition() {
            let _clock = lock_clock_for_test().await;
            let expired = monotonic_now()
                .checked_sub(Duration::from_millis(1))
                .unwrap();
            let service = seeded(true, Some(expired));
            let result = service.declare_gap(&Target::Default, gap(&service)).await;
            assert!(matches!(result, Err(FeederError::LeaseExpired)));
            let telemetry = service.telemetry().unwrap();
            for code in FeederRejection::ALL {
                let expected = u64::from(code == FeederRejection::LeaseExpired);
                assert_eq!(telemetry.feeder_rejection_count(code), expected, "{code:?}");
            }
            for cause in Desynchronization::ALL {
                assert_eq!(telemetry.desynchronization_count(cause), 0, "{cause:?}");
            }
        }

        /// Without telemetry nothing is counted and the gap still transitions.
        #[tokio::test]
        async fn disabled_telemetry_keeps_rejections_and_transitions() {
            let lease = monotonic_now() + Duration::from_secs(60);
            let service = seeded(false, Some(lease));
            assert!(service.telemetry().is_none());
            service
                .declare_gap(&Target::Default, gap(&service))
                .await
                .unwrap();
            assert_eq!(
                service.graph.raw_write().sync.status(),
                SyncStatus::Desynchronized
            );
            let result = service.declare_gap(
                &Target::Default,
                crate::api::GapRequest {
                    generation: 7,
                    ..gap(&service)
                },
            );
            assert!(matches!(result.await, Err(FeederError::StaleGeneration(_))));
            assert!(service.telemetry().is_none());
        }
    }

    /// Timing-boundary proofs. Each test advances the `cfg(test)` timing
    /// clock by `STEP` at one controlled point and checks which phase absorbs
    /// it; real elapsed time in these tests is far below `STEP`.
    mod job_timing {
        use super::*;
        use crate::metrics::{JobKind, advance_timing};
        use axum::body::{Body, to_bytes};
        use axum::http::Request;
        use tower::ServiceExt;

        /// Serializes tests that move the shared timing clock.
        pub(super) static CLOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        const STEP: Duration = Duration::from_secs(5);
        const PHASES: [&str; 3] = [
            "knotrel_graph_job_queue_seconds",
            "knotrel_graph_lock_wait_seconds",
            "knotrel_graph_job_execution_seconds",
        ];

        fn metrics_config() -> crate::ServerConfig {
            crate::ServerConfig::default().with_metrics_enabled(true)
        }

        fn timed_service(lifecycle: Lifecycle) -> Service {
            Service::with_config(
                ConnectivityGraph::default(),
                4,
                lifecycle,
                &metrics_config(),
            )
        }

        /// `(count, sum)` of the queue, lock-wait and execution histograms for `kind`.
        async fn phases(service: &Service, kind: &str) -> [(u64, f64); 3] {
            let app = crate::build_router_from_service(
                service.clone(),
                metrics_config(),
                Lifecycle::ready(),
            );
            let response = app
                .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
                .await
                .unwrap();
            let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
            let text = String::from_utf8(bytes.to_vec()).unwrap();
            let read = |name: String| -> f64 {
                let prefix = format!("{name}{{kind=\"{kind}\"}} ");
                text.lines()
                    .find_map(|line| line.strip_prefix(&prefix))
                    .unwrap_or_else(|| panic!("missing {prefix} in {text}"))
                    .parse()
                    .unwrap()
            };
            PHASES.map(|phase| {
                (
                    read(format!("{phase}_count")) as u64,
                    read(format!("{phase}_sum")),
                )
            })
        }

        fn absorbed(phase: (u64, f64)) -> bool {
            phase.0 == 1 && phase.1 >= STEP.as_secs_f64()
        }

        fn excluded(phase: (u64, f64)) -> bool {
            phase.0 == 1 && phase.1 < STEP.as_secs_f64()
        }

        #[tokio::test]
        async fn execution_spans_work_under_the_graph_lock() {
            let _clock = CLOCK.lock().await;
            let service = timed_service(Lifecycle::ready());
            service
                .run(JobKind::Operation, JobEffect::MayChangeState, |_| {
                    advance_timing(STEP)
                })
                .await
                .unwrap();
            let [queue, lock_wait, execution] = phases(&service, "operation").await;
            assert!(excluded(queue), "{queue:?}");
            assert!(excluded(lock_wait), "{lock_wait:?}");
            assert!(absorbed(execution), "{execution:?}");
        }

        #[tokio::test]
        async fn panicking_work_records_execution_until_unwinding_releases_the_lock() {
            let _clock = CLOCK.lock().await;
            let service = timed_service(Lifecycle::ready());
            let result = service
                .run(JobKind::Batch, JobEffect::MayChangeState, |_| {
                    advance_timing(STEP);
                    panic!("injected worker panic");
                })
                .await;
            assert!(matches!(result, Err(ServiceError::Unavailable)));
            let [queue, lock_wait, execution] = phases(&service, "batch").await;
            assert!(excluded(queue), "{queue:?}");
            assert!(excluded(lock_wait), "{lock_wait:?}");
            assert!(absorbed(execution), "{execution:?}");
        }

        #[tokio::test]
        async fn worker_rejection_under_the_lock_is_timed_and_admission_rejection_is_not() {
            let service = timed_service(Lifecycle::ready());
            service.graph.set_failure_mark_for_test();
            assert!(matches!(
                service.execute(&Target::Default, vec![add(1)]).await,
                Err(ServiceError::Unavailable)
            ));
            assert!(matches!(
                service.execute(&Target::Default, vec![add(1)]).await,
                Err(ServiceError::Unavailable)
            ));
            let observed = phases(&service, "batch").await.map(|phase| phase.0);
            assert_eq!(observed, [1, 1, 1]);
        }

        /// The worker holds the graph lock inside `work` while the scrape
        /// completes. Queue time is already recorded; lock wait and execution
        /// are recorded only after the lock is released.
        #[tokio::test]
        async fn scrape_completes_while_a_timed_worker_holds_the_graph_lock() {
            let service = timed_service(Lifecycle::ready());
            let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let worker = tokio::spawn({
                let service = service.clone();
                async move {
                    service
                        .run(JobKind::Stats, JobEffect::ReadOnly, move |_| {
                            locked_tx.send(()).unwrap();
                            let _ = release_rx.recv();
                        })
                        .await
                }
            });
            locked_rx.await.unwrap();
            assert!(service.graph.try_raw_write().is_none());
            let observed = tokio::time::timeout(Duration::from_secs(5), phases(&service, "stats"))
                .await
                .expect("scrape must not wait for the graph lock")
                .map(|phase| phase.0);
            assert_eq!(observed, [1, 0, 0]);
            assert!(service.graph.try_raw_write().is_none());

            release_tx.send(()).unwrap();
            worker.await.unwrap().unwrap();
            let observed = phases(&service, "stats").await.map(|phase| phase.0);
            assert_eq!(observed, [1, 1, 1]);
        }

        #[cfg(feature = "test-support")]
        #[tokio::test]
        async fn execution_ends_when_the_graph_lock_is_released() {
            let _clock = CLOCK.lock().await;
            let lifecycle = Lifecycle::ready();
            let service = timed_service(lifecycle.clone());
            let mut pause = lifecycle.pause_next_worker_after_lock();
            let worker = tokio::spawn({
                let service = service.clone();
                async move { service.execute_operation(&Target::Default, add(1)).await }
            });
            pause.wait_started().await;
            advance_timing(STEP);
            pause.release();
            worker.await.unwrap().unwrap();
            for phase in phases(&service, "operation").await {
                assert!(excluded(phase), "{phase:?}");
            }
        }

        #[cfg(feature = "test-support")]
        #[tokio::test]
        async fn queue_ends_and_lock_wait_starts_around_the_pre_lock_hook() {
            let _clock = CLOCK.lock().await;
            let lifecycle = Lifecycle::ready();
            let service = timed_service(lifecycle.clone());
            let mut pause = lifecycle.pause_next_worker();
            let worker = tokio::spawn({
                let service = service.clone();
                async move { service.stats(&Target::Default).await }
            });
            pause.wait_started().await;
            advance_timing(STEP);
            pause.release();
            worker.await.unwrap().unwrap();
            for phase in phases(&service, "stats").await {
                assert!(excluded(phase), "{phase:?}");
            }
        }

        #[cfg(feature = "test-support")]
        #[tokio::test]
        async fn lock_wait_spans_the_lock_request_until_acquisition() {
            let _clock = CLOCK.lock().await;
            let lifecycle = Lifecycle::ready();
            let service = timed_service(lifecycle.clone());
            let graph = service.graph.clone();
            let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let holder = std::thread::spawn(move || {
                let _guard = graph.raw_write();
                locked_tx.send(()).unwrap();
                let _ = release_rx.recv();
            });
            locked_rx.await.unwrap();
            let mut pause = lifecycle.pause_next_lock_request();
            let worker = tokio::spawn({
                let service = service.clone();
                async move { service.execute_operation(&Target::Default, add(1)).await }
            });
            pause.wait_started().await;
            advance_timing(STEP);
            pause.release();
            release_tx.send(()).unwrap();
            holder.join().unwrap();
            worker.await.unwrap().unwrap();
            let [queue, lock_wait, execution] = phases(&service, "operation").await;
            assert!(excluded(queue), "{queue:?}");
            assert!(absorbed(lock_wait), "{lock_wait:?}");
            assert!(excluded(execution), "{execution:?}");
        }

        /// One blocking thread: the second job waits in Tokio's blocking
        /// queue until the first, paused before its lock request, finishes.
        #[cfg(feature = "test-support")]
        #[test]
        fn queue_spans_submission_until_the_worker_starts() {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .max_blocking_threads(1)
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let _clock = CLOCK.lock().await;
                let lifecycle = Lifecycle::ready();
                let service = timed_service(lifecycle.clone());
                let mut pause = lifecycle.pause_next_worker();
                let first = tokio::spawn({
                    let service = service.clone();
                    async move { service.stats(&Target::Default).await }
                });
                pause.wait_started().await;
                let second = tokio::spawn({
                    let service = service.clone();
                    async move { service.execute_operation(&Target::Default, add(1)).await }
                });
                // Single-threaded runtime: once the permit is taken, the
                // second caller has submitted its job and is awaiting it.
                while service.permits().available_permits() != 2 {
                    tokio::task::yield_now().await;
                }
                advance_timing(STEP);
                pause.release();
                first.await.unwrap().unwrap();
                second.await.unwrap().unwrap();
                for phase in phases(&service, "stats").await {
                    assert!(excluded(phase), "{phase:?}");
                }
                let [queue, lock_wait, execution] = phases(&service, "operation").await;
                assert!(absorbed(queue), "{queue:?}");
                assert!(excluded(lock_wait), "{lock_wait:?}");
                assert!(excluded(execution), "{execution:?}");
            });
        }
    }

    /// Lease-remaining and last-applied-age gauges, driven through the
    /// production router. Tests that move the shared lease clock hold its lock
    /// and reset it on entry and on drop, including after a failed assertion.
    mod feeder_activity {
        use super::*;
        use axum::body::{Body, to_bytes};
        use axum::http::{Request, StatusCode, header};
        use serde_json::{Value, json};
        use tower::ServiceExt;

        const LEASE: &str = "knotrel_feeder_lease_remaining_seconds";
        const AGE: &str = "knotrel_feeder_last_applied_age_seconds";
        const STEP: Duration = Duration::from_secs(10);

        struct Clock(#[allow(dead_code)] tokio::sync::MutexGuard<'static, ()>);

        impl Clock {
            async fn lock() -> Self {
                let guard = lock_clock_for_test().await;
                reset_clock();
                Self(guard)
            }
        }

        impl Drop for Clock {
            fn drop(&mut self) {
                reset_clock();
            }
        }

        struct App {
            service: Service,
            lifecycle: Lifecycle,
            router: axum::Router,
            instance: String,
        }

        fn app_with(config: crate::ServerConfig) -> App {
            let lifecycle = Lifecycle::ready();
            let service =
                Service::with_config(ConnectivityGraph::default(), 4, lifecycle.clone(), &config);
            let router =
                crate::build_router_from_service(service.clone(), config, lifecycle.clone());
            let instance = service.instance_id().to_owned();
            App {
                service,
                lifecycle,
                router,
                instance,
            }
        }

        fn source_managed() -> crate::ServerConfig {
            crate::ServerConfig::default()
                .with_mode(ServerMode::SourceManaged)
                .with_metrics_enabled(true)
        }

        impl App {
            async fn post(&self, path: &str, if_match: Option<&str>, body: Value) -> StatusCode {
                let mut request = Request::post(path)
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("x-knotrel-instance-id", &self.instance);
                if let Some(etag) = if_match {
                    request = request.header(header::IF_MATCH, etag);
                }
                self.router
                    .clone()
                    .oneshot(request.body(Body::from(body.to_string())).unwrap())
                    .await
                    .unwrap()
                    .status()
            }

            async fn get(&self, path: &str) -> (StatusCode, String) {
                let response = self
                    .router
                    .clone()
                    .oneshot(Request::get(path).body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                let status = response.status();
                let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
                (status, String::from_utf8(bytes.to_vec()).unwrap())
            }

            /// `(lease remaining, last-applied age)` from one scrape.
            async fn gauges(&self) -> (Option<f64>, Option<f64>) {
                let (status, text) = self.get("/metrics").await;
                assert_eq!(status, StatusCode::OK);
                let sample = |name: &str| {
                    text.lines()
                        .find_map(|line| line.strip_prefix(&format!("{name} ")))
                        .map(|value| value.parse().unwrap())
                };
                (sample(LEASE), sample(AGE))
            }

            async fn age(&self) -> f64 {
                self.gauges().await.1.expect("age series present")
            }

            async fn lease(&self) -> f64 {
                self.gauges().await.0.expect("lease series present")
            }

            async fn session(&self, id: &str, epoch: u64, lease_ms: u64) -> StatusCode {
                let body = json!({
                    "instance_id": self.instance,
                    "feeder_session_id": id,
                    "feeder_epoch": epoch,
                    "lease_duration_ms": lease_ms,
                });
                self.post("/v1/feeder/session", None, body).await
            }

            async fn heartbeat(&self) -> StatusCode {
                let body = json!({
                    "instance_id": self.instance,
                    "feeder_session_id": "s",
                    "feeder_epoch": 1,
                });
                self.post("/v1/feeder/heartbeat", None, body).await
            }

            async fn import(&self, mode: &str, if_match: Option<&str>) -> StatusCode {
                let body = json!({
                    "mode": mode,
                    "instance_id": self.instance,
                    "graph_id": "default",
                    "source_id": "pg-1",
                    "source_epoch": "ep-1",
                    "source_position": "p-0",
                    "feeder_session_id": "s",
                    "feeder_epoch": 1,
                    "nodes": ["1", "2"],
                    "edges": [],
                });
                self.post("/v1/feeder/import", if_match, body).await
            }

            async fn events(&self, events: Value) -> StatusCode {
                let body = json!({
                    "instance_id": self.instance,
                    "graph_id": "default",
                    "generation": 1,
                    "feeder_session_id": "s",
                    "feeder_epoch": 1,
                    "source_id": "pg-1",
                    "source_epoch": "ep-1",
                    "events": events,
                });
                self.post("/v1/feeder/events", None, body).await
            }

            async fn bootstrap(&self) {
                assert_eq!(self.session("s", 1, 60_000).await, StatusCode::OK);
                assert_eq!(self.import("create_only", None).await, StatusCode::CREATED);
            }

            /// Renews the lease, then lets `STEP` pass.
            async fn idle(&self) {
                assert_eq!(self.heartbeat().await, StatusCode::OK);
                advance_clock(STEP);
            }

            async fn wait_idle(&self) {
                tokio::time::timeout(Duration::from_secs(5), async {
                    while self.lifecycle.outstanding_jobs() != 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
            }

            /// Starts a real read-only job that holds the graph lock until
            /// the returned sender is used or dropped.
            async fn hold_graph_lock(
                &self,
            ) -> (
                std::sync::mpsc::Sender<()>,
                tokio::task::JoinHandle<Result<(), ServiceError>>,
            ) {
                let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
                let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
                let holder = tokio::spawn({
                    let service = self.service.clone();
                    async move {
                        service
                            .run(JobKind::Stats, JobEffect::ReadOnly, move |_| {
                                locked_tx.send(()).unwrap();
                                let _ = release_rx.recv();
                            })
                            .await
                    }
                });
                locked_rx.await.unwrap();
                assert!(self.service.graph.try_raw_write().is_none());
                (release_tx, holder)
            }
        }

        fn event(seq: u64, fields: Value) -> Value {
            let mut event = json!({
                "event_id": format!("e-{seq}"),
                "delivery_sequence": seq,
                "prev_delivery_sequence": seq - 1,
                "source_position": format!("p-{seq}"),
                "prev_source_position": format!("p-{}", seq - 1),
            });
            event
                .as_object_mut()
                .unwrap()
                .extend(fields.as_object().unwrap().clone());
            event
        }

        fn link(seq: u64, source: &str, target: &str) -> Value {
            event(
                seq,
                json!({"op": "link", "source": source, "target": target}),
            )
        }

        fn reset(age: f64) -> bool {
            age < STEP.as_secs_f64()
        }

        fn kept(age: f64) -> bool {
            age >= STEP.as_secs_f64()
        }

        /// Publishes `deadline` through the production readiness word, as
        /// a feeder worker does under the graph lock, with status `Ready`
        /// and an active session `s`/1.
        fn publish_deadline(service: &Service, deadline: Instant) {
            let mut state = service.graph.raw_write();
            state.sync.fields_mut_for_test().feeder_session_id = Some("s".into());
            state.sync.fields_mut_for_test().feeder_epoch = 1;
            state.sync.fields_mut_for_test().lease_deadline = Some(deadline);
            state.sync.fields_mut_for_test().status = SyncStatus::Ready;
            let word = state.current_readiness_word();
            service.published_readiness.store(word, Ordering::Release);
        }

        /// Outside the deadline millisecond the gauge's sign agrees with
        /// every expiry check: `/ready`, `Service::is_lease_expired` (both
        /// on published whole milliseconds) and the worker's unrounded
        /// `is_lease_expired_internal` and `validate_session_and_lease`.
        #[tokio::test]
        async fn lease_sign_matches_every_expiry_check_outside_the_deadline_millisecond() {
            let _clock = Clock::lock().await;
            let app = app_with(source_managed());

            publish_deadline(&app.service, monotonic_now() + Duration::from_secs(60));
            let lease = app.lease().await;
            assert!(lease > 59.0 && lease <= 60.0, "{lease}");
            assert_eq!(app.get("/ready").await.0, StatusCode::OK);
            assert!(!app.service.is_lease_expired());
            {
                let mut state = app.service.graph.raw_write();
                assert!(!state.sync.lease_expired(monotonic_now()));
                assert!(state.validate_session_and_lease("s", 1).is_ok());
            }

            publish_deadline(&app.service, monotonic_now());
            // Whole-millisecond steps: `now_millis` is at least
            // `deadline_millis + 2` and the unrounded now is past the deadline.
            advance_clock(Duration::from_millis(2));
            let lease = app.lease().await;
            assert!(lease <= -0.002 && lease > -1.0, "{lease}");
            assert_eq!(app.get("/ready").await.0, StatusCode::SERVICE_UNAVAILABLE);
            assert!(app.service.is_lease_expired());
            let mut state = app.service.graph.raw_write();
            assert!(state.sync.lease_expired(monotonic_now()));
            assert!(matches!(
                state.validate_session_and_lease("s", 1),
                Err(FeederError::LeaseExpired)
            ));
        }

        /// The gauge reads `0` for the whole deadline millisecond
        /// `[D, D + 1 ms)`, where `D` is the deadline truncated as
        /// `current_readiness_word` publishes it. Published readiness still
        /// treats the lease as live there; worker validation, which compares
        /// unrounded instants (`monotonic_now() > deadline`), already
        /// expires it after the exact deadline inside that millisecond.
        #[test]
        fn lease_reads_zero_throughout_the_deadline_millisecond() {
            use crate::metrics::lease_remaining_seconds;
            let at = |micros: u64| *START_INSTANT + Duration::from_micros(micros);
            let deadline = at(5_000_600);
            let deadline_ms = instant_to_millis(deadline);
            assert_eq!(deadline_ms, 5_000);
            assert_eq!(lease_remaining_seconds(0, 5_000), None);
            // (now, gauge, published expiry, worker expiry)
            let cases = [
                (at(4_999_900), 0.001, false, false),
                (at(5_000_000), 0.0, false, false),
                (at(5_000_200), 0.0, false, false),
                (at(5_000_800), 0.0, false, true),
                (at(5_001_000), -0.001, true, true),
                (at(65_000_000), -60.0, true, true),
            ];
            for (now, gauge, published, worker) in cases {
                let now_ms = instant_to_millis(now);
                assert_eq!(lease_remaining_seconds(deadline_ms, now_ms), Some(gauge));
                assert_eq!(now_ms > deadline_ms, published, "{now_ms}");
                assert_eq!(now > deadline, worker, "{now_ms}");
            }
        }

        #[tokio::test]
        async fn standalone_mode_exposes_neither_gauge() {
            let app = app_with(crate::ServerConfig::default().with_metrics_enabled(true));
            let (_, text) = app.get("/metrics").await;
            assert!(!text.contains(LEASE), "{text}");
            assert!(!text.contains(AGE), "{text}");
        }

        #[tokio::test]
        async fn lease_follows_session_heartbeat_takeover_and_expiry_without_renewal() {
            let _clock = Clock::lock().await;
            let app = app_with(source_managed());
            assert_eq!(app.gauges().await, (None, None));

            assert_eq!(app.session("s", 1, 10_000).await, StatusCode::OK);
            let lease = app.lease().await;
            assert!(lease > 9.0 && lease <= 10.0, "{lease}");
            assert_eq!(app.gauges().await.1, None, "a session applies nothing");

            advance_clock(Duration::from_secs(4));
            let lease = app.lease().await;
            assert!(lease > 5.0 && lease <= 6.0, "{lease}");
            assert_eq!(app.heartbeat().await, StatusCode::OK);
            let lease = app.lease().await;
            assert!(lease > 9.0 && lease <= 10.0, "{lease}");

            assert_eq!(app.session("t", 2, 30_000).await, StatusCode::OK);
            let lease = app.lease().await;
            assert!(lease > 29.0 && lease <= 30.0, "{lease}");
            // A fenced takeover leaves the published deadline alone.
            assert_eq!(app.session("u", 1, 1_000).await, StatusCode::CONFLICT);
            let lease = app.lease().await;
            assert!(lease > 29.0 && lease <= 30.0, "{lease}");

            advance_clock(Duration::from_secs(40));
            let lease = app.lease().await;
            assert!(lease > -11.0 && lease <= -10.0, "{lease}");
            // Scraping neither renews the lease nor publishes staleness.
            let again = app.lease().await;
            assert!(again <= lease, "{again} > {lease}");
        }

        #[tokio::test]
        async fn applied_events_and_publication_reset_age_and_nothing_else_does() {
            let _clock = Clock::lock().await;
            let app = app_with(source_managed());
            assert_eq!(app.session("s", 1, 60_000).await, StatusCode::OK);
            assert_eq!(app.gauges().await.1, None);
            assert_eq!(app.import("create_only", None).await, StatusCode::CREATED);
            assert!(reset(app.age().await));

            app.idle().await;
            assert_eq!(app.events(json!([link(1, "1", "2")])).await, StatusCode::OK);
            assert!(reset(app.age().await), "effective event");

            app.idle().await;
            assert_eq!(app.events(json!([link(1, "1", "2")])).await, StatusCode::OK);
            assert!(kept(app.age().await), "exact duplicate");
            assert_eq!(
                app.events(json!([link(3, "1", "2")])).await,
                StatusCode::CONFLICT
            );
            assert!(kept(app.age().await), "out-of-order event");
            assert_eq!(
                app.events(json!([link(2, "1", "1")])).await,
                StatusCode::UNPROCESSABLE_ENTITY
            );
            assert!(kept(app.age().await), "domain-rejected event");
            let connected = r#"{"op":"connected","source":"1","target":"2"}"#;
            let query = Request::post("/v1/operations")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(connected))
                .unwrap();
            let response = app.router.clone().oneshot(query).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(app.get("/v1/stats").await.0, StatusCode::OK);
            assert_eq!(app.session("s", 1, 60_000).await, StatusCode::OK);
            let barrier = json!({
                "instance_id": app.instance,
                "graph_id": "default",
                "generation": 1,
                "feeder_session_id": "s",
                "feeder_epoch": 1,
                "barrier_delivery_sequence": 1,
                "barrier_source_position": "p-1",
            });
            assert_eq!(
                app.post("/v1/feeder/barrier", None, barrier).await,
                StatusCode::OK
            );
            assert!(kept(app.age().await), "query, stats, session, barrier");

            assert_eq!(app.events(json!([link(2, "2", "1")])).await, StatusCode::OK);
            assert!(reset(app.age().await), "no-op mutation");

            app.idle().await;
            let progress = event(3, json!({"op": "progress"}));
            assert_eq!(app.events(json!([progress])).await, StatusCode::OK);
            assert!(reset(app.age().await), "progress event");

            app.idle().await;
            let partial = json!([link(4, "3", "4"), link(5, "5", "5"), link(6, "6", "7")]);
            assert_eq!(app.events(partial).await, StatusCode::UNPROCESSABLE_ENTITY);
            assert!(
                reset(app.age().await),
                "applied prefix of a partial failure"
            );

            app.idle().await;
            let gap = json!({
                "instance_id": app.instance,
                "graph_id": "default",
                "generation": 1,
                "feeder_session_id": "s",
                "feeder_epoch": 1,
                "failed_delivery_sequence": 5,
            });
            assert_eq!(app.post("/v1/feeder/gap", None, gap).await, StatusCode::OK);
            assert!(kept(app.age().await), "declared gap");
        }

        #[tokio::test]
        async fn only_a_published_import_resets_age() {
            let _clock = Clock::lock().await;
            let app = app_with(source_managed());
            app.bootstrap().await;

            app.idle().await;
            assert_eq!(
                app.import("create_only", None).await,
                StatusCode::CONFLICT,
                "already initialized"
            );
            assert_eq!(
                app.import("replace", Some(r#""1.9.p-0""#)).await,
                StatusCode::PRECONDITION_FAILED
            );
            assert!(kept(app.age().await), "rejected imports");
            let before = app.lease().await;

            assert_eq!(
                app.import("replace", Some(r#""1.0.p-0""#)).await,
                StatusCode::CREATED
            );
            assert!(reset(app.age().await), "published replacement");
            let after = app.lease().await;
            assert!(after <= before, "import does not renew the lease");
        }

        #[tokio::test]
        async fn worker_application_after_caller_cancellation_resets_age() {
            let _clock = Clock::lock().await;
            let app = app_with(source_managed());
            app.bootstrap().await;
            app.idle().await;

            let (release, holder) = app.hold_graph_lock().await;
            let caller = tokio::spawn({
                let router = app.router.clone();
                let request = Request::post("/v1/feeder/events")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("x-knotrel-instance-id", &app.instance)
                    .body(Body::from(
                        json!({
                            "instance_id": app.instance,
                            "graph_id": "default",
                            "generation": 1,
                            "feeder_session_id": "s",
                            "feeder_epoch": 1,
                            "source_id": "pg-1",
                            "source_epoch": "ep-1",
                            "events": [link(1, "1", "2")],
                        })
                        .to_string(),
                    ))
                    .unwrap();
                async move { router.oneshot(request).await }
            });
            // Holder plus the submitted events job.
            while app.lifecycle.outstanding_jobs() != 2 {
                tokio::task::yield_now().await;
            }
            caller.abort();
            assert!(caller.await.unwrap_err().is_cancelled());
            assert!(kept(app.age().await), "scrape while the lock is held");

            release.send(()).unwrap();
            holder.await.unwrap().unwrap();
            app.wait_idle().await;
            assert!(reset(app.age().await), "worker applied after cancellation");
        }

        #[tokio::test]
        async fn worker_application_after_caller_timeout_resets_age() {
            let _clock = Clock::lock().await;
            let app = app_with(
                source_managed()
                    .with_request_timeout(Duration::from_millis(50))
                    .unwrap(),
            );
            app.bootstrap().await;
            app.idle().await;

            let (release, holder) = app.hold_graph_lock().await;
            assert_eq!(
                app.events(json!([link(1, "1", "2")])).await,
                StatusCode::SERVICE_UNAVAILABLE
            );
            assert_eq!(app.lifecycle.outstanding_jobs(), 2);
            assert!(kept(app.age().await));

            release.send(()).unwrap();
            holder.await.unwrap().unwrap();
            app.wait_idle().await;
            assert!(reset(app.age().await), "worker applied after timeout");
        }

        #[tokio::test]
        async fn scrape_reads_both_gauges_while_a_worker_holds_the_graph_lock() {
            let app = app_with(source_managed());
            app.bootstrap().await;
            let (release, holder) = app.hold_graph_lock().await;
            let gauges = tokio::time::timeout(Duration::from_secs(5), app.gauges())
                .await
                .expect("scrape must not wait for the graph lock");
            assert!(matches!(gauges, (Some(_), Some(_))), "{gauges:?}");
            assert!(app.service.graph.try_raw_write().is_none());
            release.send(()).unwrap();
            holder.await.unwrap().unwrap();
        }

        #[tokio::test]
        async fn disabled_telemetry_keeps_feeder_behavior() {
            let app = app_with(crate::ServerConfig::default().with_mode(ServerMode::SourceManaged));
            assert!(app.service.telemetry().is_none());
            app.bootstrap().await;
            assert_eq!(app.events(json!([link(1, "1", "2")])).await, StatusCode::OK);
            assert_eq!(app.get("/metrics").await.0, StatusCode::NOT_FOUND);
        }
    }

    mod import_metrics {
        use super::*;
        use crate::metrics::{ImportResult, advance_timing};
        use axum::body::{Body, Bytes, to_bytes};
        use axum::http::{Request, StatusCode, header};
        use serde_json::{Value, json};
        use std::pin::Pin;
        use std::task::{Context, Poll};
        use tower::ServiceExt;

        const IMPORT: &str = "/v1/feeder/import";
        const STEP: Duration = Duration::from_secs(5);
        const PHASES: [&str; 3] = ["receive", "prepare", "publish"];
        const RESULTS: [&str; 5] = [
            "published",
            "payload_rejected",
            "publication_rejected",
            "worker_failed",
            "abandoned",
        ];

        /// Serializes the lease clock (so leases cannot expire mid-test) and
        /// the job-phase clock (so phase sums are not disturbed).
        struct Clocks {
            _lease: tokio::sync::MutexGuard<'static, ()>,
            _timing: tokio::sync::MutexGuard<'static, ()>,
        }

        impl Clocks {
            async fn lock() -> Self {
                let lease = lock_clock_for_test().await;
                reset_clock();
                let timing = super::job_timing::CLOCK.lock().await;
                Self {
                    _lease: lease,
                    _timing: timing,
                }
            }
        }

        impl Drop for Clocks {
            fn drop(&mut self) {
                reset_clock();
            }
        }

        /// Request body fed by the test, holding the handler in body receipt.
        struct ChannelBody(tokio::sync::mpsc::UnboundedReceiver<Bytes>);

        impl hyper::body::Body for ChannelBody {
            type Data = Bytes;
            type Error = std::convert::Infallible;

            fn poll_frame(
                mut self: Pin<&mut Self>,
                cx: &mut Context<'_>,
            ) -> Poll<Option<Result<hyper::body::Frame<Bytes>, Self::Error>>> {
                self.0
                    .poll_recv(cx)
                    .map(|chunk| chunk.map(|bytes| Ok(hyper::body::Frame::data(bytes))))
            }
        }

        struct Scrape(String);

        impl Scrape {
            fn sample(&self, series: &str) -> Option<f64> {
                self.0
                    .lines()
                    .find_map(|line| line.strip_prefix(series)?.strip_prefix(' '))
                    .map(|value| value.parse().unwrap())
            }

            fn in_progress(&self) -> Option<f64> {
                self.sample("knotrel_import_in_progress")
            }

            fn results(&self) -> [u64; 5] {
                RESULTS.map(|result| {
                    let series = format!("knotrel_imports_total{{result=\"{result}\"}}");
                    self.sample(&series)
                        .unwrap_or_else(|| panic!("missing {series} in {}", self.0))
                        as u64
                })
            }

            /// `(count, sum)` of one import-duration phase.
            fn phase(&self, phase: &str) -> (u64, f64) {
                let read = |suffix: &str| {
                    let series =
                        format!("knotrel_import_duration_seconds_{suffix}{{phase=\"{phase}\"}}");
                    self.sample(&series)
                        .unwrap_or_else(|| panic!("missing {series} in {}", self.0))
                };
                (read("count") as u64, read("sum"))
            }

            fn counts(&self) -> [u64; 3] {
                PHASES.map(|phase| self.phase(phase).0)
            }
        }

        fn absorbed((count, sum): (u64, f64)) -> bool {
            count == 1 && sum >= STEP.as_secs_f64()
        }

        fn excluded((count, sum): (u64, f64)) -> bool {
            count == 1 && sum < STEP.as_secs_f64()
        }

        struct App {
            service: Service,
            router: axum::Router,
            instance: String,
        }

        fn app_with(config: crate::ServerConfig) -> App {
            let lifecycle = Lifecycle::ready();
            let service =
                Service::with_config(ConnectivityGraph::default(), 4, lifecycle.clone(), &config);
            let router =
                crate::build_router_from_service(service.clone(), config, lifecycle.clone());
            let instance = service.instance_id().to_owned();
            App {
                service,
                router,
                instance,
            }
        }

        fn source_managed() -> crate::ServerConfig {
            crate::ServerConfig::default()
                .with_mode(ServerMode::SourceManaged)
                .with_metrics_enabled(true)
        }

        impl App {
            fn request(
                &self,
                path: &str,
                if_match: Option<&str>,
                body: Body,
            ) -> impl Future<Output = StatusCode> + Send + 'static {
                let mut request = Request::post(path)
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("x-knotrel-instance-id", &self.instance);
                if let Some(etag) = if_match {
                    request = request.header(header::IF_MATCH, etag);
                }
                let request = request.body(body).unwrap();
                let router = self.router.clone();
                async move { router.oneshot(request).await.unwrap().status() }
            }

            fn import_body(&self, mode: &str) -> Value {
                json!({
                    "mode": mode,
                    "instance_id": self.instance,
                    "graph_id": "default",
                    "source_id": "pg-1",
                    "source_epoch": "ep-1",
                    "source_position": "p-0",
                    "feeder_session_id": "s",
                    "feeder_epoch": 1,
                    "nodes": ["1", "2"],
                    "edges": [],
                })
            }

            async fn send(&self, if_match: Option<&str>, body: Value) -> StatusCode {
                self.request(IMPORT, if_match, Body::from(body.to_string()))
                    .await
            }

            async fn import(&self, mode: &str, if_match: Option<&str>) -> StatusCode {
                self.send(if_match, self.import_body(mode)).await
            }

            /// Starts an import whose body the test feeds through the sender.
            fn spawn_streamed_import(
                &self,
            ) -> (
                tokio::sync::mpsc::UnboundedSender<Bytes>,
                tokio::task::JoinHandle<StatusCode>,
            ) {
                let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
                let body = Body::new(ChannelBody(rx));
                (tx, tokio::spawn(self.request(IMPORT, None, body)))
            }

            async fn session(&self) {
                let body = json!({
                    "instance_id": self.instance,
                    "feeder_session_id": "s",
                    "feeder_epoch": 1,
                    "lease_duration_ms": 60_000,
                });
                let status = self
                    .request("/v1/feeder/session", None, Body::from(body.to_string()))
                    .await;
                assert_eq!(status, StatusCode::OK);
            }

            async fn scrape(&self) -> Scrape {
                let response = self
                    .router
                    .clone()
                    .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
                    .await
                    .unwrap();
                assert_eq!(response.status(), StatusCode::OK);
                let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
                Scrape(String::from_utf8(bytes.to_vec()).unwrap())
            }

            async fn wait_for_in_progress(&self, value: f64) {
                tokio::time::timeout(Duration::from_secs(5), async {
                    while self.scrape().await.in_progress() != Some(value) {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap_or_else(|_| panic!("import_in_progress never reached {value}"));
            }
        }

        #[tokio::test]
        async fn published_imports_count_once_and_time_every_phase() {
            let _clocks = Clocks::lock().await;
            let app = app_with(source_managed());
            app.session().await;
            let before = app.scrape().await;
            assert_eq!(before.in_progress(), Some(0.0));
            assert_eq!(before.results(), [0; 5]);
            assert_eq!(before.counts(), [0; 3]);

            assert_eq!(app.import("create_only", None).await, StatusCode::CREATED);
            assert_eq!(
                app.import("replace", Some(r#""1.0.p-0""#)).await,
                StatusCode::CREATED
            );
            let after = app.scrape().await;
            assert_eq!(after.in_progress(), Some(0.0));
            assert_eq!(after.results(), [2, 0, 0, 0, 0]);
            assert_eq!(after.counts(), [2, 2, 2]);
        }

        #[tokio::test]
        async fn payload_rejections_end_in_prepare_without_publish() {
            let _clocks = Clocks::lock().await;
            let app = app_with(source_managed());
            app.session().await;

            let malformed = app.request(IMPORT, None, Body::from("{\"mode\":")).await;
            assert_eq!(malformed, StatusCode::BAD_REQUEST);
            let mut self_loop = app.import_body("create_only");
            self_loop["edges"] = json!([{"source": "1", "target": "1"}]);
            assert_eq!(
                app.send(None, self_loop).await,
                StatusCode::UNPROCESSABLE_ENTITY
            );
            let mut stale = app.import_body("create_only");
            stale["instance_id"] = json!("other-instance");
            assert!(app.send(None, stale).await.is_client_error());

            let scrape = app.scrape().await;
            assert_eq!(scrape.in_progress(), Some(0.0));
            assert_eq!(scrape.results(), [0, 3, 0, 0, 0]);
            assert_eq!(scrape.counts(), [3, 3, 0]);
        }

        #[tokio::test]
        async fn failed_body_read_is_a_payload_rejection_without_prepare() {
            let _clocks = Clocks::lock().await;
            let app = app_with(source_managed().with_max_import_body_bytes(16).unwrap());
            app.session().await;
            assert_eq!(
                app.import("create_only", None).await,
                StatusCode::PAYLOAD_TOO_LARGE
            );
            let scrape = app.scrape().await;
            assert_eq!(scrape.in_progress(), Some(0.0));
            assert_eq!(scrape.results(), [0, 1, 0, 0, 0]);
            assert_eq!(scrape.counts(), [1, 0, 0]);
        }

        #[tokio::test]
        async fn publication_rejections_are_timed_through_publish() {
            let _clocks = Clocks::lock().await;
            let app = app_with(source_managed());
            app.session().await;
            assert_eq!(app.import("create_only", None).await, StatusCode::CREATED);

            assert_eq!(app.import("create_only", None).await, StatusCode::CONFLICT);
            assert_eq!(
                app.import("replace", Some(r#""1.9.p-0""#)).await,
                StatusCode::PRECONDITION_FAILED
            );
            let mut fenced = app.import_body("replace");
            fenced["feeder_session_id"] = json!("other-session");
            assert!(
                app.send(Some(r#""1.0.p-0""#), fenced)
                    .await
                    .is_client_error()
            );

            let scrape = app.scrape().await;
            assert_eq!(scrape.in_progress(), Some(0.0));
            assert_eq!(scrape.results(), [1, 0, 3, 0, 0]);
            assert_eq!(scrape.counts(), [4, 4, 4]);
        }

        #[tokio::test]
        async fn capacity_refusal_is_not_an_import() {
            let _clocks = Clocks::lock().await;
            let app = app_with(source_managed());
            app.session().await;
            let held = app.service.acquire_import_permit().unwrap();
            assert_eq!(app.scrape().await.in_progress(), Some(1.0));

            assert_eq!(
                app.import("create_only", None).await,
                StatusCode::SERVICE_UNAVAILABLE
            );
            let telemetry = app.service.telemetry().unwrap();
            assert_eq!(telemetry.rejected_count(Rejection::ImportCapacity), 1);
            let scrape = app.scrape().await;
            assert_eq!(scrape.in_progress(), Some(1.0));
            assert_eq!(scrape.results(), [0; 5]);

            drop(held);
            let scrape = app.scrape().await;
            assert_eq!(scrape.in_progress(), Some(0.0));
            assert_eq!(scrape.results(), [0, 0, 0, 0, 1], "a permit never used");
            assert_eq!(scrape.counts(), [0; 3]);
        }

        #[tokio::test]
        async fn receive_spans_the_body_read() {
            let _clocks = Clocks::lock().await;
            let app = app_with(source_managed());
            app.session().await;
            let (body, caller) = app.spawn_streamed_import();
            app.wait_for_in_progress(1.0).await;

            advance_timing(STEP);
            body.send(Bytes::from(app.import_body("create_only").to_string()))
                .unwrap();
            drop(body);
            assert_eq!(caller.await.unwrap(), StatusCode::CREATED);

            let scrape = app.scrape().await;
            assert_eq!(scrape.results(), [1, 0, 0, 0, 0]);
            assert!(absorbed(scrape.phase("receive")), "{}", scrape.0);
            assert!(excluded(scrape.phase("prepare")), "{}", scrape.0);
            assert!(excluded(scrape.phase("publish")), "{}", scrape.0);
        }

        #[tokio::test]
        async fn abandoned_body_receipt_is_abandoned_without_phases() {
            let _clocks = Clocks::lock().await;
            let app = app_with(source_managed());
            app.session().await;
            let (body, caller) = app.spawn_streamed_import();
            app.wait_for_in_progress(1.0).await;
            body.send(Bytes::from_static(b"{\"mode\":")).unwrap();

            caller.abort();
            assert!(caller.await.unwrap_err().is_cancelled());
            let scrape = app.scrape().await;
            assert_eq!(scrape.in_progress(), Some(0.0));
            assert_eq!(scrape.results(), [0, 0, 0, 0, 1]);
            assert_eq!(scrape.counts(), [0; 3], "an unfinished receive");

            assert_eq!(app.import("create_only", None).await, StatusCode::CREATED);
            assert_eq!(app.scrape().await.results(), [1, 0, 0, 0, 1]);
        }

        /// Tests that pause the worker through the test-support hooks.
        #[cfg(feature = "test-support")]
        mod paused {
            use super::*;

            impl App {
                fn spawn_import(&self) -> tokio::task::JoinHandle<StatusCode> {
                    let body = Body::from(self.import_body("create_only").to_string());
                    tokio::spawn(self.request(IMPORT, None, body))
                }
            }

            #[tokio::test]
            async fn in_progress_covers_a_paused_worker_whose_start_hook_is_untimed() {
                let _clocks = Clocks::lock().await;
                let app = app_with(source_managed());
                app.session().await;
                let mut pause = app.service.lifecycle.pause_next_worker();
                let caller = app.spawn_import();
                pause.wait_started().await;
                assert_eq!(app.scrape().await.in_progress(), Some(1.0));
                assert_eq!(app.scrape().await.results(), [0; 5]);

                advance_timing(STEP);
                pause.release();
                assert_eq!(caller.await.unwrap(), StatusCode::CREATED);
                let scrape = app.scrape().await;
                assert_eq!(scrape.in_progress(), Some(0.0));
                assert_eq!(scrape.results(), [1, 0, 0, 0, 0]);
                for phase in PHASES {
                    assert!(excluded(scrape.phase(phase)), "{phase}: {}", scrape.0);
                }
            }

            #[tokio::test]
            async fn publish_starts_at_the_graph_lock_request() {
                let _clocks = Clocks::lock().await;
                let app = app_with(source_managed());
                app.session().await;
                let mut pause = app.service.lifecycle.pause_next_lock_request();
                let caller = app.spawn_import();
                pause.wait_started().await;

                advance_timing(STEP);
                pause.release();
                assert_eq!(caller.await.unwrap(), StatusCode::CREATED);
                let scrape = app.scrape().await;
                assert!(excluded(scrape.phase("receive")), "{}", scrape.0);
                assert!(excluded(scrape.phase("prepare")), "{}", scrape.0);
                assert!(absorbed(scrape.phase("publish")), "{}", scrape.0);
            }

            #[tokio::test]
            async fn worker_panic_at_start_is_worker_failed_without_worker_phases() {
                let _clocks = Clocks::lock().await;
                let app = app_with(source_managed());
                app.session().await;
                let mut pause = app.service.lifecycle.pause_next_worker();
                let caller = app.spawn_import();
                pause.wait_started().await;
                pause.panic_on_release();
                assert_eq!(caller.await.unwrap(), StatusCode::SERVICE_UNAVAILABLE);

                let scrape = app.scrape().await;
                assert_eq!(scrape.in_progress(), Some(0.0));
                assert_eq!(scrape.results(), [0, 0, 0, 1, 0]);
                assert_eq!(scrape.counts(), [1, 0, 0]);
            }

            #[tokio::test]
            async fn worker_panic_at_the_lock_request_records_prepare_only() {
                let _clocks = Clocks::lock().await;
                let app = app_with(source_managed());
                app.session().await;
                let mut pause = app.service.lifecycle.pause_next_lock_request();
                let caller = app.spawn_import();
                pause.wait_started().await;
                pause.panic_on_release();
                assert_eq!(caller.await.unwrap(), StatusCode::SERVICE_UNAVAILABLE);

                let scrape = app.scrape().await;
                assert_eq!(scrape.in_progress(), Some(0.0));
                assert_eq!(scrape.results(), [0, 0, 0, 1, 0]);
                assert_eq!(scrape.counts(), [1, 1, 0], "an unwound publish");
            }

            #[tokio::test]
            async fn publication_after_caller_cancellation_counts_as_published() {
                let _clocks = Clocks::lock().await;
                let app = app_with(source_managed());
                app.session().await;
                let mut pause = app.service.lifecycle.pause_next_lock_request();
                let caller = app.spawn_import();
                pause.wait_started().await;

                caller.abort();
                assert!(caller.await.unwrap_err().is_cancelled());
                let scrape = app.scrape().await;
                assert_eq!(scrape.in_progress(), Some(1.0), "the worker owns it");
                assert_eq!(scrape.results(), [0; 5]);

                pause.release();
                app.wait_for_in_progress(0.0).await;
                let scrape = app.scrape().await;
                assert_eq!(scrape.results(), [1, 0, 0, 0, 0]);
                assert_eq!(scrape.counts(), [1, 1, 1]);
            }

            #[tokio::test]
            async fn publication_after_caller_timeout_counts_as_published() {
                let _clocks = Clocks::lock().await;
                let app = app_with(
                    source_managed()
                        .with_request_timeout(Duration::from_millis(50))
                        .unwrap(),
                );
                app.session().await;
                let mut pause = app.service.lifecycle.pause_next_lock_request();
                assert_eq!(
                    app.import("create_only", None).await,
                    StatusCode::SERVICE_UNAVAILABLE
                );
                pause.wait_started().await;
                let scrape = app.scrape().await;
                assert_eq!(scrape.in_progress(), Some(1.0));
                assert_eq!(scrape.results(), [0; 5]);

                pause.release();
                app.wait_for_in_progress(0.0).await;
                assert_eq!(app.scrape().await.results(), [1, 0, 0, 0, 0]);
            }

            #[tokio::test]
            async fn worker_panic_after_publication_stays_published() {
                let _clocks = Clocks::lock().await;
                let app = app_with(source_managed());
                app.session().await;
                let mut pause = app.service.lifecycle.pause_next_worker_after_lock();
                let caller = app.spawn_import();
                pause.wait_started().await;
                pause.panic_on_release();
                assert_eq!(caller.await.unwrap(), StatusCode::SERVICE_UNAVAILABLE);

                let scrape = app.scrape().await;
                assert_eq!(scrape.in_progress(), Some(0.0));
                assert_eq!(scrape.results(), [1, 0, 0, 0, 0]);
                assert_eq!(scrape.counts(), [1, 1, 0], "an unwound publish");
            }

            /// The job count falls only after the import is recorded and its
            /// permit released, so a drain cannot finish before them.
            #[tokio::test]
            async fn import_is_recorded_before_its_job_ends() {
                let _clocks = Clocks::lock().await;
                let app = app_with(source_managed());
                app.session().await;
                let telemetry = app.service.telemetry().unwrap().clone();
                let lifecycle = app.service.lifecycle.clone();
                let mut pause = lifecycle.pause_next_lock_request();
                let caller = app.spawn_import();
                pause.wait_started().await;

                // Holding job releases blocks the worker's job-guard update.
                let held = lifecycle.hold_job_releases();
                pause.release();
                let deadline = std::time::Instant::now() + Duration::from_secs(5);
                let recorded = loop {
                    let done = telemetry.import_in_progress() == 0
                        && telemetry.import_result_count(ImportResult::Published) == 1
                        && app.service.import_permits().available_permits() == 1;
                    if done || std::time::Instant::now() >= deadline {
                        break done;
                    }
                    std::thread::yield_now();
                };
                let outstanding = lifecycle.outstanding_jobs();
                drop(held);
                assert!(recorded, "import not recorded while its job was counted");
                assert_eq!(outstanding, 1);
                assert_eq!(caller.await.unwrap(), StatusCode::CREATED);
                assert_eq!(lifecycle.outstanding_jobs(), 0);
            }
        }

        #[tokio::test]
        async fn standalone_mode_has_no_import_accounting() {
            let app = app_with(crate::ServerConfig::default().with_metrics_enabled(true));
            assert!(!app.scrape().await.0.contains("knotrel_import"));
            let permit = app.service.acquire_import_permit().unwrap();
            assert!(permit.observation.is_none());
        }

        #[tokio::test]
        async fn disabled_telemetry_keeps_import_behavior() {
            let _clocks = Clocks::lock().await;
            let app = app_with(crate::ServerConfig::default().with_mode(ServerMode::SourceManaged));
            assert!(app.service.telemetry().is_none());
            assert!(
                app.service
                    .acquire_import_permit()
                    .unwrap()
                    .observation
                    .is_none()
            );
            app.session().await;
            assert_eq!(app.import("create_only", None).await, StatusCode::CREATED);
            let response = app
                .router
                .clone()
                .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::NOT_FOUND);
        }

        #[tokio::test]
        async fn every_permitted_import_has_exactly_one_result() {
            let _clocks = Clocks::lock().await;
            let app = app_with(source_managed());
            app.session().await;
            assert_eq!(app.import("create_only", None).await, StatusCode::CREATED);
            assert_eq!(app.import("create_only", None).await, StatusCode::CONFLICT);
            let malformed = app.request(IMPORT, None, Body::from("{")).await;
            assert_eq!(malformed, StatusCode::BAD_REQUEST);
            let (body, caller) = app.spawn_streamed_import();
            app.wait_for_in_progress(1.0).await;
            caller.abort();
            assert!(caller.await.unwrap_err().is_cancelled());
            drop(body);
            let held = app.service.acquire_import_permit().unwrap();
            assert_eq!(
                app.import("create_only", None).await,
                StatusCode::SERVICE_UNAVAILABLE,
                "refused before the permit"
            );
            drop(held);

            let scrape = app.scrape().await;
            assert_eq!(scrape.in_progress(), Some(0.0));
            assert_eq!(scrape.results(), [1, 1, 1, 0, 2]);
            assert_eq!(scrape.results().iter().sum::<u64>(), 5);
        }

        /// A worker closure dropped without running, here because the
        /// blocking pool has shut down, leaves its import abandoned.
        #[test]
        fn queued_import_dropped_before_running_is_abandoned() {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            let (_clocks, app, mut permit) = runtime.block_on(async {
                let clocks = Clocks::lock().await;
                let app = app_with(source_managed());
                app.session().await;
                let permit = app.service.acquire_import_permit().unwrap();
                (clocks, app, permit)
            });
            permit.received(true);
            let handle = runtime.handle().clone();
            runtime.shutdown_background();

            let body = Bytes::from(app.import_body("create_only").to_string());
            let result = handle.block_on(app.service.import(&Target::Default, permit, body, None));
            assert!(
                matches!(result, Err(FeederError::Unavailable)),
                "{result:?}"
            );

            let telemetry = app.service.telemetry().unwrap();
            assert_eq!(telemetry.import_in_progress(), 0);
            assert_eq!(telemetry.import_result_count(ImportResult::Abandoned), 1);
            assert_eq!(telemetry.import_result_count(ImportResult::WorkerFailed), 0);
            assert_eq!(app.service.import_permits().available_permits(), 1);
            assert_eq!(app.service.lifecycle.outstanding_jobs(), 0);
        }

        /// Catch-up duration: `knotrel_catchup_duration_seconds`.
        mod catchup {
            use super::*;

            const KINDS: [&str; 2] = ["initial", "replacement"];

            impl Scrape {
                /// `(count, sum)` of one catch-up kind.
                fn catchup(&self, kind: &str) -> (u64, f64) {
                    let read = |suffix: &str| {
                        let series =
                            format!("knotrel_catchup_duration_seconds_{suffix}{{kind=\"{kind}\"}}");
                        self.sample(&series)
                            .unwrap_or_else(|| panic!("missing {series} in {}", self.0))
                    };
                    (read("count") as u64, read("sum"))
                }

                fn catchup_counts(&self) -> [u64; 2] {
                    KINDS.map(|kind| self.catchup(kind).0)
                }

                fn catchup_series(&self) -> usize {
                    self.0
                        .lines()
                        .filter(|line| line.starts_with("knotrel_catchup_duration_seconds_"))
                        .count()
                }
            }

            /// An elapsed time of `steps` timing steps plus negligible real time.
            fn steps(sum: f64, steps: u32) -> bool {
                let expected = STEP.as_secs_f64() * f64::from(steps);
                sum >= expected && sum < expected + 1.0
            }

            impl App {
                async fn post_json(&self, path: &str, body: Value) -> (StatusCode, Value) {
                    let request = Request::post(path)
                        .header(header::CONTENT_TYPE, "application/json")
                        .header("x-knotrel-instance-id", &self.instance)
                        .body(Body::from(body.to_string()))
                        .unwrap();
                    let response = self.router.clone().oneshot(request).await.unwrap();
                    let status = response.status();
                    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
                    (
                        status,
                        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
                    )
                }

                async fn session_epoch(&self, epoch: u64) -> StatusCode {
                    let body = json!({
                        "instance_id": self.instance,
                        "feeder_session_id": "s",
                        "feeder_epoch": epoch,
                        "lease_duration_ms": 60_000,
                    });
                    self.post_json("/v1/feeder/session", body).await.0
                }

                async fn heartbeat(&self) -> StatusCode {
                    let body = json!({
                        "instance_id": self.instance,
                        "feeder_session_id": "s",
                        "feeder_epoch": 1,
                    });
                    self.post_json("/v1/feeder/heartbeat", body).await.0
                }

                /// A barrier at `sequence` and position `p-<sequence>`.
                async fn barrier(
                    &self,
                    generation: u64,
                    epoch: u64,
                    sequence: u64,
                ) -> (StatusCode, Value) {
                    let body = json!({
                        "instance_id": self.instance,
                        "graph_id": "default",
                        "generation": generation,
                        "feeder_session_id": "s",
                        "feeder_epoch": epoch,
                        "barrier_delivery_sequence": sequence,
                        "barrier_source_position": format!("p-{sequence}"),
                    });
                    self.post_json("/v1/feeder/barrier", body).await
                }

                /// Links nodes 1 and 2 as delivery sequence 1.
                async fn link_event(&self, generation: u64) -> StatusCode {
                    let body = json!({
                        "instance_id": self.instance,
                        "graph_id": "default",
                        "generation": generation,
                        "feeder_session_id": "s",
                        "feeder_epoch": 1,
                        "source_id": "pg-1",
                        "source_epoch": "ep-1",
                        "events": [{
                            "event_id": "e-1",
                            "delivery_sequence": 1,
                            "prev_delivery_sequence": 0,
                            "source_position": "p-1",
                            "prev_source_position": "p-0",
                            "op": "link",
                            "source": "1",
                            "target": "2",
                        }],
                    });
                    self.post_json("/v1/feeder/events", body).await.0
                }

                async fn gap(&self, generation: u64) -> StatusCode {
                    let body = json!({
                        "instance_id": self.instance,
                        "graph_id": "default",
                        "generation": generation,
                        "feeder_session_id": "s",
                        "feeder_epoch": 1,
                        "failed_delivery_sequence": 1,
                    });
                    self.post_json("/v1/feeder/gap", body).await.0
                }

                #[cfg(feature = "test-support")]
                async fn wait_for_no_jobs(&self) {
                    tokio::time::timeout(Duration::from_secs(5), async {
                        while self.service.lifecycle.outstanding_jobs() != 0 {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .expect("worker never finished");
                }
            }

            async fn started(app: &App) {
                app.session().await;
                assert_eq!(app.import("create_only", None).await, StatusCode::CREATED);
            }

            #[tokio::test]
            async fn series_exist_at_zero_with_the_calculated_count() {
                let _clocks = Clocks::lock().await;
                let app = app_with(source_managed());
                let scrape = app.scrape().await;
                assert_eq!(scrape.catchup_counts(), [0, 0]);
                assert_eq!(scrape.catchup("initial").1, 0.0);
                // 2 kinds x (13 buckets + `+Inf` + `_sum` + `_count`).
                assert_eq!(scrape.catchup_series(), 2 * (13 + 1 + 2), "{}", scrape.0);
                assert!(
                    scrape
                        .0
                        .contains("# TYPE knotrel_catchup_duration_seconds histogram")
                );
            }

            #[tokio::test]
            async fn initial_import_to_the_first_barrier_is_observed_once() {
                let _clocks = Clocks::lock().await;
                let app = app_with(source_managed());
                started(&app).await;

                // Nothing completes the interval before a successful barrier:
                // an event, a heartbeat, the passage of time and every
                // rejected barrier leave it open.
                assert_eq!(app.link_event(1).await, StatusCode::OK);
                advance_timing(STEP);
                assert_eq!(app.heartbeat().await, StatusCode::OK);
                let (status, body) = app.barrier(1, 1, 5).await;
                assert_eq!(status, StatusCode::CONFLICT, "{body}");
                assert_eq!(body["code"], "barrier_not_reached", "{body}");
                let (status, _) = app.barrier(1, 1, 0).await;
                assert_eq!(status, StatusCode::CONFLICT, "older sequence");
                let (status, _) = app.barrier(7, 1, 1).await;
                assert_eq!(status, StatusCode::CONFLICT, "stale generation");
                assert_eq!(app.scrape().await.catchup_counts(), [0, 0]);

                advance_timing(STEP);
                let (status, body) = app.barrier(1, 1, 1).await;
                assert_eq!(status, StatusCode::OK, "{body}");
                assert_eq!(body["result"], "synchronized");
                let scrape = app.scrape().await;
                assert_eq!(scrape.catchup_counts(), [1, 0]);
                let (count, sum) = scrape.catchup("initial");
                assert_eq!(count, 1);
                assert!(steps(sum, 2), "{sum}");

                // A repeated barrier is `already_synchronized` and adds nothing.
                advance_timing(STEP);
                let (status, body) = app.barrier(1, 1, 1).await;
                assert_eq!(status, StatusCode::OK);
                assert_eq!(body["result"], "already_synchronized");
                let scrape = app.scrape().await;
                assert_eq!(scrape.catchup_counts(), [1, 0]);
                assert!(steps(scrape.catchup("initial").1, 2));
            }

            #[tokio::test]
            async fn replacement_starts_a_new_interval_after_a_completed_one() {
                let _clocks = Clocks::lock().await;
                let app = app_with(source_managed());
                started(&app).await;
                advance_timing(STEP);
                assert_eq!(app.barrier(1, 1, 0).await.0, StatusCode::OK);
                assert_eq!(app.scrape().await.catchup_counts(), [1, 0]);

                advance_timing(STEP * 4);
                assert_eq!(
                    app.import("replace", Some(r#""1.0.p-0""#)).await,
                    StatusCode::CREATED
                );
                assert_eq!(app.scrape().await.catchup_counts(), [1, 0], "still open");
                advance_timing(STEP * 2);
                let (status, body) = app.barrier(2, 1, 0).await;
                assert_eq!(status, StatusCode::OK, "{body}");
                assert_eq!(body["result"], "synchronized");

                let scrape = app.scrape().await;
                assert_eq!(scrape.catchup_counts(), [1, 1]);
                assert!(steps(scrape.catchup("initial").1, 1));
                // Measured from the replacement, not from the first import.
                assert!(steps(scrape.catchup("replacement").1, 2));
            }

            #[tokio::test]
            async fn a_replaced_interval_is_not_observed_and_not_completed_late() {
                let _clocks = Clocks::lock().await;
                let app = app_with(source_managed());
                started(&app).await;
                advance_timing(STEP);
                assert_eq!(
                    app.import("replace", Some(r#""1.0.p-0""#)).await,
                    StatusCode::CREATED
                );
                assert_eq!(app.scrape().await.catchup_counts(), [0, 0]);

                // The obsolete generation cannot complete: its barrier is
                // fenced by the generation check.
                let (status, _) = app.barrier(1, 1, 0).await;
                assert_eq!(status, StatusCode::CONFLICT);
                assert_eq!(app.scrape().await.catchup_counts(), [0, 0]);

                advance_timing(STEP * 2);
                assert_eq!(app.barrier(2, 1, 0).await.0, StatusCode::OK);
                let scrape = app.scrape().await;
                assert_eq!(scrape.catchup_counts(), [0, 1]);
                assert!(steps(scrape.catchup("replacement").1, 2));
            }

            #[tokio::test]
            async fn a_desynchronized_interval_is_abandoned_until_rebuilt() {
                let _clocks = Clocks::lock().await;
                let app = app_with(source_managed());
                started(&app).await;
                advance_timing(STEP);
                assert_eq!(app.gap(1).await, StatusCode::OK);
                let (status, body) = app.barrier(1, 1, 0).await;
                assert_eq!(status, StatusCode::CONFLICT, "{body}");
                assert_eq!(body["code"], "graph_desynchronized", "{body}");
                assert_eq!(app.scrape().await.catchup_counts(), [0, 0]);

                advance_timing(STEP);
                assert_eq!(
                    app.import("replace", Some(r#""1.0.p-0""#)).await,
                    StatusCode::CREATED
                );
                advance_timing(STEP);
                assert_eq!(app.barrier(2, 1, 0).await.0, StatusCode::OK);
                let scrape = app.scrape().await;
                assert_eq!(scrape.catchup_counts(), [0, 1]);
                assert!(steps(scrape.catchup("replacement").1, 1));
            }

            #[tokio::test]
            async fn lease_expiry_and_takeover_do_not_interrupt_the_interval() {
                let _clocks = Clocks::lock().await;
                let app = app_with(source_managed());
                started(&app).await;
                advance_timing(STEP);
                advance_clock(Duration::from_secs(61));

                // The expired lease rejects the barrier and the old epoch stays fenced.
                let (status, body) = app.barrier(1, 1, 0).await;
                assert_eq!(status, StatusCode::CONFLICT, "{body}");
                assert_eq!(app.scrape().await.catchup_counts(), [0, 0]);

                assert_eq!(app.session_epoch(2).await, StatusCode::OK);
                let (status, _) = app.barrier(1, 1, 0).await;
                assert_eq!(status, StatusCode::CONFLICT, "fenced epoch");
                assert_eq!(app.scrape().await.catchup_counts(), [0, 0]);

                advance_timing(STEP);
                let (status, body) = app.barrier(1, 2, 0).await;
                assert_eq!(status, StatusCode::OK, "{body}");
                assert_eq!(body["result"], "synchronized");
                let scrape = app.scrape().await;
                assert_eq!(scrape.catchup_counts(), [1, 0]);
                // The interval includes the time the generation was stale.
                assert!(steps(scrape.catchup("initial").1, 2));
            }

            #[tokio::test]
            async fn recovery_from_stale_after_completion_is_not_a_catchup() {
                let _clocks = Clocks::lock().await;
                let app = app_with(source_managed());
                started(&app).await;
                assert_eq!(app.barrier(1, 1, 0).await.0, StatusCode::OK);
                assert_eq!(app.scrape().await.catchup_counts(), [1, 0]);

                advance_clock(Duration::from_secs(61));
                assert_eq!(app.barrier(1, 1, 0).await.0, StatusCode::CONFLICT);
                assert_eq!(app.session_epoch(2).await, StatusCode::OK);
                let (status, body) = app.barrier(1, 2, 0).await;
                assert_eq!(status, StatusCode::OK, "{body}");
                assert_eq!(body["result"], "synchronized", "recovered from stale");
                assert_eq!(app.scrape().await.catchup_counts(), [1, 0]);
            }

            #[tokio::test]
            async fn standalone_mode_has_no_catchup_series() {
                let app = app_with(crate::ServerConfig::default().with_metrics_enabled(true));
                assert!(!app.scrape().await.0.contains("knotrel_catchup"));
            }

            #[tokio::test]
            async fn disabled_telemetry_tracks_no_interval_and_keeps_behavior() {
                let _clocks = Clocks::lock().await;
                let app =
                    app_with(crate::ServerConfig::default().with_mode(ServerMode::SourceManaged));
                assert!(app.service.telemetry().is_none());
                started(&app).await;
                {
                    let state = app.service.graph.raw_write();
                    assert!(state.catchup.is_none(), "no clock read, no interval");
                }
                let (status, body) = app.barrier(1, 1, 0).await;
                assert_eq!(status, StatusCode::OK, "{body}");
                assert_eq!(body["result"], "synchronized");
                let state = app.service.graph.raw_write();
                assert!(state.catchup.is_none() && state.completed_catchup.is_none());
            }

            #[tokio::test]
            async fn instances_count_independently() {
                let _clocks = Clocks::lock().await;
                let first = app_with(source_managed());
                let second = app_with(source_managed());
                started(&first).await;
                started(&second).await;
                advance_timing(STEP);
                assert_eq!(first.barrier(1, 1, 0).await.0, StatusCode::OK);
                assert_eq!(first.scrape().await.catchup_counts(), [1, 0]);
                assert_eq!(second.scrape().await.catchup_counts(), [0, 0]);
                assert_eq!(second.barrier(1, 1, 0).await.0, StatusCode::OK);
                assert_eq!(second.scrape().await.catchup_counts(), [1, 0]);
                assert_eq!(first.scrape().await.catchup_counts(), [1, 0]);
            }

            #[tokio::test]
            async fn scrape_reads_catchup_while_the_graph_lock_is_held() {
                let _clocks = Clocks::lock().await;
                let app = app_with(source_managed());
                started(&app).await;
                let (locked_tx, locked_rx) = tokio::sync::oneshot::channel();
                let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
                let holder = tokio::spawn({
                    let service = app.service.clone();
                    async move {
                        service
                            .run(JobKind::Stats, JobEffect::ReadOnly, move |_| {
                                locked_tx.send(()).unwrap();
                                let _ = release_rx.recv();
                            })
                            .await
                    }
                });
                locked_rx.await.unwrap();
                assert!(app.service.graph.try_raw_write().is_none());
                let scrape = tokio::time::timeout(Duration::from_secs(5), app.scrape())
                    .await
                    .expect("scrape must not wait for the graph lock");
                assert_eq!(scrape.catchup_counts(), [0, 0]);
                release_tx.send(()).unwrap();
                holder.await.unwrap().unwrap();
            }

            /// Tests that pause the barrier worker through the test-support hooks.
            #[cfg(feature = "test-support")]
            mod paused {
                use super::*;

                /// Releases a paused worker even when an assertion fails.
                struct Release(Option<crate::WorkerPauseHandle>);

                impl Release {
                    fn now(&mut self) {
                        if let Some(handle) = self.0.take() {
                            handle.release();
                        }
                    }
                }

                impl Drop for Release {
                    fn drop(&mut self) {
                        self.now();
                    }
                }

                #[tokio::test]
                async fn caller_cancellation_leaves_the_completion_to_the_worker() {
                    let _clocks = Clocks::lock().await;
                    let app = app_with(source_managed());
                    started(&app).await;
                    let mut pause = app.service.lifecycle.pause_next_worker();
                    let caller = tokio::spawn({
                        let router = app.router.clone();
                        let instance = app.instance.clone();
                        let body = json!({
                            "instance_id": app.instance,
                            "graph_id": "default",
                            "generation": 1,
                            "feeder_session_id": "s",
                            "feeder_epoch": 1,
                            "barrier_delivery_sequence": 0,
                            "barrier_source_position": "p-0",
                        });
                        async move {
                            let request = Request::post("/v1/feeder/barrier")
                                .header(header::CONTENT_TYPE, "application/json")
                                .header("x-knotrel-instance-id", instance)
                                .body(Body::from(body.to_string()))
                                .unwrap();
                            router.oneshot(request).await.unwrap().status()
                        }
                    });
                    pause.wait_started().await;
                    let mut release = Release(Some(pause));

                    caller.abort();
                    assert!(caller.await.unwrap_err().is_cancelled());
                    advance_timing(STEP);
                    assert_eq!(app.scrape().await.catchup_counts(), [0, 0]);

                    release.now();
                    app.wait_for_no_jobs().await;
                    let scrape = app.scrape().await;
                    assert_eq!(scrape.catchup_counts(), [1, 0]);
                    assert!(steps(scrape.catchup("initial").1, 1));
                }

                #[tokio::test]
                async fn caller_timeout_leaves_the_completion_to_the_worker() {
                    let _clocks = Clocks::lock().await;
                    let app = app_with(
                        source_managed()
                            .with_request_timeout(Duration::from_millis(50))
                            .unwrap(),
                    );
                    started(&app).await;
                    let mut pause = app.service.lifecycle.pause_next_worker();
                    let (status, _) = app.barrier(1, 1, 0).await;
                    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
                    pause.wait_started().await;
                    let mut release = Release(Some(pause));
                    advance_timing(STEP);
                    assert_eq!(app.scrape().await.catchup_counts(), [0, 0]);

                    release.now();
                    app.wait_for_no_jobs().await;
                    let scrape = app.scrape().await;
                    assert_eq!(scrape.catchup_counts(), [1, 0]);
                    assert!(steps(scrape.catchup("initial").1, 1));
                }

                #[tokio::test]
                async fn a_worker_panic_before_the_barrier_observes_nothing() {
                    let _clocks = Clocks::lock().await;
                    let app = app_with(source_managed());
                    started(&app).await;
                    let mut pause = app.service.lifecycle.pause_next_worker();
                    let barrier = app.barrier(1, 1, 0);
                    let (status, _) = tokio::join!(barrier, async {
                        pause.wait_started().await;
                        pause.panic_on_release();
                    })
                    .0;
                    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
                    assert_eq!(app.scrape().await.catchup_counts(), [0, 0]);
                }

                #[tokio::test]
                async fn a_panic_after_the_barrier_keeps_the_completed_interval() {
                    let _clocks = Clocks::lock().await;
                    let app = app_with(source_managed());
                    started(&app).await;
                    advance_timing(STEP);
                    let mut pause = app.service.lifecycle.pause_next_worker_after_lock();
                    let barrier = app.barrier(1, 1, 0);
                    let (status, _) = tokio::join!(barrier, async {
                        pause.wait_started().await;
                        pause.panic_on_release();
                    })
                    .0;
                    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
                    let scrape = app.scrape().await;
                    assert_eq!(scrape.catchup_counts(), [1, 0]);
                    assert!(steps(scrape.catchup("initial").1, 1));
                }
            }
        }
    }
}

/// Boundaries changed by the shared read path (v0.7.0 design §5, T1–T7, T9).
///
/// Waits are on channels, `recv_timeout` bounds that turn a would-be deadlock
/// into a failure, or observable lock state (`try_read` fails once a writer
/// is pending); nothing sleeps or retries.
#[cfg(test)]
mod read_lock_tests {
    use super::*;
    use crate::api::WireNode;
    use std::sync::mpsc;

    const BOUND: Duration = Duration::from_secs(5);

    fn add(node: u64) -> Operation {
        Operation::AddNode {
            node: WireNode(node),
        }
    }

    fn connected(source: u64, target: u64) -> Operation {
        Operation::Connected {
            source: WireNode(source),
            target: WireNode(target),
        }
    }

    /// Yields until a writer is pending: with readers holding the lock,
    /// `try_read` fails only once a writer has claimed it (task-fair lock).
    async fn until_writer_pending(service: &Service) {
        tokio::time::timeout(BOUND, async {
            while service.graph.try_raw_read().is_some() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("writer becomes pending");
    }

    /// A reader job, its entry signal and its release handle.
    type HeldReader = (
        tokio::task::JoinHandle<Result<(String, String), ServiceError>>,
        tokio::sync::oneshot::Receiver<()>,
        mpsc::Sender<()>,
    );

    /// Spawns a reader that reports entry, then holds the shared guard until
    /// released, returning the revision it saw on entry and on exit.
    fn held_reader(service: &Service) -> HeldReader {
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let reader = service.clone();
        let job = tokio::spawn(async move {
            reader
                .run_read(JobKind::Batch, move |state| {
                    let first = state.version_string();
                    entered_tx.send(()).unwrap();
                    release_rx.recv_timeout(BOUND).unwrap();
                    (first, state.version_string())
                })
                .await
        });
        (job, entered_rx, release_tx)
    }

    /// T1: two readers hold the shared guard at the same time. Under an
    /// exclusive lock the second could never enter, and both waits time out.
    #[tokio::test]
    async fn readers_hold_the_graph_lock_concurrently() {
        let service = Service::new(ConnectivityGraph::default(), 4, Lifecycle::new());
        let (a_tx, a_rx) = mpsc::channel::<()>();
        let (b_tx, b_rx) = mpsc::channel::<()>();
        let rendezvous = |service: &Service, tx: mpsc::Sender<()>, rx: mpsc::Receiver<()>| {
            let service = service.clone();
            tokio::spawn(async move {
                service
                    .run_read(JobKind::Batch, move |_| {
                        tx.send(()).unwrap();
                        rx.recv_timeout(BOUND).is_ok()
                    })
                    .await
            })
        };
        let first = rendezvous(&service, a_tx, b_rx);
        let second = rendezvous(&service, b_tx, a_rx);
        assert!(first.await.unwrap().unwrap(), "first reader met the second");
        assert!(
            second.await.unwrap().unwrap(),
            "second reader met the first"
        );
    }

    /// T2 and T5: a reader's whole batch sees one revision; a pending writer
    /// waits only for it, and a reader arriving after the writer is pending
    /// does not overtake it.
    #[tokio::test]
    async fn pending_writer_blocks_new_readers_and_waits_only_for_current_ones() {
        let service = Service::new(ConnectivityGraph::default(), 4, Lifecycle::new());
        let (first, entered, release) = held_reader(&service);
        entered.await.unwrap();

        let writer = service.clone();
        let write =
            tokio::spawn(async move { writer.execute(&Target::Default, vec![add(1)]).await });
        until_writer_pending(&service).await;

        let reader = service.clone();
        let late = tokio::spawn(async move {
            reader
                .execute(&Target::Default, vec![connected(1, 1)])
                .await
        });

        release.send(()).unwrap();
        assert_eq!(
            first.await.unwrap().unwrap(),
            ("0".to_string(), "0".to_string())
        );
        assert_eq!(write.await.unwrap().unwrap().metadata.state_version, "1");
        let late = late.await.unwrap().unwrap();
        assert_eq!(late.metadata.state_version, "1");
        assert!(matches!(
            late.outcomes.as_slice(),
            [Outcome::Connected { connected: true }]
        ));
    }

    /// T3: a reader that panics while a writer is queued makes the graph
    /// unavailable to that writer and to every later job.
    #[tokio::test]
    async fn reader_panic_refuses_the_queued_writer_and_later_jobs() {
        let service = Service::new(ConnectivityGraph::default(), 4, Lifecycle::new());
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let reader = service.clone();
        let panicking = tokio::spawn(async move {
            reader
                .run_read(JobKind::Batch, move |_| {
                    entered_tx.send(()).unwrap();
                    release_rx.recv_timeout(BOUND).unwrap();
                    panic!("reader panic");
                })
                .await
        });
        entered_rx.await.unwrap();
        let writer = service.clone();
        let queued =
            tokio::spawn(async move { writer.execute(&Target::Default, vec![add(1)]).await });
        until_writer_pending(&service).await;

        release_tx.send(()).unwrap();
        assert!(matches!(
            panicking.await.unwrap(),
            Err(ServiceError::Unavailable)
        ));
        assert!(matches!(
            queued.await.unwrap(),
            Err(ServiceError::Unavailable)
        ));
        assert!(service.is_unavailable());
        assert!(matches!(
            service
                .execute(&Target::Default, vec![connected(1, 1)])
                .await,
            Err(ServiceError::Unavailable)
        ));
        assert!(matches!(
            service.stats(&Target::Default).await,
            Err(ServiceError::Unavailable)
        ));
        assert_eq!(
            crate::lifecycle::readiness(&crate::Lifecycle::ready(), &service)
                .await
                .status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
        // The queued writer never ran.
        assert_eq!(service.graph.raw_read().graph.node_count(), 0);
        assert_eq!(service.permits().available_permits(), 4);
    }

    /// T4: a reader already inside the shared guard when another reader
    /// panics completes normally; the next job is refused.
    #[tokio::test]
    async fn concurrent_reader_of_a_panicking_reader_completes() {
        let service = Service::new(ConnectivityGraph::default(), 4, Lifecycle::new());
        let (survivor, entered, release) = held_reader(&service);
        entered.await.unwrap();

        let reader = service.clone();
        let panicking = tokio::spawn(async move {
            reader
                .run_read(JobKind::Batch, |_| -> () { panic!("reader panic") })
                .await
        });
        // The panicking reader entered the shared guard while the survivor
        // holds it (T1), so it has finished before the survivor is released.
        assert!(matches!(
            panicking.await.unwrap(),
            Err(ServiceError::Unavailable)
        ));
        assert!(service.is_unavailable());

        release.send(()).unwrap();
        assert_eq!(
            survivor.await.unwrap().unwrap(),
            ("0".to_string(), "0".to_string())
        );
        assert!(matches!(
            service
                .execute(&Target::Default, vec![connected(1, 1)])
                .await,
            Err(ServiceError::Unavailable)
        ));
    }

    async fn source_managed_session() -> (Service, String) {
        let config = crate::ServerConfig::default().with_mode(ServerMode::SourceManaged);
        let service =
            Service::with_config(ConnectivityGraph::default(), 4, Lifecycle::new(), &config);
        let instance_id = service.instance_id().to_string();
        service
            .register_session(
                &Target::Default,
                crate::api::SessionRequest {
                    instance_id: instance_id.clone(),
                    feeder_session_id: "f-1".into(),
                    feeder_epoch: 1,
                    lease_duration_ms: 10_000,
                },
            )
            .await
            .expect("session");
        (service, instance_id)
    }

    fn create_import(instance_id: &str) -> axum::body::Bytes {
        axum::body::Bytes::from(format!(
            r#"{{"mode":"create_only","instance_id":"{instance_id}","graph_id":"default","source_id":"pg-1","source_epoch":"ep-1","source_position":"pos-0","feeder_session_id":"f-1","feeder_epoch":1,"nodes":["1","2"],"edges":[["1","2"]]}}"#
        ))
    }

    /// T6: an import cannot publish while a reader holds the shared guard;
    /// that reader reports the old generation/revision/position tuple on
    /// entry and exit, and the next reader reports the new one whole.
    #[tokio::test]
    async fn import_publication_waits_for_readers_and_readers_see_whole_tuples() {
        let _clock = lock_clock_for_test().await;
        let (service, instance_id) = source_managed_session().await;
        let tuple = |state: &GraphState| {
            (
                state.sync.generation(),
                state.version_string(),
                state.sync.source_position().map(str::to_owned),
                state.graph.node_count(),
            )
        };

        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let reader = service.clone();
        let held = tokio::spawn(async move {
            reader
                .run_read(JobKind::Batch, move |state| {
                    let first = tuple(state);
                    entered_tx.send(()).unwrap();
                    release_rx.recv_timeout(BOUND).unwrap();
                    (first, tuple(state))
                })
                .await
        });
        entered_rx.await.unwrap();

        let importer = service.clone();
        let permit = service.acquire_import_permit().expect("import permit");
        let body = create_import(&instance_id);
        let import =
            tokio::spawn(
                async move { importer.import(&Target::Default, permit, body, None).await },
            );
        until_writer_pending(&service).await;

        release_tx.send(()).unwrap();
        let old = (0, "0".to_string(), None, 0);
        assert_eq!(held.await.unwrap().unwrap(), (old.clone(), old));
        let published = import.await.unwrap().expect("import");
        assert_eq!(published.generation, 1);

        let after = service
            .execute(&Target::Default, vec![connected(1, 2)])
            .await
            .expect("query");
        assert_eq!(after.metadata.generation, 1);
        assert_eq!(after.metadata.state_version, "0");
        assert_eq!(after.metadata.source_position.as_deref(), Some("pos-0"));
        assert!(matches!(
            after.outcomes.as_slice(),
            [Outcome::Connected { connected: true }]
        ));
    }

    /// T7: after the lease deadline a read reports `stale` without storing
    /// the transition; only a later writer (heartbeat) stores it.
    #[tokio::test]
    async fn read_path_derives_staleness_without_storing_it() {
        let _clock = lock_clock_for_test().await;
        let (service, instance_id) = source_managed_session().await;
        let permit = service.acquire_import_permit().expect("import permit");
        service
            .import(&Target::Default, permit, create_import(&instance_id), None)
            .await
            .expect("import");
        advance_clock(Duration::from_millis(10_001));

        let read = service
            .execute(&Target::Default, vec![connected(1, 2)])
            .await
            .expect("query");
        assert_eq!(read.metadata.sync_status, Some(SyncStatus::Stale));
        assert_eq!(
            service
                .stats(&Target::Default)
                .await
                .expect("stats")
                .snapshot
                .sync_status,
            Some(SyncStatus::Stale)
        );
        assert_eq!(
            service.graph.raw_read().sync.status(),
            SyncStatus::CatchingUp
        );

        let _ = service
            .heartbeat(
                &Target::Default,
                crate::api::HeartbeatRequest {
                    instance_id: instance_id.clone(),
                    feeder_session_id: "f-1".into(),
                    feeder_epoch: 1,
                },
            )
            .await;
        assert_eq!(service.graph.raw_read().sync.status(), SyncStatus::Stale);
        reset_clock();
    }

    // `reader_panic_marker_stores_before_the_guard_releases` moved to
    // knotrel-runtime (`graph::tests`), which now owns the reader marker.

    /// T9: exactly the three query variants take the read path, and the
    /// conversion back to an operation is lossless.
    #[test]
    fn query_classification_is_exact_and_lossless() {
        let n = WireNode;
        let operations = [
            add(1),
            Operation::Link {
                source: n(1),
                target: n(2),
            },
            Operation::Cut {
                source: n(1),
                target: n(2),
            },
            Operation::SetNodeActive {
                node: n(1),
                active: false,
            },
            Operation::SetEdgeEnabled {
                source: n(1),
                target: n(2),
                enabled: false,
            },
            Operation::RemoveNode { node: n(1) },
            connected(1, 2),
            Operation::NodeState { node: n(1) },
            Operation::EdgeState {
                source: n(1),
                target: n(2),
            },
        ];
        for operation in operations {
            let expect_query = matches!(
                operation,
                Operation::Connected { .. }
                    | Operation::NodeState { .. }
                    | Operation::EdgeState { .. }
            );
            let query = operation.as_query();
            assert_eq!(query.is_some(), expect_query, "{operation:?}");
            if let Some(query) = query {
                assert_eq!(
                    format!("{:?}", Operation::from(query)),
                    format!("{operation:?}")
                );
            }
        }
    }
}

/// B2 query limiter (`KNOTREL_MAX_CONCURRENT_QUERIES`,
/// `docs/design/b2-bounded-query-concurrency.md`, invariants I1–I6). Waits are
/// bounded and observed through channels, semaphore state or lock state;
/// nothing sleeps.
#[cfg(test)]
mod query_limiter_tests {
    use super::*;
    use crate::api::WireNode;
    use std::sync::atomic::AtomicBool;
    use std::sync::mpsc;

    const BOUND: Duration = Duration::from_secs(5);

    fn add(node: u64) -> Operation {
        Operation::AddNode {
            node: WireNode(node),
        }
    }

    fn connected(source: u64, target: u64) -> Operation {
        Operation::Connected {
            source: WireNode(source),
            target: WireNode(target),
        }
    }

    fn limited(limit: Option<usize>, capacity: usize) -> Service {
        let config = crate::ServerConfig::default()
            .with_metrics_enabled(true)
            .with_max_concurrent_queries(limit)
            .unwrap();
        Service::with_config(
            ConnectivityGraph::default(),
            capacity,
            Lifecycle::new(),
            &config,
        )
    }

    type HeldQuery = (
        tokio::task::JoinHandle<Result<(), ServiceError>>,
        tokio::sync::oneshot::Receiver<()>,
        mpsc::Sender<()>,
    );

    /// A limited query job that reports entry, then holds until released.
    fn held_query(service: &Service) -> HeldQuery {
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let reader = service.clone();
        let job = tokio::spawn(async move {
            reader
                .run_read_in(JobKind::Batch, true, move |_| {
                    entered_tx.send(()).unwrap();
                    release_rx.recv_timeout(BOUND).unwrap();
                })
                .await
        });
        (job, entered_rx, release_tx)
    }

    async fn until(mut condition: impl FnMut() -> bool) {
        tokio::time::timeout(BOUND, async {
            while !condition() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("condition reached");
    }

    /// I5: unset means no limiter object at all.
    #[test]
    fn unset_setting_creates_no_limiter() {
        let service = limited(None, 4);
        assert!(service.query_limiter().is_none());
        assert_eq!(
            service.telemetry().unwrap().query_limiter_waiting(),
            None,
            "no limiter metrics without the setting"
        );
    }

    /// I1 and I3: with K = 2, a third admitted query waits at the limiter,
    /// holding its admission permit and no worker, until one of the two
    /// running queries ends; then it runs.
    #[tokio::test]
    async fn limiter_bounds_running_queries_and_keeps_admission() {
        let service = limited(Some(2), 8);
        let limiter = Arc::clone(service.query_limiter().as_ref().unwrap());
        let (first, first_in, first_release) = held_query(&service);
        let (second, second_in, second_release) = held_query(&service);
        first_in.await.unwrap();
        second_in.await.unwrap();
        assert_eq!(limiter.available_permits(), 0);

        let (third, mut third_in, third_release) = held_query(&service);
        let telemetry = Arc::clone(service.telemetry().unwrap());
        until(|| telemetry.query_limiter_waiting() == Some(1)).await;
        assert_eq!(
            service.permits().available_permits(),
            8 - 3,
            "three admitted"
        );
        assert!(
            third_in.try_recv().is_err(),
            "the third waits at the limiter"
        );

        first_release.send(()).unwrap();
        first.await.unwrap().unwrap();
        tokio::time::timeout(BOUND, &mut third_in)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(telemetry.query_limiter_waiting(), Some(0));
        second_release.send(()).unwrap();
        third_release.send(()).unwrap();
        second.await.unwrap().unwrap();
        third.await.unwrap().unwrap();
        assert_eq!(limiter.available_permits(), 2);
        assert_eq!(service.permits().available_permits(), 8);
    }

    /// I4: a query abandoned while waiting at the limiter ran nothing and
    /// releases its admission permit and its waiting count.
    #[tokio::test]
    async fn abandoned_wait_releases_permits_and_runs_nothing() {
        let service = limited(Some(1), 4);
        let telemetry = Arc::clone(service.telemetry().unwrap());
        let (holder, holder_in, holder_release) = held_query(&service);
        holder_in.await.unwrap();

        let ran = Arc::new(AtomicBool::new(false));
        let waiter = {
            let service = service.clone();
            let ran = Arc::clone(&ran);
            tokio::spawn(async move {
                service
                    .run_read_limited(JobKind::Batch, move |_| ran.store(true, Ordering::SeqCst))
                    .await
            })
        };
        until(|| telemetry.query_limiter_waiting() == Some(1)).await;
        assert_eq!(service.permits().available_permits(), 4 - 2);
        waiter.abort();
        assert!(waiter.await.unwrap_err().is_cancelled());
        until(|| service.permits().available_permits() == 4 - 1).await;
        assert_eq!(telemetry.query_limiter_waiting(), Some(0));

        holder_release.send(()).unwrap();
        holder.await.unwrap().unwrap();
        assert!(!ran.load(Ordering::SeqCst), "the abandoned query never ran");
        assert_eq!(service.permits().available_permits(), 4);
    }

    /// I1 and the scope: with every limiter permit taken, writers, stats and
    /// inspection-free reads proceed; only all-query requests wait. Answers
    /// are unchanged once the permit returns (I2).
    #[tokio::test]
    async fn writers_and_stats_never_wait_on_the_limiter() {
        let service = limited(Some(1), 8);
        service
            .execute(&Target::Default, vec![add(1), add(2)])
            .await
            .unwrap();
        let limiter = Arc::clone(service.query_limiter().as_ref().unwrap());
        let taken = limiter.clone().acquire_owned().await.unwrap();

        let write = tokio::time::timeout(BOUND, service.execute(&Target::Default, vec![add(3)]))
            .await
            .expect("a writer does not wait on the limiter")
            .unwrap();
        assert_eq!(write.metadata.state_version, "3");
        tokio::time::timeout(BOUND, service.stats(&Target::Default))
            .await
            .expect("stats do not wait on the limiter")
            .unwrap();

        let query = {
            let service = service.clone();
            tokio::spawn(async move {
                service
                    .execute(&Target::Default, vec![connected(1, 2), connected(1, 1)])
                    .await
            })
        };
        let telemetry = Arc::clone(service.telemetry().unwrap());
        until(|| telemetry.query_limiter_waiting() == Some(1)).await;
        assert!(!query.is_finished(), "the query waits for the permit");
        drop(taken);
        let result = tokio::time::timeout(BOUND, query)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(matches!(
            result.outcomes.as_slice(),
            [
                Outcome::Connected { connected: false },
                Outcome::Connected { connected: true }
            ]
        ));
    }

    /// The limiter works without metrics: no telemetry, same answers.
    #[tokio::test]
    async fn limiter_without_metrics_answers_queries() {
        let config = crate::ServerConfig::default()
            .with_max_concurrent_queries(Some(1))
            .unwrap();
        let service =
            Service::with_config(ConnectivityGraph::default(), 4, Lifecycle::new(), &config);
        assert!(service.telemetry().is_none());
        service
            .execute(&Target::Default, vec![add(1), add(2)])
            .await
            .unwrap();
        let result = service
            .execute(&Target::Default, vec![connected(1, 2)])
            .await
            .unwrap();
        assert!(matches!(
            result.outcomes.as_slice(),
            [Outcome::Connected { connected: false }]
        ));
        assert_eq!(
            service
                .query_limiter()
                .as_ref()
                .unwrap()
                .available_permits(),
            1
        );
    }

    /// A mixed request (one mutation) is a writer and is not limited.
    #[tokio::test]
    async fn mixed_requests_are_writers_and_not_limited() {
        let service = limited(Some(1), 8);
        let limiter = Arc::clone(service.query_limiter().as_ref().unwrap());
        let _taken = limiter.clone().acquire_owned().await.unwrap();
        let result = tokio::time::timeout(
            BOUND,
            service.execute(&Target::Default, vec![add(1), connected(1, 1)]),
        )
        .await
        .expect("a mixed request does not wait on the limiter")
        .unwrap();
        assert!(matches!(
            result.outcomes.as_slice(),
            [_, Outcome::Connected { connected: true }]
        ));
    }
}

#[cfg(test)]
mod import_index_tests {
    use super::*;
    use crate::api::{ImportNode, WireEdge, WireNode};
    use crate::graph::NodeFilter;

    /// With inspection enabled the import candidate carries a node index
    /// covering explicit nodes and edge endpoints, in ascending ID order.
    #[test]
    fn import_candidate_builds_the_inspection_index() {
        let nodes = vec![ImportNode {
            node: WireNode(42),
            active: None,
        }];
        let edges = vec![WireEdge {
            source: WireNode(u64::MAX),
            target: WireNode(7),
            enabled: None,
        }];
        let graph = build_import_candidate(
            nodes,
            edges,
            EngineConfig::CompactBfs,
            knotrel_core::GraphLimits::default(),
            false,
            true,
        )
        .unwrap();
        let page = graph.list_nodes(None, 10, NodeFilter::All).unwrap();
        let ids: Vec<u64> = page.nodes.iter().map(|record| record.node).collect();
        assert_eq!(ids, [7, 42, u64::MAX]);
        assert_eq!(page.next_after, None);
    }
}

/// Jobs on created graphs (#155 G2): the tenant pending-job quota, per-graph
/// fail-stop and deletion between lookup and admission.
#[cfg(test)]
#[path = "durable_tests.rs"]
mod durable_tests;

#[cfg(test)]
mod per_graph_tests {
    use super::*;
    use axum::body::{Body, to_bytes};
    use axum::http::Request;
    use tower::ServiceExt;

    fn config(max_pending_jobs: usize) -> crate::ServerConfig {
        crate::ServerConfig::default()
            .with_metrics_enabled(true)
            .with_inspection(true)
            .with_tenant_quotas(4, max_pending_jobs, 1)
            .expect("valid quotas")
    }

    /// A service whose default graph keeps the inspection order, so the
    /// inspection routes are enabled.
    fn service(config: &crate::ServerConfig) -> Service {
        let topology = crate::graph::Topology::Plain(ConnectivityGraph::default());
        let graph = ServiceGraph::from_parts(topology, Some(Default::default()));
        Service::with_config(graph, 8, Lifecycle::ready(), config)
    }

    fn created(service: &Service) -> Target {
        created_with_handle(service).0
    }

    #[test]
    fn durable_errors_never_reach_a_feeder_and_created_targets_name_their_tenant() {
        for error in [
            ServiceError::DurabilityFailed,
            ServiceError::IdempotencyKeyReused,
        ] {
            assert!(matches!(
                FeederError::from_service(error, Lane::FeederControl),
                FeederError::Unavailable
            ));
        }
        let service = service(&crate::ServerConfig::default());
        assert_eq!(created(&service).tenant().as_deref(), Some("acme"));
        assert_eq!(Target::Default.tenant(), None);
    }

    /// A created graph restored at startup is `loading` until its state is
    /// installed: its requests answer 503 `unavailable` on the per-graph
    /// routes (http-api.md, "Snapshots of created graphs"), not the 409
    /// `graph_unavailable` of a failed graph, and it serves once installed.
    #[tokio::test]
    async fn a_loading_created_graph_answers_503_unavailable_until_installed() {
        let service = service(&crate::ServerConfig::default());
        let tenant = knotrel_runtime::TenantId::new("acme").expect("valid tenant");
        let limits = AdmissionLimits::new(8, 1, FEEDER_CONTROL_PERMITS).expect("valid limits");
        let loading = service
            .runtime()
            .create_loading(&tenant, limits)
            .expect("quota allows a graph");
        let target = Target::Graph(Arc::new(ScopedGraph::new(
            loading.handle(),
            ServerMode::Standalone,
        )));
        let error = service.execute(&target, vec![add(1)]).await.unwrap_err();
        assert_eq!(error, ServiceError::Loading);
        let response = crate::api::service_error_on(&target, error);
        assert_eq!(
            response.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
        let body = to_bytes(response.into_body(), 1 << 16).await.unwrap();
        let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(body["code"], "unavailable", "{body}");
        assert_eq!(
            service.stats(&target).await.unwrap_err(),
            ServiceError::Loading
        );
        // A feeder request is refused the same way.
        let feeder = FeederError::from_service(ServiceError::Loading, Lane::FeederControl);
        assert!(matches!(feeder, FeederError::Loading));
        assert_eq!(
            crate::api::feeder_error(feeder).status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
        assert!(matches!(
            import_refusal(AdmitError::Loading, false),
            FeederError::Loading
        ));

        let state = GraphState::new(ServiceGraph::from(ConnectivityGraph::default()), 16);
        loading.finish(state).expect("not deleted");
        assert!(service.execute(&target, vec![add(1)]).await.is_ok());
    }

    fn created_with_handle(service: &Service) -> (Target, GraphHandle<GraphState>) {
        created_in_mode(service, ServerMode::Standalone)
    }

    fn created_in_mode(service: &Service, mode: ServerMode) -> (Target, GraphHandle<GraphState>) {
        let tenant = knotrel_runtime::TenantId::new("acme").expect("valid tenant");
        let limits = AdmissionLimits::new(8, 1, FEEDER_CONTROL_PERMITS).expect("valid limits");
        let state = GraphState::new(ServiceGraph::from(ConnectivityGraph::default()), 16);
        let handle = service
            .runtime()
            .create(&tenant, limits, state)
            .expect("quota allows a graph");
        let target = Target::Graph(Arc::new(ScopedGraph::new(handle.clone(), mode)));
        (target, handle)
    }

    fn add(node: u64) -> Operation {
        Operation::AddNode {
            node: crate::api::WireNode(node),
        }
    }

    async fn rejected(service: &Service, config: &crate::ServerConfig, reason: &str) -> String {
        let app =
            crate::build_router_from_service(service.clone(), config.clone(), Lifecycle::ready());
        let response = app
            .oneshot(Request::get("/metrics").body(Body::empty()).unwrap())
            .await
            .unwrap();
        let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        let text = String::from_utf8(bytes.to_vec()).unwrap();
        let series =
            format!(r#"knotrel_requests_rejected_total{{reason="{reason}",lane="none"}} "#);
        text.lines()
            .find_map(|line| line.strip_prefix(&series))
            .expect("the rejection series is exported")
            .to_owned()
    }

    #[tokio::test]
    async fn a_tenant_at_its_pending_quota_is_refused_and_counted_without_labels() {
        let config = config(1);
        let service = service(&config);
        let target = created(&service);
        let held = service
            .admit_on(&target, Lane::Shared)
            .expect("the first job takes the tenant's only slot");
        assert_eq!(
            service.execute(&target, vec![add(1)]).await.unwrap_err(),
            ServiceError::TenantQuota
        );
        assert_eq!(rejected(&service, &config, "tenant_quota").await, "1");
        // The default graph has no quota and is not affected.
        assert!(
            service
                .execute(&Target::Default, vec![add(1)])
                .await
                .is_ok()
        );
        drop(held);
        let outcome = service.execute(&target, vec![add(1)]).await.unwrap();
        assert_eq!(outcome.metadata.graph_id, target.graph_id());
        assert_eq!(rejected(&service, &config, "tenant_quota").await, "1");
    }

    #[tokio::test]
    async fn a_failed_graph_refuses_work_while_others_keep_serving() {
        let config = config(8);
        let service = service(&config);
        let failed = created(&service);
        let healthy = created(&service);
        failed.handle(&service).fail();
        assert_eq!(
            service.execute(&failed, vec![add(1)]).await.unwrap_err(),
            ServiceError::Unavailable
        );
        assert!(service.execute(&healthy, vec![add(1)]).await.is_ok());
        assert!(service.stats(&Target::Default).await.is_ok());
        assert!(
            !service.is_unavailable(),
            "readiness follows the default graph"
        );
        let response = crate::api::service_error_on(&failed, ServiceError::Unavailable);
        assert_eq!(response.status(), axum::http::StatusCode::CONFLICT);
        let inspected = crate::api::list_edges_on(&service, &failed, Ok(Vec::new())).await;
        assert_eq!(inspected.status(), axum::http::StatusCode::CONFLICT);
        let body = to_bytes(inspected.into_body(), 1 << 16).await.unwrap();
        assert!(String::from_utf8_lossy(&body).contains("graph_unavailable"));
        let default = crate::api::service_error_on(&Target::Default, ServiceError::Unavailable);
        assert_eq!(
            default.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
    }

    /// A job reaching an uninitialized `source_managed` graph is refused by
    /// the graph's own synchronization state, with its identifier.
    #[tokio::test]
    async fn an_uninitialized_source_managed_graph_refuses_jobs_with_its_identifier() {
        let config = config(8);
        let service = service(&config);
        let (target, _) = created_in_mode(&service, ServerMode::SourceManaged);
        let refused = service.execute(&target, vec![add(1)]).await.unwrap();
        assert_eq!(refused.metadata.graph_id, target.graph_id());
        assert!(matches!(
            refused.outcomes.as_slice(),
            [Outcome::Error {
                code: ErrorCode::Uninitialized,
                ..
            }]
        ));
    }

    #[tokio::test]
    async fn a_graph_deleted_after_its_lookup_is_gone() {
        let config = config(8);
        let service = service(&config);
        let (target, handle) = created_with_handle(&service);
        let _deletion = service
            .runtime()
            .delete(handle.tenant(), handle.id())
            .expect("the graph exists");
        assert_eq!(
            service.stats(&target).await.unwrap_err(),
            ServiceError::GraphGone
        );
        let response = crate::api::service_error_on(&target, ServiceError::GraphGone);
        assert_eq!(response.status(), axum::http::StatusCode::NOT_FOUND);
        assert_eq!(rejected(&service, &config, "unavailable").await, "0");
    }

    /// The headers of a feeder request to `service`.
    fn feeder_headers(service: &Service) -> axum::http::HeaderMap {
        let mut headers = axum::http::HeaderMap::new();
        let instance = axum::http::HeaderValue::from_str(service.instance_id()).unwrap();
        headers.insert(crate::api::INSTANCE_ID_HEADER, instance);
        headers.insert(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("application/json"),
        );
        headers
    }

    #[test]
    fn import_admission_refusals() {
        assert_eq!(
            import_refusal(AdmitError::Deleting, false),
            FeederError::GraphGone
        );
        assert_eq!(
            import_refusal(AdmitError::Deleting, true),
            FeederError::Unavailable
        );
    }

    #[tokio::test]
    async fn feeding_a_failed_or_deleted_graph_is_refused() {
        let config = config(8);
        let service = service(&config);
        let headers = feeder_headers(&service);

        // A failed graph refuses feeder requests with 409 before any work,
        // and an import that reaches it anyway is refused unapplied.
        let (failed, handle) = created_in_mode(&service, ServerMode::SourceManaged);
        handle.fail();
        let body = axum::body::Body::from("{}");
        let refused = crate::api::feeder_import_on(&service, &failed, &headers, body).await;
        assert_eq!(refused.status(), axum::http::StatusCode::CONFLICT);
        assert_eq!(rejected(&service, &config, "unavailable").await, "1");

        // A graph deleted after its lookup is gone: 404, nothing counted.
        let (deleted, handle) = created_in_mode(&service, ServerMode::SourceManaged);
        let _deletion = service
            .runtime()
            .delete(handle.tenant(), handle.id())
            .expect("the graph exists");
        let body = axum::body::Body::from("{}");
        let gone = crate::api::feeder_import_on(&service, &deleted, &headers, body).await;
        assert_eq!(gone.status(), axum::http::StatusCode::NOT_FOUND);
        assert_eq!(rejected(&service, &config, "unavailable").await, "1");
    }
}
