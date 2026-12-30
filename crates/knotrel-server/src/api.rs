//! Wire types and HTTP handlers for the versioned graph API.

use crate::graph::{LifecycleFailure, ServiceGraph};
use crate::service::{Service, ServiceError, Target};
use axum::{
    Json,
    body::Bytes,
    extract::{FromRequest, Path, Query as QueryString, Request, State},
    http::{HeaderMap, HeaderName, StatusCode, header::CONTENT_TYPE},
    response::{IntoResponse, Response},
};
use knotrel_core::{GraphError, LifecycleError};
use serde::{Deserialize, Serialize};

/// Registered HTTP route templates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Route {
    Health,
    Ready,
    ClusterReady,
    Metrics,
    Info,
    Stats,
    Operations,
    Batch,
    Import,
    FeederSession,
    FeederHeartbeat,
    FeederImport,
    FeederEvents,
    FeederGap,
    FeederBarrier,
    Nodes,
    Node,
    NodeEdges,
    Edges,
    Graphs,
    Graph,
    Snapshots,
    Backups,
    Backup,
    BackupRestore,
    ClusterNodes,
    ClusterGraphs,
    ClusterGraph,
    ClusterGraphMove,
    ClusterNodeDrain,
    ClusterGraphAdopt,
    ClusterGraphPromote,
    ClusterCopies,
    ClusterCopy,
    ClusterCopyRelease,
}

impl Route {
    pub(crate) const ALL: [Self; 35] = [
        Self::Health,
        Self::Ready,
        Self::ClusterReady,
        Self::Metrics,
        Self::Info,
        Self::Stats,
        Self::Operations,
        Self::Batch,
        Self::Import,
        Self::FeederSession,
        Self::FeederHeartbeat,
        Self::FeederImport,
        Self::FeederEvents,
        Self::FeederGap,
        Self::FeederBarrier,
        Self::Nodes,
        Self::Node,
        Self::NodeEdges,
        Self::Edges,
        Self::Graphs,
        Self::Graph,
        Self::Snapshots,
        Self::Backups,
        Self::Backup,
        Self::BackupRestore,
        Self::ClusterNodes,
        Self::ClusterGraphs,
        Self::ClusterGraph,
        Self::ClusterGraphMove,
        Self::ClusterNodeDrain,
        Self::ClusterGraphAdopt,
        Self::ClusterGraphPromote,
        Self::ClusterCopies,
        Self::ClusterCopy,
        Self::ClusterCopyRelease,
    ];

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Health => "/health",
            Self::Ready => "/ready",
            Self::ClusterReady => "/ready/cluster",
            Self::Metrics => "/metrics",
            Self::Info => "/v1/info",
            Self::Stats => "/v1/stats",
            Self::Operations => "/v1/operations",
            Self::Batch => "/v1/batch",
            Self::Import => "/v1/import",
            Self::FeederSession => "/v1/feeder/session",
            Self::FeederHeartbeat => "/v1/feeder/heartbeat",
            Self::FeederImport => "/v1/feeder/import",
            Self::FeederEvents => "/v1/feeder/events",
            Self::FeederGap => "/v1/feeder/gap",
            Self::FeederBarrier => "/v1/feeder/barrier",
            Self::Nodes => "/v1/nodes",
            Self::Node => "/v1/nodes/{node}",
            Self::NodeEdges => "/v1/nodes/{node}/edges",
            Self::Edges => "/v1/edges",
            Self::Graphs => "/v1/graphs",
            Self::Graph => "/v1/graphs/{graph_id}",
            Self::Snapshots => "/v1/snapshots",
            Self::Backups => "/v1/backups",
            Self::Backup => "/v1/backups/{backup_id}",
            Self::BackupRestore => "/v1/backups/{backup_id}/restore",
            Self::ClusterNodes => "/v1/cluster/nodes",
            Self::ClusterGraphs => "/v1/cluster/graphs",
            Self::ClusterGraph => "/v1/cluster/graphs/{graph_id}",
            Self::ClusterGraphMove => "/v1/cluster/graphs/{graph_id}/move",
            Self::ClusterNodeDrain => "/v1/cluster/nodes/{node}/drain",
            Self::ClusterGraphAdopt => "/v1/cluster/graphs/{graph_id}/adopt",
            Self::ClusterGraphPromote => "/v1/cluster/graphs/{graph_id}/promote",
            Self::ClusterCopies => "/v1/cluster/copies",
            Self::ClusterCopy => "/v1/cluster/copies/{graph_id}",
            Self::ClusterCopyRelease => "/v1/cluster/copies/{graph_id}/release",
        }
    }
}

/// Route templates of the per-graph routes (`/v1/graphs/{graph_id}/...`,
/// #155). They are kept apart from [`Route`]: their handlers resolve the
/// tenant and authorize through [`crate::auth::graph_scope`], so the
/// authentication middleware's route table does not list them, while the
/// HTTP metrics use them as bounded `route` label values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum GraphRoute {
    Operations,
    Batch,
    Stats,
    Nodes,
    Node,
    NodeEdges,
    Edges,
    FeederSession,
    FeederHeartbeat,
    FeederImport,
    FeederEvents,
    FeederGap,
    FeederBarrier,
    Snapshots,
    Backups,
    Replace,
    Import,
}

impl GraphRoute {
    pub(crate) const ALL: [Self; 17] = [
        Self::Operations,
        Self::Batch,
        Self::Stats,
        Self::Nodes,
        Self::Node,
        Self::NodeEdges,
        Self::Edges,
        Self::FeederSession,
        Self::FeederHeartbeat,
        Self::FeederImport,
        Self::FeederEvents,
        Self::FeederGap,
        Self::FeederBarrier,
        Self::Snapshots,
        Self::Backups,
        Self::Replace,
        Self::Import,
    ];

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Operations => "/v1/graphs/{graph_id}/operations",
            Self::Batch => "/v1/graphs/{graph_id}/batch",
            Self::Stats => "/v1/graphs/{graph_id}/stats",
            Self::Nodes => "/v1/graphs/{graph_id}/nodes",
            Self::Node => "/v1/graphs/{graph_id}/nodes/{node}",
            Self::NodeEdges => "/v1/graphs/{graph_id}/nodes/{node}/edges",
            Self::Edges => "/v1/graphs/{graph_id}/edges",
            Self::FeederSession => "/v1/graphs/{graph_id}/feeder/session",
            Self::FeederHeartbeat => "/v1/graphs/{graph_id}/feeder/heartbeat",
            Self::FeederImport => "/v1/graphs/{graph_id}/feeder/import",
            Self::FeederEvents => "/v1/graphs/{graph_id}/feeder/events",
            Self::FeederGap => "/v1/graphs/{graph_id}/feeder/gap",
            Self::FeederBarrier => "/v1/graphs/{graph_id}/feeder/barrier",
            Self::Snapshots => "/v1/graphs/{graph_id}/snapshots",
            Self::Backups => "/v1/graphs/{graph_id}/backups",
            Self::Replace => "/v1/graphs/{graph_id}/replace",
            Self::Import => "/v1/graphs/{graph_id}/import",
        }
    }
}

pub(crate) const INSTANCE_ID_HEADER: HeaderName = HeaderName::from_static("x-knotrel-instance-id");
pub(crate) const GRAPH_ID_HEADER: HeaderName = HeaderName::from_static("x-knotrel-graph-id");
pub(crate) const GENERATION_HEADER: HeaderName = HeaderName::from_static("x-knotrel-generation");
pub(crate) const STATE_VERSION_HEADER: HeaderName =
    HeaderName::from_static("x-knotrel-state-version");
pub(crate) const SOURCE_POSITION_HEADER: HeaderName =
    HeaderName::from_static("x-knotrel-source-position");
pub(crate) const SYNC_STATUS_HEADER: HeaderName = HeaderName::from_static("x-knotrel-sync-status");

pub(crate) const DEFAULT_GRAPH_ID: &str = "default";
pub(crate) const MIN_LEASE_DURATION_MS: u64 = 1_000;
pub(crate) const MAX_LEASE_DURATION_MS: u64 = 60_000;
pub(crate) const MAX_EVENT_ID_BYTES: usize = 64;
pub(crate) const MAX_SOURCE_POSITION_BYTES: usize = 256;

/// Stable error identifiers serialized by the HTTP API.
///
/// Serialized as [`ErrorCode::as_str`], the single spelling of every code.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ErrorCode {
    /// An adoption on control-plane layout 2 that the operator has not
    /// assigned to the receiving node yet (ADR 0047; cluster mode,
    /// experimental, new in 1.8).
    AdoptionNotAssigned,
    /// An operator's adoption of a lost owner's graph is refused (cluster
    /// mode, experimental, new in 1.5).
    AdoptionRefused,
    AuthorityMismatch,
    BackupCorrupt,
    BackupExists,
    BackupInProgress,
    BackupIncomplete,
    BackupNotFound,
    BackupUnsupported,
    BackupUnsupportedVersion,
    BackupsDisabled,
    BarrierNotReached,
    BarrierPositionMismatch,
    Busy,
    /// Cluster-scope backup discovery is disabled: it needs internal
    /// mutual TLS ([ADR 0046], cluster mode, experimental, new in 1.8).
    ///
    /// [ADR 0046]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0046-backup-discovery-over-the-internal-listener.md
    ClusterDiscoveryDisabled,
    /// The cluster administration routes name a node that is not registered
    /// (cluster mode, experimental, new in 1.5).
    ClusterNodeNotFound,
    /// This node cannot read the cluster catalog (cluster mode,
    /// experimental, new in 1.5).
    ClusterUnavailable,
    /// A write was applied but its owner's lease could not be confirmed
    /// before the answer (cluster mode, experimental, new in 1.5).
    CommitUnconfirmed,
    ConflictingDuplicate,
    /// A quarantined copy does not verify, so it is not released (cluster
    /// mode, experimental, new in 1.9).
    CopyCorrupt,
    Desynchronized,
    DirectMutationDisabled,
    DurabilityFailed,
    EdgeLimitExceeded,
    EventFailed,
    FencedFeederSession,
    Forbidden,
    GenerationExhausted,
    GraphAlreadyInitialized,
    GraphDesynchronized,
    GraphIdTaken,
    /// Loading an unloaded `bounded` graph from its files failed
    /// (experimental, new in 1.4).
    GraphLoadFailed,
    /// The graph is in the write cutover of a planned move (cluster mode,
    /// experimental, new in 1.5).
    GraphMoving,
    GraphNotFound,
    /// Another node owns the graph (cluster mode, experimental, new in 1.5).
    GraphNotOwned,
    /// This node cannot answer for the graph (cluster mode, experimental,
    /// new in 1.5).
    GraphOwnerUnavailable,
    GraphQuotaExceeded,
    /// The graph has replicas, so its content cannot be replaced as a whole
    /// (cluster mode, experimental, new in 1.9).
    GraphReplicated,
    GraphTooLarge,
    GraphUnavailable,
    GraphUninitialized,
    IdempotencyKeyReused,
    IdempotencyWindowFull,
    ImportInProgress,
    ImportStalled,
    InspectionDisabled,
    InspectionUnsupported,
    InvalidBatchSize,
    InvalidCursor,
    InvalidEdge,
    InvalidGraphId,
    InvalidInstanceId,
    InvalidLeaseDuration,
    InvalidNode,
    InvalidRequest,
    LeaseExpired,
    Loading,
    MemoryBudgetExceeded,
    MemoryBusy,
    ModeConflict,
    /// A requested move or its withdrawal is refused (cluster mode,
    /// experimental, new in 1.5).
    MoveRefused,
    NodeLimitExceeded,
    NothingToBackUp,
    OutOfOrderSequence,
    PayloadTooLarge,
    PersistenceUnavailable,
    PreconditionFailed,
    /// The operator has not assigned the promotion of a replica to the
    /// receiving node yet (ADR 0042; cluster mode, experimental, new in 1.9).
    PromotionNotAssigned,
    /// The promotion of a replica is refused (cluster mode, experimental, new
    /// in 1.9).
    PromotionRefused,
    RateLimited,
    /// The release of a copy is refused (cluster mode, experimental, new in
    /// 1.9).
    ReleaseRefused,
    /// The replicas of a graph are too far behind its leader (cluster mode,
    /// experimental, new in 1.9).
    ReplicationLagging,
    /// The replicas of a graph have no place (cluster mode, experimental, new
    /// in 1.9).
    ReplicationNoPlacement,
    /// The node runs without internal mutual TLS, which replication needs
    /// (experimental, new in 1.9).
    ReplicationRequiresMutualTls,
    /// Too few nodes of a replicated graph are in sync (cluster mode,
    /// experimental, new in 1.9).
    ReplicationUnavailable,
    /// The server or its cluster cannot replicate a graph (experimental, new in
    /// 1.9).
    ReplicationUnsupported,
    RequestTimeout,
    SelfLoop,
    SequenceExhausted,
    SessionRequired,
    ShuttingDown,
    SnapshotFailed,
    SnapshotInProgress,
    SnapshotsDisabled,
    SourceEpochMismatch,
    SourceMismatch,
    SourcePredecessorMismatch,
    StaleGeneration,
    StaleInstanceId,
    SupersededBarrier,
    TooManyConnections,
    TopologyLifecycleDisabled,
    Unauthenticated,
    Unavailable,
    Uninitialized,
    UnknownEdge,
    UnknownNode,
    UnverifiableDuplicate,
    /// On control-plane layout 2, only another node may make this change:
    /// send the request to the node the message names (cluster mode,
    /// experimental, new in 1.8).
    WrongNode,
}

impl ErrorCode {
    #[cfg(test)]
    pub(crate) const ALL: [Self; 99] = [
        Self::AdoptionNotAssigned,
        Self::AdoptionRefused,
        Self::AuthorityMismatch,
        Self::BackupCorrupt,
        Self::BackupExists,
        Self::BackupInProgress,
        Self::BackupIncomplete,
        Self::BackupNotFound,
        Self::BackupUnsupported,
        Self::BackupUnsupportedVersion,
        Self::BackupsDisabled,
        Self::BarrierNotReached,
        Self::BarrierPositionMismatch,
        Self::Busy,
        Self::ClusterDiscoveryDisabled,
        Self::ClusterNodeNotFound,
        Self::ClusterUnavailable,
        Self::CommitUnconfirmed,
        Self::ConflictingDuplicate,
        Self::CopyCorrupt,
        Self::Desynchronized,
        Self::DirectMutationDisabled,
        Self::DurabilityFailed,
        Self::EdgeLimitExceeded,
        Self::EventFailed,
        Self::FencedFeederSession,
        Self::Forbidden,
        Self::GenerationExhausted,
        Self::GraphAlreadyInitialized,
        Self::GraphDesynchronized,
        Self::GraphIdTaken,
        Self::GraphLoadFailed,
        Self::GraphMoving,
        Self::GraphNotFound,
        Self::GraphNotOwned,
        Self::GraphOwnerUnavailable,
        Self::GraphQuotaExceeded,
        Self::GraphReplicated,
        Self::GraphTooLarge,
        Self::GraphUnavailable,
        Self::GraphUninitialized,
        Self::IdempotencyKeyReused,
        Self::IdempotencyWindowFull,
        Self::ImportInProgress,
        Self::ImportStalled,
        Self::InspectionDisabled,
        Self::InspectionUnsupported,
        Self::InvalidBatchSize,
        Self::InvalidCursor,
        Self::InvalidEdge,
        Self::InvalidGraphId,
        Self::InvalidInstanceId,
        Self::InvalidLeaseDuration,
        Self::InvalidNode,
        Self::InvalidRequest,
        Self::LeaseExpired,
        Self::Loading,
        Self::MemoryBudgetExceeded,
        Self::MemoryBusy,
        Self::ModeConflict,
        Self::MoveRefused,
        Self::NodeLimitExceeded,
        Self::NothingToBackUp,
        Self::OutOfOrderSequence,
        Self::PayloadTooLarge,
        Self::PersistenceUnavailable,
        Self::PreconditionFailed,
        Self::PromotionNotAssigned,
        Self::PromotionRefused,
        Self::RateLimited,
        Self::ReleaseRefused,
        Self::ReplicationLagging,
        Self::ReplicationNoPlacement,
        Self::ReplicationRequiresMutualTls,
        Self::ReplicationUnavailable,
        Self::ReplicationUnsupported,
        Self::RequestTimeout,
        Self::SelfLoop,
        Self::SequenceExhausted,
        Self::SessionRequired,
        Self::ShuttingDown,
        Self::SnapshotFailed,
        Self::SnapshotInProgress,
        Self::SnapshotsDisabled,
        Self::SourceEpochMismatch,
        Self::SourceMismatch,
        Self::SourcePredecessorMismatch,
        Self::StaleGeneration,
        Self::StaleInstanceId,
        Self::SupersededBarrier,
        Self::TooManyConnections,
        Self::TopologyLifecycleDisabled,
        Self::Unauthenticated,
        Self::Unavailable,
        Self::Uninitialized,
        Self::UnknownEdge,
        Self::UnknownNode,
        Self::UnverifiableDuplicate,
        Self::WrongNode,
    ];

    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::AdoptionNotAssigned => "adoption_not_assigned",
            Self::AdoptionRefused => "adoption_refused",
            Self::AuthorityMismatch => "authority_mismatch",
            Self::BackupCorrupt => "backup_corrupt",
            Self::BackupExists => "backup_exists",
            Self::BackupInProgress => "backup_in_progress",
            Self::BackupIncomplete => "backup_incomplete",
            Self::BackupNotFound => "backup_not_found",
            Self::BackupUnsupported => "backup_unsupported",
            Self::BackupUnsupportedVersion => "backup_unsupported_version",
            Self::BackupsDisabled => "backups_disabled",
            Self::BarrierNotReached => "barrier_not_reached",
            Self::BarrierPositionMismatch => "barrier_position_mismatch",
            Self::Busy => "busy",
            Self::ClusterNodeNotFound => "cluster_node_not_found",
            Self::ClusterDiscoveryDisabled => "cluster_discovery_disabled",
            Self::ClusterUnavailable => "cluster_unavailable",
            Self::CommitUnconfirmed => "commit_unconfirmed",
            Self::ConflictingDuplicate => "conflicting_duplicate",
            Self::CopyCorrupt => "copy_corrupt",
            Self::Desynchronized => "desynchronized",
            Self::DirectMutationDisabled => "direct_mutation_disabled",
            Self::DurabilityFailed => "durability_failed",
            Self::EdgeLimitExceeded => "edge_limit_exceeded",
            Self::EventFailed => "event_failed",
            Self::FencedFeederSession => "fenced_feeder_session",
            Self::Forbidden => "forbidden",
            Self::GenerationExhausted => "generation_exhausted",
            Self::GraphAlreadyInitialized => "graph_already_initialized",
            Self::GraphDesynchronized => "graph_desynchronized",
            Self::GraphIdTaken => "graph_id_taken",
            Self::GraphNotFound => "graph_not_found",
            Self::GraphMoving => "graph_moving",
            Self::GraphNotOwned => "graph_not_owned",
            Self::GraphOwnerUnavailable => "graph_owner_unavailable",
            Self::GraphLoadFailed => "graph_load_failed",
            Self::GraphQuotaExceeded => "graph_quota_exceeded",
            Self::GraphReplicated => "graph_replicated",
            Self::GraphTooLarge => "graph_too_large",
            Self::GraphUnavailable => "graph_unavailable",
            Self::GraphUninitialized => "graph_uninitialized",
            Self::IdempotencyKeyReused => "idempotency_key_reused",
            Self::IdempotencyWindowFull => "idempotency_window_full",
            Self::ImportInProgress => "import_in_progress",
            Self::ImportStalled => "import_stalled",
            Self::InspectionDisabled => "inspection_disabled",
            Self::InspectionUnsupported => "inspection_unsupported",
            Self::InvalidBatchSize => "invalid_batch_size",
            Self::InvalidCursor => "invalid_cursor",
            Self::InvalidEdge => "invalid_edge",
            Self::InvalidGraphId => "invalid_graph_id",
            Self::InvalidInstanceId => "invalid_instance_id",
            Self::InvalidLeaseDuration => "invalid_lease_duration",
            Self::InvalidNode => "invalid_node",
            Self::InvalidRequest => "invalid_request",
            Self::LeaseExpired => "lease_expired",
            Self::Loading => "loading",
            Self::MemoryBudgetExceeded => "memory_budget_exceeded",
            Self::MemoryBusy => "memory_busy",
            Self::ModeConflict => "mode_conflict",
            Self::MoveRefused => "move_refused",
            Self::NodeLimitExceeded => "node_limit_exceeded",
            Self::NothingToBackUp => "nothing_to_back_up",
            Self::OutOfOrderSequence => "out_of_order_sequence",
            Self::PayloadTooLarge => "payload_too_large",
            Self::PersistenceUnavailable => "persistence_unavailable",
            Self::PreconditionFailed => "precondition_failed",
            Self::PromotionNotAssigned => "promotion_not_assigned",
            Self::PromotionRefused => "promotion_refused",
            Self::RateLimited => "rate_limited",
            Self::ReleaseRefused => "release_refused",
            Self::ReplicationLagging => "replication_lagging",
            Self::ReplicationNoPlacement => "replication_no_placement",
            Self::ReplicationRequiresMutualTls => "replication_requires_mutual_tls",
            Self::ReplicationUnavailable => "replication_unavailable",
            Self::ReplicationUnsupported => "replication_unsupported",
            Self::RequestTimeout => "request_timeout",
            Self::SelfLoop => "self_loop",
            Self::SequenceExhausted => "sequence_exhausted",
            Self::SessionRequired => "session_required",
            Self::ShuttingDown => "shutting_down",
            Self::SnapshotFailed => "snapshot_failed",
            Self::SnapshotInProgress => "snapshot_in_progress",
            Self::SnapshotsDisabled => "snapshots_disabled",
            Self::SourceEpochMismatch => "source_epoch_mismatch",
            Self::SourceMismatch => "source_mismatch",
            Self::SourcePredecessorMismatch => "source_predecessor_mismatch",
            Self::StaleGeneration => "stale_generation",
            Self::StaleInstanceId => "stale_instance_id",
            Self::SupersededBarrier => "superseded_barrier",
            Self::TooManyConnections => "too_many_connections",
            Self::TopologyLifecycleDisabled => "topology_lifecycle_disabled",
            Self::Unauthenticated => "unauthenticated",
            Self::Unavailable => "unavailable",
            Self::Uninitialized => "uninitialized",
            Self::UnknownEdge => "unknown_edge",
            Self::UnknownNode => "unknown_node",
            Self::UnverifiableDuplicate => "unverifiable_duplicate",
            Self::WrongNode => "wrong_node",
        }
    }
}

impl Serialize for ErrorCode {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

/// A decimal-string node identifier with lossless JSON representation.
///
/// Deserialization parses the borrowed JSON string directly, so no `String`
/// is allocated per identifier; imports can carry millions of them. Accepted
/// input and every rejection message match the former `try_from = "String"`
/// implementation (see `wire_node_json_contract_is_preserved`).
#[derive(Debug, Clone, Copy)]
pub(crate) struct WireNode(pub(crate) u64);

impl WireNode {
    /// Parses a nonempty string of ASCII decimal digits in O(len) time.
    pub(crate) fn parse(value: &str) -> Result<Self, &'static str> {
        if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err("node IDs must be nonempty strings of ASCII decimal digits");
        }
        value.parse().map(Self).map_err(|_| "node ID exceeds u64")
    }
}

impl<'de> Deserialize<'de> for WireNode {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct WireNodeVisitor;

        impl serde::de::Visitor<'_> for WireNodeVisitor {
            type Value = WireNode;

            // Same expectation as `String`'s visitor, so type errors read alike.
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a string")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<WireNode, E> {
                WireNode::parse(value).map_err(E::custom)
            }
        }

        deserializer.deserialize_str(WireNodeVisitor)
    }
}

/// A pair of wire nodes representing an edge.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WireEdge {
    pub(crate) source: WireNode,
    pub(crate) target: WireNode,
    /// Import-only edge flag; absent means enabled. Requires lifecycle
    /// support even when `true`. `null` is rejected.
    #[serde(default, deserialize_with = "present_flag")]
    pub(crate) enabled: Option<bool>,
}

/// Deserializes a present lifecycle flag, which must be a boolean.
///
/// With `#[serde(default)]`, an absent member stays `None`; a present member
/// is `Some(bool)`, and `null` or any other type is a shape error (422). An
/// explicit `null` therefore never passes as "absent", so a flag can never be
/// silently ignored.
fn present_flag<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<bool>, D::Error> {
    bool::deserialize(deserializer).map(Some)
}

/// One import `nodes` entry: a node ID string (active) or a flagged object
/// `{"node":"202","active":false}`. The object form requires lifecycle
/// support even when `active` is `true`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ImportNode {
    pub(crate) node: WireNode,
    /// `None` for the string form.
    pub(crate) active: Option<bool>,
}

impl<'de> Deserialize<'de> for ImportNode {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Flagged {
            node: WireNode,
            active: bool,
        }

        struct ImportNodeVisitor;

        impl<'de> serde::de::Visitor<'de> for ImportNodeVisitor {
            type Value = ImportNode;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                // The legacy form keeps the former type-error wording.
                formatter.write_str("a string")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<ImportNode, E> {
                let node = WireNode::parse(value).map_err(E::custom)?;
                Ok(ImportNode { node, active: None })
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                map: A,
            ) -> Result<ImportNode, A::Error> {
                let flagged =
                    Flagged::deserialize(serde::de::value::MapAccessDeserializer::new(map))?;
                Ok(ImportNode {
                    node: flagged.node,
                    active: Some(flagged.active),
                })
            }
        }

        deserializer.deserialize_any(ImportNodeVisitor)
    }
}

/// Mode of graph import: initial creation or atomic replacement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ImportMode {
    CreateOnly,
    Replace,
}

/// Stable result values returned by successful feeder operations.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum FeederResult {
    Published,
    SessionAcquired,
    HeartbeatAcknowledged,
    Applied,
    Duplicate,
    PartialFailure,
    GapAcknowledged,
    AlreadySynchronized,
    Synchronized,
}

impl FeederResult {
    #[cfg(test)]
    const ALL: [Self; 9] = [
        Self::Published,
        Self::SessionAcquired,
        Self::HeartbeatAcknowledged,
        Self::Applied,
        Self::Duplicate,
        Self::PartialFailure,
        Self::GapAcknowledged,
        Self::AlreadySynchronized,
        Self::Synchronized,
    ];
}

/// Status returned for an exactly duplicated feeder event.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum DuplicateStatus {
    AlreadyApplied,
}

/// Recovery action requested after a declared source gap.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RequiredAction {
    FullRebuildRequired,
}

/// Request payload for atomic graph import.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ImportRequest {
    pub(crate) mode: ImportMode,
    pub(crate) instance_id: String,
    pub(crate) graph_id: String,
    pub(crate) source_id: String,
    pub(crate) source_epoch: String,
    pub(crate) source_position: String,
    pub(crate) feeder_session_id: String,
    pub(crate) feeder_epoch: u64,
    pub(crate) nodes: Vec<ImportNode>,
    pub(crate) edges: Vec<WireEdge>,
}

/// Response payload for successful atomic graph import.
#[derive(Debug, Serialize)]
pub(crate) struct ImportResponse {
    pub(crate) result: FeederResult,
    pub(crate) instance_id: String,
    pub(crate) graph_id: String,
    pub(crate) generation: u64,
    pub(crate) state_version: String,
    pub(crate) node_count: usize,
    pub(crate) edge_count: usize,
    /// Present only with lifecycle support; flattened into the object.
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    pub(crate) lifecycle: Option<crate::graph::LifecycleCounts>,
    pub(crate) source_position: String,
    #[serde(with = "crate::service::wire_status")]
    pub(crate) status: crate::service::SyncStatus,
}

/// Request payload for feeder session registration.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SessionRequest {
    pub(crate) instance_id: String,
    pub(crate) feeder_session_id: String,
    pub(crate) feeder_epoch: u64,
    pub(crate) lease_duration_ms: u64,
}

/// Response payload for successful feeder session registration.
#[derive(Debug, Serialize)]
pub(crate) struct SessionResponse {
    pub(crate) result: FeederResult,
    pub(crate) instance_id: String,
    pub(crate) feeder_session_id: String,
    pub(crate) feeder_epoch: u64,
    pub(crate) lease_duration_ms: u64,
    pub(crate) generation: u64,
    pub(crate) applied_delivery_sequence: u64,
    pub(crate) applied_source_position: Option<String>,
    #[serde(with = "crate::service::wire_status")]
    pub(crate) status: crate::service::SyncStatus,
}

/// Request payload for feeder heartbeat.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct HeartbeatRequest {
    pub(crate) instance_id: String,
    pub(crate) feeder_session_id: String,
    pub(crate) feeder_epoch: u64,
}

/// Response payload for successful feeder heartbeat.
#[derive(Debug, Serialize)]
pub(crate) struct HeartbeatResponse {
    pub(crate) result: FeederResult,
    pub(crate) instance_id: String,
    pub(crate) feeder_session_id: String,
    pub(crate) feeder_epoch: u64,
    pub(crate) lease_expires_in_ms: u64,
    #[serde(with = "crate::service::wire_status")]
    pub(crate) status: crate::service::SyncStatus,
}

/// A feeder event operation descriptor.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum FeederOperation {
    Link,
    Cut,
    AddNode,
    Progress,
    SetNodeActive,
    SetEdgeEnabled,
    RemoveNode,
}

impl FeederOperation {
    #[cfg(test)]
    const ALL: [Self; 7] = [
        Self::Link,
        Self::Cut,
        Self::AddNode,
        Self::Progress,
        Self::SetNodeActive,
        Self::SetEdgeEnabled,
        Self::RemoveNode,
    ];

    #[cfg(test)]
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Link => "link",
            Self::Cut => "cut",
            Self::AddNode => "add_node",
            Self::Progress => "progress",
            Self::SetNodeActive => "set_node_active",
            Self::SetEdgeEnabled => "set_edge_enabled",
            Self::RemoveNode => "remove_node",
        }
    }

    pub(crate) fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "link" => Self::Link,
            "cut" => Self::Cut,
            "add_node" => Self::AddNode,
            "progress" => Self::Progress,
            "set_node_active" => Self::SetNodeActive,
            "set_edge_enabled" => Self::SetEdgeEnabled,
            "remove_node" => Self::RemoveNode,
            _ => return None,
        })
    }
}

/// The `op` member of a feeder event, resolved while parsing.
///
/// Known names are stored as their variant, so a batch of up to
/// `MAX_BATCH_OPERATIONS` events allocates no string per operation. Unknown
/// names keep their text for the `unsupported operation` error, which is
/// still raised during event validation, not by the parser.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum WireOp {
    Known(FeederOperation),
    Unknown(String),
}

impl From<&str> for WireOp {
    fn from(value: &str) -> Self {
        FeederOperation::parse(value).map_or_else(|| Self::Unknown(value.to_owned()), Self::Known)
    }
}

impl<'de> Deserialize<'de> for WireOp {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct WireOpVisitor;

        impl serde::de::Visitor<'_> for WireOpVisitor {
            type Value = WireOp;

            // Same expectation as `String`'s visitor, so type errors read alike.
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a string")
            }

            fn visit_str<E: serde::de::Error>(self, value: &str) -> Result<WireOp, E> {
                Ok(WireOp::from(value))
            }
        }

        deserializer.deserialize_str(WireOpVisitor)
    }
}

/// A feeder event operation descriptor.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FeederEvent {
    pub(crate) event_id: String,
    pub(crate) delivery_sequence: u64,
    pub(crate) prev_delivery_sequence: u64,
    pub(crate) source_position: String,
    pub(crate) prev_source_position: String,
    pub(crate) op: WireOp,
    #[serde(default)]
    pub(crate) source: Option<WireNode>,
    #[serde(default)]
    pub(crate) target: Option<WireNode>,
    #[serde(default)]
    pub(crate) node: Option<WireNode>,
    /// Node flag of `set_node_active`; forbidden on other operations.
    /// `null` is rejected, so presence always means a boolean.
    #[serde(default, deserialize_with = "present_flag")]
    pub(crate) active: Option<bool>,
    /// Edge flag of `set_edge_enabled`; forbidden on other operations.
    /// `null` is rejected, so presence always means a boolean.
    #[serde(default, deserialize_with = "present_flag")]
    pub(crate) enabled: Option<bool>,
}

/// Request payload for ordered feeder incremental events.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FeederEventsRequest {
    pub(crate) instance_id: String,
    pub(crate) graph_id: String,
    pub(crate) generation: u64,
    pub(crate) feeder_session_id: String,
    pub(crate) feeder_epoch: u64,
    pub(crate) source_id: String,
    pub(crate) source_epoch: String,
    pub(crate) events: Vec<FeederEvent>,
}

/// Response payload for successfully applied feeder incremental events.
#[derive(Debug, Serialize)]
pub(crate) struct FeederEventsResponse {
    pub(crate) result: FeederResult,
    pub(crate) instance_id: String,
    pub(crate) generation: u64,
    pub(crate) applied_delivery_sequence: u64,
    pub(crate) applied_source_position: String,
    pub(crate) state_version: String,
    pub(crate) events_applied: usize,
}

/// Response payload for an exact duplicate retry.
#[derive(Debug, Serialize)]
pub(crate) struct FeederDuplicateResponse {
    pub(crate) result: FeederResult,
    pub(crate) status: DuplicateStatus,
    pub(crate) instance_id: String,
    pub(crate) generation: u64,
    pub(crate) event_id: String,
    pub(crate) delivery_sequence: u64,
    pub(crate) historical_outcome: HistoricalOutcome,
    pub(crate) current_applied_delivery_sequence: u64,
    pub(crate) current_applied_source_position: String,
    pub(crate) current_state_version: String,
}

#[derive(Debug, Clone, Copy, Serialize)]
pub(crate) struct HistoricalOutcome {
    pub(crate) changed: bool,
}

/// Error detail inside a partial batch failure.
#[derive(Debug, Serialize)]
pub(crate) struct BatchItemError {
    pub(crate) code: ErrorCode,
    pub(crate) message: String,
}

/// Response payload for a feeder batch stopped on error.
#[derive(Debug, Serialize)]
pub(crate) struct PartialBatchFailure {
    pub(crate) result: FeederResult,
    pub(crate) code: ErrorCode,
    pub(crate) message: String,
    pub(crate) instance_id: String,
    pub(crate) generation: u64,
    pub(crate) applied_delivery_sequence: u64,
    pub(crate) applied_source_position: String,
    pub(crate) state_version: String,
    pub(crate) failed_batch_index: usize,
    pub(crate) failed_delivery_sequence: u64,
    pub(crate) failed_event_id: String,
    pub(crate) error: BatchItemError,
}

/// Request payload for declaring an unrecoverable source gap.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct GapRequest {
    pub(crate) instance_id: String,
    pub(crate) graph_id: String,
    pub(crate) generation: u64,
    pub(crate) feeder_session_id: String,
    pub(crate) feeder_epoch: u64,
    pub(crate) failed_delivery_sequence: u64,
    #[serde(default)]
    pub(crate) reason: Option<String>,
}

/// Response payload for acknowledging a declared source gap.
#[derive(Debug, Serialize)]
pub(crate) struct GapResponse {
    pub(crate) result: FeederResult,
    pub(crate) instance_id: String,
    pub(crate) generation: u64,
    #[serde(with = "crate::service::wire_status")]
    pub(crate) status: crate::service::SyncStatus,
    pub(crate) action_required: RequiredAction,
}

/// One operation, deserialized completely before graph execution.
///
/// The lifecycle variants always parse, whatever the server setting, so the
/// shape check (validation step 5) is independent of configuration; requests
/// using them without lifecycle support are rejected before execution.
#[derive(Debug, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Operation {
    AddNode {
        node: WireNode,
    },
    Link {
        source: WireNode,
        target: WireNode,
    },
    Cut {
        source: WireNode,
        target: WireNode,
    },
    Connected {
        source: WireNode,
        target: WireNode,
    },
    SetNodeActive {
        node: WireNode,
        active: bool,
    },
    SetEdgeEnabled {
        source: WireNode,
        target: WireNode,
        enabled: bool,
    },
    RemoveNode {
        node: WireNode,
    },
    NodeState {
        node: WireNode,
    },
    EdgeState {
        source: WireNode,
        target: WireNode,
    },
}

impl Operation {
    /// Whether this operation only reads the graph.
    pub(crate) fn is_query(&self) -> bool {
        self.as_query().is_some()
    }

    /// The read-only form of this operation, or `None` for a mutation.
    pub(crate) fn as_query(&self) -> Option<Query> {
        match *self {
            Self::Connected { source, target } => Some(Query::Connected { source, target }),
            Self::NodeState { node } => Some(Query::NodeState { node }),
            Self::EdgeState { source, target } => Some(Query::EdgeState { source, target }),
            Self::AddNode { .. }
            | Self::Link { .. }
            | Self::Cut { .. }
            | Self::SetNodeActive { .. }
            | Self::SetEdgeEnabled { .. }
            | Self::RemoveNode { .. } => None,
        }
    }

    /// Whether this operation needs lifecycle support.
    pub(crate) fn requires_lifecycle(&self) -> bool {
        matches!(
            self,
            Self::SetNodeActive { .. }
                | Self::SetEdgeEnabled { .. }
                | Self::RemoveNode { .. }
                | Self::NodeState { .. }
                | Self::EdgeState { .. }
        )
    }

    /// Applies one operation, keeping graph errors local to this operation.
    pub(crate) fn apply(self, graph: &mut ServiceGraph) -> Outcome {
        let changed = |result: Result<bool, GraphError>| {
            result
                .map(|changed| Outcome::Changed { changed })
                .unwrap_or_else(Outcome::from)
        };
        match self {
            Self::AddNode { node } => changed(graph.add_node(node.0)),
            Self::Link { source, target } => changed(graph.link(source.0, target.0)),
            Self::Cut { source, target } => changed(graph.cut(source.0, target.0)),
            Self::Connected { source, target } => {
                Query::Connected { source, target }.evaluate(graph)
            }
            Self::SetNodeActive { node, active } => {
                lifecycle_outcome(graph.set_node_active(node.0, active))
            }
            Self::SetEdgeEnabled {
                source,
                target,
                enabled,
            } => lifecycle_outcome(graph.set_edge_enabled(source.0, target.0, enabled)),
            Self::RemoveNode { node } => lifecycle_outcome(graph.remove_node(node.0)),
            Self::NodeState { node } => Query::NodeState { node }.evaluate(graph),
            Self::EdgeState { source, target } => {
                Query::EdgeState { source, target }.evaluate(graph)
            }
        }
    }
}

/// A read-only operation: the only kind a shared graph guard may execute.
///
/// Read-only jobs evaluate queries through `&ServiceGraph`, so they can run
/// under a shared lock; [`Operation::apply`] evaluates the same variants
/// through [`Query::evaluate`], so both paths give identical outcomes.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Query {
    Connected { source: WireNode, target: WireNode },
    NodeState { node: WireNode },
    EdgeState { source: WireNode, target: WireNode },
}

impl Query {
    /// Evaluates this query, keeping graph errors local to it.
    pub(crate) fn evaluate(self, graph: &ServiceGraph) -> Outcome {
        match self {
            Self::Connected { source, target } => graph
                .connected(source.0, target.0)
                .map(|connected| Outcome::Connected { connected })
                .unwrap_or_else(Outcome::from),
            Self::NodeState { node } => match graph.lifecycle() {
                Err(_) => Outcome::lifecycle_disabled(),
                Ok(graph) => {
                    let active = graph.node_active(node.0);
                    Outcome::NodeState {
                        registered: active.is_some(),
                        active: active.unwrap_or(false),
                    }
                }
            },
            Self::EdgeState { source, target } => match graph.lifecycle() {
                Err(_) => Outcome::lifecycle_disabled(),
                Ok(_) if source.0 == target.0 => {
                    Outcome::from(GraphError::SelfLoop { node: source.0 })
                }
                Ok(graph) => {
                    let state = graph.edge_state(source.0, target.0);
                    Outcome::EdgeState {
                        registered: state.is_some(),
                        enabled: state.is_some_and(|state| state.enabled),
                        effective: state.is_some_and(|state| state.effective),
                    }
                }
            },
        }
    }
}

impl From<Query> for Operation {
    fn from(query: Query) -> Self {
        match query {
            Query::Connected { source, target } => Self::Connected { source, target },
            Query::NodeState { node } => Self::NodeState { node },
            Query::EdgeState { source, target } => Self::EdgeState { source, target },
        }
    }
}

/// Maps a lifecycle mutation result to an outcome.
fn lifecycle_outcome(result: crate::graph::LifecycleResult) -> Outcome {
    match result {
        Ok(changed) => Outcome::Changed { changed },
        Err(LifecycleFailure::Unsupported) => Outcome::lifecycle_disabled(),
        Err(LifecycleFailure::Domain(error)) => Outcome::from(error),
    }
}

/// Stable code and message for a lifecycle domain error.
pub(crate) fn lifecycle_error_code(error: LifecycleError) -> (ErrorCode, String) {
    (core_error_code(error), error.to_string())
}

/// Stable code for a core graph error.
pub(crate) fn graph_error_code(error: GraphError) -> ErrorCode {
    core_error_code(LifecycleError::Graph(error))
}

/// Stable code for a core error. `LifecycleError::Graph` carries every
/// `GraphError`, so the two `#[non_exhaustive]` core enums share one fallback.
fn core_error_code(error: LifecycleError) -> ErrorCode {
    match error {
        LifecycleError::Graph(GraphError::NodeLimitExceeded { .. }) => ErrorCode::NodeLimitExceeded,
        LifecycleError::Graph(GraphError::EdgeLimitExceeded { .. }) => ErrorCode::EdgeLimitExceeded,
        LifecycleError::Graph(GraphError::SelfLoop { .. }) => ErrorCode::SelfLoop,
        LifecycleError::Graph(GraphError::UnknownNode { .. }) => ErrorCode::UnknownNode,
        LifecycleError::UnknownEdge { .. } => ErrorCode::UnknownEdge,
        LifecycleError::ConflictingNode { .. } => ErrorCode::InvalidNode,
        LifecycleError::ConflictingEdge { .. } => ErrorCode::InvalidEdge,
        // `LifecycleError` and `GraphError` are non-exhaustive; a future
        // variant of either (and `UnsupportedEngine`, which a configured
        // server never reaches) is still an ordinary rejected request, never
        // a silent success.
        _ => ErrorCode::InvalidRequest,
    }
}

/// Message of the `topology_lifecycle_disabled` rejection.
pub(crate) const LIFECYCLE_DISABLED_MESSAGE: &str = "node and edge lifecycle support is disabled; set KNOTREL_TOPOLOGY_LIFECYCLE=true (requires KNOTREL_ENGINE=compact-bfs or cluster-forest)";

/// An operation result; batches preserve errors at the corresponding index.
#[derive(Debug, Serialize)]
#[serde(tag = "result", rename_all = "snake_case")]
pub(crate) enum Outcome {
    Changed {
        changed: bool,
    },
    Connected {
        connected: bool,
    },
    NodeState {
        registered: bool,
        active: bool,
    },
    EdgeState {
        registered: bool,
        enabled: bool,
        effective: bool,
    },
    Error {
        code: ErrorCode,
        message: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        expected_sequence: Option<u64>,
    },
}

impl From<GraphError> for Outcome {
    fn from(error: GraphError) -> Self {
        Self::Error {
            code: graph_error_code(error),
            message: error.to_string(),
            expected_sequence: None,
        }
    }
}

impl From<LifecycleError> for Outcome {
    fn from(error: LifecycleError) -> Self {
        let (code, message) = lifecycle_error_code(error);
        Self::Error {
            code,
            message,
            expected_sequence: None,
        }
    }
}

impl Outcome {
    /// Defensive outcome for a lifecycle operation that reached a plain
    /// graph; request validation normally rejects it first.
    fn lifecycle_disabled() -> Self {
        Self::Error {
            code: ErrorCode::TopologyLifecycleDisabled,
            message: LIFECYCLE_DISABLED_MESSAGE.into(),
            expected_sequence: None,
        }
    }
}

impl IntoResponse for Outcome {
    fn into_response(self) -> Response {
        let status = match &self {
            Self::Error {
                code: ErrorCode::UnknownNode | ErrorCode::UnknownEdge,
                ..
            } => StatusCode::NOT_FOUND,
            Self::Error {
                code: ErrorCode::TopologyLifecycleDisabled,
                ..
            } => StatusCode::CONFLICT,
            Self::Error {
                code: ErrorCode::Desynchronized | ErrorCode::Uninitialized | ErrorCode::Loading,
                ..
            } => StatusCode::SERVICE_UNAVAILABLE,
            Self::Error { .. } => StatusCode::UNPROCESSABLE_ENTITY,
            _ => StatusCode::OK,
        };
        (status, Json(self)).into_response()
    }
}

/// An envelope whose whole JSON representation must validate before execution.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Batch {
    pub(crate) operations: Vec<Operation>,
}

impl Batch {
    /// Whether at least one operation is not a query.
    pub(crate) fn mutates(&self) -> bool {
        self.operations.iter().any(|op| !op.is_query())
    }
}

#[derive(Serialize)]
struct BatchResult {
    results: Vec<Outcome>,
}

/// SIMD-accelerated JSON extractor parsing request bodies in-place.
pub(crate) struct SimdJson<T>(pub(crate) T);

impl<S, T> FromRequest<S> for SimdJson<T>
where
    S: Send + Sync,
    T: serde::de::DeserializeOwned,
{
    type Rejection = Response;

    async fn from_request(req: Request, state: &S) -> Result<Self, Self::Rejection> {
        let (parts, body) = req.into_parts();
        if let Some(rejection) = check_json_content_type(&parts.headers) {
            tracing::debug!("rejected request with invalid or missing Content-Type");
            return Err(rejection);
        }
        let bytes = Bytes::from_request(Request::from_parts(parts, body), state)
            .await
            .map_err(|err| {
                tracing::warn!(status = %err.status(), "failed to read request body bytes");
                body_rejection_response(&err)
            })?;
        // simd-json parses in place; reuse a uniquely owned body allocation
        // instead of always copying it.
        let mut buffer = Vec::from(bytes);
        let value = simd_json::from_slice(&mut buffer).map_err(|err| {
            let status = if err.is_data() {
                StatusCode::UNPROCESSABLE_ENTITY
            } else {
                StatusCode::BAD_REQUEST
            };
            tracing::debug!(%err, is_data = err.is_data(), "failed to parse request JSON with simd-json");
            error_response(status, ErrorCode::InvalidRequest, request_error_message(&err))
        })?;
        Ok(Self(value))
    }
}

/// Maps a failed read of a JSON body under the route's `DefaultBodyLimit`.
///
/// Only Axum's length-limit rejection (the fixed limit was exceeded) answers
/// 413 `invalid_request`; every other read failure (client abort, malformed
/// chunked encoding, receive error) answers 400 `invalid_request` with a
/// fixed message, as an import body does, never with transport internals.
fn body_rejection_response(err: &axum::extract::rejection::BytesRejection) -> Response {
    use axum::extract::rejection::{BytesRejection, FailedToBufferBody};
    match err {
        BytesRejection::FailedToBufferBody(FailedToBufferBody::LengthLimitError(limit)) => {
            error_response(limit.status(), ErrorCode::InvalidRequest, limit.body_text())
        }
        _ => unreadable_body_response(),
    }
}

/// Builds a stable client message without parser internals or echoed input bytes.
///
/// Serde messages are passed through only when their text comes from the fixed
/// schema (field names, our own node-ID text). Others, such as unknown variants
/// or invalid types, quote client input and are replaced by a generic message.
pub(crate) fn request_error_message(err: &simd_json::Error) -> String {
    match err.error() {
        simd_json::ErrorType::Serde(message)
            if err.is_data()
                && (message.starts_with("missing field `")
                    || message.starts_with("duplicate field `")
                    || message.starts_with("node IDs must be")) =>
        {
            message.clone()
        }
        _ if err.is_data() => "request body does not match the expected shape".into(),
        _ => "request body is not valid JSON".into(),
    }
}

/// Parses an import body, the only large request body.
///
/// `simd_json` first builds an aligned copy of the body, a string buffer of
/// its size, a structural index and a tape with one node per structural
/// character: a working set several times the body (about 87 MiB for an
/// 8.3 MiB body in the v0.5.0 diagnostics). A valid body is therefore decoded
/// by a deserializer that reads the bytes in place: `sonic_rs` (SIMD
/// scanning; v0.7.0 candidate 0.7.4b), then `serde_json`'s streaming
/// deserializer for any body `sonic_rs` rejects.
///
/// `sonic_rs` and `serde_json` accept exactly the same import bodies, with
/// identical decoded requests, on the parser-parity corpus and a seeded
/// mutation sweep (tests below); falling through to `serde_json` keeps a body
/// valid even if `sonic_rs` ever rejected one that `serde_json` accepts.
///
/// `simd_json` and `serde_json` classify some invalid inputs differently
/// (integer literals outside the 64-bit range, nesting deeper than
/// `serde_json`'s recursion limit). To keep the import error contract
/// exactly, a body that both reject is parsed again with `simd_json`, whose
/// result is returned: invalid JSON is `Err(None)` (400), a valid document of
/// the wrong shape is `Err(Some(message))` (422) with
/// [`request_error_message`]. Only rejected bodies pay the extra parses and
/// the `simd_json` working set.
pub(crate) fn parse_import_body(bytes: &[u8]) -> Result<ImportRequest, Option<String>> {
    sonic_rs::from_slice(bytes)
        .or_else(|_| serde_json::from_slice(bytes))
        .or_else(|_| {
            let mut buffer = bytes.to_vec();
            simd_json::from_slice(&mut buffer)
                .map_err(|err| err.is_data().then(|| request_error_message(&err)))
        })
}

pub(crate) fn check_json_content_type(headers: &HeaderMap) -> Option<Response> {
    let valid = headers
        .get(CONTENT_TYPE)
        .and_then(|val| val.to_str().ok())
        .and_then(|value| value.parse::<mime::Mime>().ok())
        .is_some_and(|value| {
            value.type_() == mime::APPLICATION
                && (value.subtype() == mime::JSON || value.suffix() == Some(mime::JSON))
        });
    if valid {
        None
    } else {
        Some(error_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            ErrorCode::InvalidRequest,
            "Expected request with `Content-Type: application/json`".into(),
        ))
    }
}

/// Traces incoming HTTP requests inside a per-request span (M6.3).
///
/// The `request` span carries a process-unique `request_id`, the method and
/// the route (a registered path, or `unmatched`). Blocking workers enter it, so
/// their log lines share the `request_id`. Handlers record `generation`,
/// `state_version` and `sync_status` on it (see [`inject_metadata_headers`]).
/// On completion one event records status and server-side latency: `info`
/// for API requests, `trace` for probes and metrics scrapes. A request future
/// dropped before a response exists logs `request cancelled before response`
/// instead, so every request leaves exactly one completion or cancellation
/// line. Unregistered paths are logged sanitized (escaped, truncated).
pub(crate) async fn logging_middleware(
    mut request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    use tracing::Instrument;

    let method = request.method().clone();
    let path = request.uri().path();
    // The route template the router matched (a cheap shared string), so a
    // path parameter (a node or graph ID) never reaches the log.
    let matched = request
        .extensions()
        .get::<axum::extract::MatchedPath>()
        .cloned();
    let route: Option<&str> = matched.as_ref().map(axum::extract::MatchedPath::as_str);
    // Unknown paths are copied (the request is moved into the handler) and
    // only then sanitized, so raw caller text never reaches the log.
    let unmatched: Option<String> = match route {
        Some(_) => None,
        None => Some(crate::logging::sanitize(path).to_string()),
    };
    let probe = route == Some(Route::Health.as_str())
        || route == Some(Route::Ready.as_str())
        || route == Some(Route::ClusterReady.as_str())
        || crate::lifecycle::is_metrics_scrape(&request);
    let route_label = route.unwrap_or("unmatched");
    let request_id = crate::logging::next_request_id();
    request
        .extensions_mut()
        .insert(crate::logging::RequestId(request_id));
    let span = if probe {
        tracing::trace_span!(
            crate::logging::REQUEST_SPAN,
            request_id,
            method = %method,
            route = route_label,
            generation = tracing::field::Empty,
            state_version = tracing::field::Empty,
            sync_status = tracing::field::Empty,
        )
    } else {
        tracing::info_span!(
            crate::logging::REQUEST_SPAN,
            request_id,
            method = %method,
            route = route_label,
            generation = tracing::field::Empty,
            state_version = tracing::field::Empty,
            sync_status = tracing::field::Empty,
        )
    };

    /// Logs a cancellation if dropped before the response was produced.
    struct CancelLog {
        span: tracing::Span,
        probe: bool,
        start: std::time::Instant,
        armed: bool,
    }
    impl Drop for CancelLog {
        fn drop(&mut self) {
            if self.armed && !self.probe {
                let _entered = self.span.enter();
                tracing::info!(
                    latency_us = self.start.elapsed().as_micros(),
                    "request cancelled before response"
                );
            }
        }
    }

    let start = std::time::Instant::now();
    let mut cancel = CancelLog {
        span: span.clone(),
        probe,
        start,
        armed: true,
    };
    let response = next.run(request).instrument(span.clone()).await;
    cancel.armed = false;

    let latency = start.elapsed();
    let status = response.status().as_u16();
    let uri = unmatched.as_deref().unwrap_or(route_label);
    let _entered = span.enter();
    if probe {
        tracing::trace!(
            method = %method,
            uri,
            status,
            latency_us = latency.as_micros(),
            "probe"
        );
    } else {
        tracing::info!(
            method = %method,
            uri,
            status,
            latency_us = latency.as_micros(),
            "handled request"
        );
    }
    drop(_entered);

    response
}

/// Executes a single parsed operation.
pub(crate) async fn single(
    State(service): State<Service>,
    grant: Option<axum::Extension<crate::auth::Grant>>,
    headers: HeaderMap,
    request: Result<SimdJson<Operation>, Response>,
) -> Response {
    let SimdJson(operation) = match request {
        Ok(operation) => operation,
        Err(response) => return response,
    };
    // Before every other check and before admission: a principal without
    // the mutate role learns nothing else about a mutation.
    if let Some(response) = crate::auth::mutation_refusal(grant.as_deref(), !operation.is_query()) {
        return response;
    }
    single_on(&service, &Target::Default, &headers, operation).await
}

/// The checks and execution of `POST /v1/operations` after authorization,
/// on `target` (shared with `POST /v1/graphs/{graph_id}/operations`).
pub(crate) async fn single_on(
    service: &Service,
    target: &Target,
    headers: &HeaderMap,
    operation: Operation,
) -> Response {
    if operation.requires_lifecycle() && !service.topology_lifecycle() {
        return lifecycle_disabled_response();
    }
    let key = match mutation_key(service, target, headers, !operation.is_query()) {
        Ok(key) => key,
        Err(message) => return invalid_key_response(message),
    };
    if target.mode(service) == crate::ServerMode::SourceManaged && !operation.is_query() {
        return error_response(
            StatusCode::CONFLICT,
            ErrorCode::DirectMutationDisabled,
            "direct graph mutations are disabled in source-managed mode; use feeder endpoints"
                .into(),
        );
    }
    tracing::debug!("executing single operation");
    match service
        .execute_operation_keyed(target, operation, key)
        .await
    {
        Ok(mut exec_result) => {
            let mut response = exec_result.outcomes.remove(0).into_response();
            inject_metadata_headers(response.headers_mut(), exec_result.metadata);
            response
        }
        Err(error) => service_error_on(target, error),
    }
}

/// Runs a bounded, ordered batch without rollback on individual graph errors.
pub(crate) async fn batch(
    State(service): State<Service>,
    grant: Option<axum::Extension<crate::auth::Grant>>,
    headers: HeaderMap,
    request: Result<SimdJson<Batch>, Response>,
) -> Response {
    let SimdJson(batch) = match request {
        Ok(batch) => batch,
        Err(response) => return response,
    };
    // The whole batch is refused before admission, so no operation of a
    // mixed batch is applied without the mutate role.
    if let Some(response) = crate::auth::mutation_refusal(grant.as_deref(), batch.mutates()) {
        return response;
    }
    batch_on(&service, &Target::Default, &headers, batch).await
}

/// The checks and execution of `POST /v1/batch` after authorization, on
/// `target` (shared with `POST /v1/graphs/{graph_id}/batch`).
pub(crate) async fn batch_on(
    service: &Service,
    target: &Target,
    headers: &HeaderMap,
    batch: Batch,
) -> Response {
    if !service.topology_lifecycle() && batch.operations.iter().any(Operation::requires_lifecycle) {
        return lifecycle_disabled_response();
    }
    let key = match mutation_key(service, target, headers, batch.mutates()) {
        Ok(key) => key,
        Err(message) => return invalid_key_response(message),
    };
    if target.mode(service) == crate::ServerMode::SourceManaged {
        let has_mutation = batch.operations.iter().any(|op| !op.is_query());
        if has_mutation {
            return error_response(
                StatusCode::CONFLICT,
                ErrorCode::DirectMutationDisabled,
                "direct graph mutations are disabled in source-managed mode; use feeder endpoints"
                    .into(),
            );
        }
    }
    if batch.operations.is_empty() || batch.operations.len() > crate::MAX_BATCH_OPERATIONS {
        tracing::warn!(
            count = batch.operations.len(),
            max = crate::MAX_BATCH_OPERATIONS,
            "rejected batch exceeding size bounds"
        );
        return error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorCode::InvalidBatchSize,
            format!(
                "batches must contain 1 to {} operations",
                crate::MAX_BATCH_OPERATIONS
            ),
        );
    }
    tracing::debug!(count = batch.operations.len(), "executing batch operations");
    match service.execute_keyed(target, batch.operations, key).await {
        Ok(exec_result) => {
            let mut response = Json(BatchResult {
                results: exec_result.outcomes,
            })
            .into_response();
            inject_metadata_headers(response.headers_mut(), exec_result.metadata);
            response
        }
        Err(error) => service_error_on(target, error),
    }
}

/// The `Idempotency-Key` of a mutating request on a durable graph (ADR 0019
/// decision 6), or 422 `invalid_request` if it is malformed (one header of
/// 1 to 64 printable ASCII bytes, the rule of `POST /v1/graphs`). Other
/// graphs, and requests without a mutation, ignore the header as in 1.3.
fn mutation_key(
    service: &Service,
    target: &Target,
    headers: &HeaderMap,
    mutates: bool,
) -> Result<Option<String>, &'static str> {
    if !mutates || !target.is_durable(service) {
        return Ok(None);
    }
    crate::durable::idempotency_key(headers)
}

/// The 422 `invalid_request` answer to a malformed `Idempotency-Key`.
fn invalid_key_response(message: &'static str) -> Response {
    error_response(
        StatusCode::UNPROCESSABLE_ENTITY,
        ErrorCode::InvalidRequest,
        message.into(),
    )
}

/// Validation step 5a: a lifecycle operation without lifecycle support.
fn lifecycle_disabled_response() -> Response {
    error_response(
        StatusCode::CONFLICT,
        ErrorCode::TopologyLifecycleDisabled,
        LIFECYCLE_DISABLED_MESSAGE.into(),
    )
}

/// The 409 `authority_mismatch` answer of a feeder request on a durable
/// graph, whose own log is the source of truth (ADR 0019 decision 1).
fn authority_mismatch() -> Response {
    error_response(
        StatusCode::CONFLICT,
        ErrorCode::AuthorityMismatch,
        "this graph is durable: its own log is the source of truth and it accepts no feeder".into(),
    )
}

fn check_feeder_headers(
    service: &Service,
    target: &Target,
    headers: &HeaderMap,
) -> Option<Response> {
    if target.is_durable(service) {
        return Some(authority_mismatch());
    }
    if target.mode(service) != crate::ServerMode::SourceManaged {
        return Some(error_response(
            StatusCode::CONFLICT,
            ErrorCode::ModeConflict,
            "feeder endpoints are only available in source_managed mode".into(),
        ));
    }
    let Some(instance_id_header) = headers.get(&INSTANCE_ID_HEADER) else {
        return Some(feeder_error(
            crate::service::FeederError::InvalidInstanceId(
                "missing header X-Knotrel-Instance-Id".into(),
            ),
        ));
    };
    let Ok(header_val) = instance_id_header.to_str() else {
        return Some(feeder_error(
            crate::service::FeederError::InvalidInstanceId(
                "invalid header X-Knotrel-Instance-Id".into(),
            ),
        ));
    };
    if header_val != service.instance_id() {
        return Some(error_response(
            StatusCode::CONFLICT,
            ErrorCode::StaleInstanceId,
            "header X-Knotrel-Instance-Id must match server instance ID".into(),
        ));
    }
    None
}

fn check_body_instance_id(service: &Service, body_instance_id: &str) -> Option<Response> {
    if body_instance_id != service.instance_id() {
        return Some(error_response(
            StatusCode::CONFLICT,
            ErrorCode::StaleInstanceId,
            "body instance_id must match server instance ID".into(),
        ));
    }
    None
}

/// 400 `invalid_graph_id` unless the body's `graph_id` names `target`: the
/// default graph on `/v1/feeder/...`, the graph in the path on
/// `/v1/graphs/{graph_id}/feeder/...`.
fn check_graph_id(target: &Target, graph_id: &str) -> Option<Response> {
    if graph_id == target.graph_id() {
        return None;
    }
    let message = if target.is_default() {
        format!("unsupported graph ID; only '{DEFAULT_GRAPH_ID}' is supported")
    } else {
        "graph_id must equal the graph in the path".into()
    };
    Some(error_response(
        StatusCode::BAD_REQUEST,
        ErrorCode::InvalidGraphId,
        message,
    ))
}

/// The refusal of a feeder request to a failed graph, counted as the
/// `unavailable` rejection: 503 `unavailable` for the default graph, 409
/// `graph_unavailable` for a created graph.
fn check_service_available(service: &Service, target: &Target) -> Option<Response> {
    if target.is_failed(service) {
        service.count_rejection(crate::metrics::Rejection::Unavailable);
        return Some(feeder_error_on(
            target,
            crate::service::FeederError::Unavailable,
        ));
    }
    None
}

/// Registers an active feeder session.
pub(crate) async fn feeder_session(
    headers: HeaderMap,
    State(service): State<Service>,
    request: Result<SimdJson<SessionRequest>, Response>,
) -> Response {
    feeder_session_on(&service, &Target::Default, &headers, request).await
}

/// The checks and execution of `feeder_session` after authorization, on `target`
/// (shared with the per-graph feeder route).
pub(crate) async fn feeder_session_on(
    service: &Service,
    target: &Target,
    headers: &HeaderMap,
    request: Result<SimdJson<SessionRequest>, Response>,
) -> Response {
    if let Some(rejection) = check_feeder_headers(service, target, headers) {
        return rejection;
    }
    let SimdJson(session_req) = match request {
        Ok(req) => req,
        Err(response) => return response,
    };
    if let Some(rejection) = check_body_instance_id(service, &session_req.instance_id) {
        return rejection;
    }
    match service.register_session(target, session_req).await {
        Ok(res) => (StatusCode::OK, Json(res)).into_response(),
        Err(err) => feeder_error_on(target, err),
    }
}

/// Renews an active feeder session lease.
pub(crate) async fn feeder_heartbeat(
    headers: HeaderMap,
    State(service): State<Service>,
    request: Result<SimdJson<HeartbeatRequest>, Response>,
) -> Response {
    feeder_heartbeat_on(&service, &Target::Default, &headers, request).await
}

/// The checks and execution of `feeder_heartbeat` after authorization, on `target`
/// (shared with the per-graph feeder route).
pub(crate) async fn feeder_heartbeat_on(
    service: &Service,
    target: &Target,
    headers: &HeaderMap,
    request: Result<SimdJson<HeartbeatRequest>, Response>,
) -> Response {
    if let Some(rejection) = check_feeder_headers(service, target, headers) {
        return rejection;
    }
    let SimdJson(heartbeat_req) = match request {
        Ok(req) => req,
        Err(response) => return response,
    };
    if let Some(rejection) = check_body_instance_id(service, &heartbeat_req.instance_id) {
        return rejection;
    }
    match service.heartbeat(target, heartbeat_req).await {
        Ok(res) => (StatusCode::OK, Json(res)).into_response(),
        Err(err) => feeder_error_on(target, err),
    }
}

/// Why an import body could not be read in full.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BodyReadError {
    /// The declared `Content-Length` or the bytes received exceed the limit.
    TooLarge,
    /// The body stream failed before its end for any other reason: the client
    /// aborted, the chunked encoding was malformed, or receiving failed.
    Unreadable,
}

/// The fixed message of a body that could not be read for a reason other
/// than its size; it never carries transport internals.
const UNREADABLE_BODY_MESSAGE: &str = "request body could not be read";

/// 400 `invalid_request` for a body whose read failed below the size limit.
///
/// The request is malformed or incomplete on the wire (client abort,
/// malformed chunked encoding, receive error), a client error like malformed
/// JSON, not a size problem; when the client is gone nobody reads it.
fn unreadable_body_response() -> Response {
    error_response(
        StatusCode::BAD_REQUEST,
        ErrorCode::InvalidRequest,
        UNREADABLE_BODY_MESSAGE.into(),
    )
}

/// Reads an import body of at most `limit` bytes, classifying failures.
///
/// A declared `Content-Length` above `limit` is refused before any body byte
/// is read. Otherwise frames are appended until the end of the stream; a data
/// frame that would take the total past `limit` stops the read with
/// [`BodyReadError::TooLarge`], so at most `limit` bytes are ever buffered,
/// also for chunked bodies without a length. Any error from the body stream
/// itself is [`BodyReadError::Unreadable`]: the limit is enforced here, not
/// by a wrapper, so a stream error can never be a limit error. (Hyper
/// rejects a malformed `Content-Length` header before the handler runs.)
///
/// Time and extra space are linear in the bytes received; the buffer is
/// reserved once from a valid declared length.
async fn read_import_body(
    headers: &HeaderMap,
    mut body: axum::body::Body,
    limit: usize,
) -> Result<Bytes, BodyReadError> {
    use axum::body::HttpBody;
    let declared = headers
        .get(axum::http::header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    let mut buffer = Vec::new();
    if let Some(declared) = declared {
        match usize::try_from(declared) {
            Ok(length) if length <= limit => buffer.reserve_exact(length),
            _ => return Err(BodyReadError::TooLarge),
        }
    }
    while let Some(frame) =
        std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx)).await
    {
        let frame = frame.map_err(|err| {
            tracing::debug!(%err, "import body read failed before its end");
            BodyReadError::Unreadable
        })?;
        if let Ok(data) = frame.into_data() {
            if data.len() > limit - buffer.len() {
                return Err(BodyReadError::TooLarge);
            }
            buffer.extend_from_slice(&data);
        }
    }
    Ok(Bytes::from(buffer))
}

/// Atomically imports a complete graph topology.
///
/// Validates headers and acquires the single import permit BEFORE reading any body bytes.
pub(crate) async fn feeder_import(
    State(service): State<Service>,
    headers: HeaderMap,
    body: axum::body::Body,
) -> Response {
    feeder_import_on(&service, &Target::Default, &headers, body).await
}

/// The checks and execution of `feeder_import` after authorization, on
/// `target` (shared with the per-graph feeder route). The single import
/// permit is server-wide: one import at a time across all graphs.
pub(crate) async fn feeder_import_on(
    service: &Service,
    target: &Target,
    headers: &HeaderMap,
    body: axum::body::Body,
) -> Response {
    if let Some(rejection) = check_feeder_headers(service, target, headers) {
        return rejection;
    }
    if let Some(rejection) = check_json_content_type(headers) {
        return rejection;
    }
    if let Some(rejection) = check_service_available(service, target) {
        return rejection;
    }
    let if_match = headers
        .get(axum::http::header::IF_MATCH)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());

    // 1. Acquire the single owned import permit BEFORE consuming body bytes!
    let mut permit = match service.acquire_import_permit() {
        Ok(permit) => permit,
        Err(err) => return feeder_error_on(target, err),
    };

    // 2. Read body bytes with bounded limit under acquired permit. Either
    // failure is a `payload_rejected` import; only the limit answers 413.
    let read = read_import_body(headers, body, service.max_import_body_bytes()).await;
    permit.received(read.is_ok());
    let bytes = match read {
        Ok(bytes) => bytes,
        Err(BodyReadError::TooLarge) => {
            return feeder_error_on(target, crate::service::FeederError::PayloadTooLarge);
        }
        Err(BodyReadError::Unreadable) => return unreadable_body_response(),
    };

    // 3. Dispatch to service.import, transferring owned permit and raw bytes
    match service.import(target, permit, bytes, if_match).await {
        Ok(res) => {
            let metadata = crate::service::ResponseMetadata {
                instance_id: res.instance_id.clone(),
                graph_id: target.graph_id(),
                generation: res.generation,
                state_version: res.state_version.clone(),
                source_position: Some(res.source_position.clone()),
                sync_status: Some(crate::service::SyncStatus::CatchingUp),
            };
            let mut response = (StatusCode::CREATED, Json(res)).into_response();
            inject_metadata_headers(response.headers_mut(), metadata);
            response
        }
        Err(err) => feeder_error_on(target, err),
    }
}

/// Applies an ordered stream of feeder events under the graph mutex.
pub(crate) async fn feeder_events(
    headers: HeaderMap,
    State(service): State<Service>,
    request: Result<SimdJson<FeederEventsRequest>, Response>,
) -> Response {
    feeder_events_on(&service, &Target::Default, &headers, request).await
}

/// The checks and execution of `feeder_events` after authorization, on `target`
/// (shared with the per-graph feeder route).
pub(crate) async fn feeder_events_on(
    service: &Service,
    target: &Target,
    headers: &HeaderMap,
    request: Result<SimdJson<FeederEventsRequest>, Response>,
) -> Response {
    if let Some(rejection) = check_feeder_headers(service, target, headers) {
        return rejection;
    }
    let SimdJson(events_req) = match request {
        Ok(req) => req,
        Err(response) => return response,
    };
    if let Some(rejection) = check_body_instance_id(service, &events_req.instance_id) {
        return rejection;
    }
    if let Some(rejection) = check_graph_id(target, &events_req.graph_id) {
        return rejection;
    }
    if let Some(rejection) = check_service_available(service, target) {
        return rejection;
    }
    match service.apply_events(target, events_req).await {
        Ok(crate::service::FeederEventsResult::Applied { response, metadata }) => {
            let mut res = (StatusCode::OK, Json(response)).into_response();
            inject_metadata_headers(res.headers_mut(), metadata);
            res
        }
        Ok(crate::service::FeederEventsResult::Duplicate { response, metadata }) => {
            let mut res = (StatusCode::OK, Json(response)).into_response();
            inject_metadata_headers(res.headers_mut(), metadata);
            res
        }
        Ok(crate::service::FeederEventsResult::PartialFailure {
            failure,
            metadata,
            status,
        }) => {
            let mut res = (status, Json(failure)).into_response();
            inject_metadata_headers(res.headers_mut(), metadata);
            res
        }
        Err(err) => feeder_error_on(target, err),
    }
}

/// Acknowledges a feeder declared unrecoverable source gap, moving server to Desynchronized.
pub(crate) async fn feeder_gap(
    headers: HeaderMap,
    State(service): State<Service>,
    request: Result<SimdJson<GapRequest>, Response>,
) -> Response {
    feeder_gap_on(&service, &Target::Default, &headers, request).await
}

/// The checks and execution of `feeder_gap` after authorization, on `target`
/// (shared with the per-graph feeder route).
pub(crate) async fn feeder_gap_on(
    service: &Service,
    target: &Target,
    headers: &HeaderMap,
    request: Result<SimdJson<GapRequest>, Response>,
) -> Response {
    if let Some(rejection) = check_feeder_headers(service, target, headers) {
        return rejection;
    }
    let SimdJson(gap_req) = match request {
        Ok(req) => req,
        Err(response) => return response,
    };
    if let Some(rejection) = check_body_instance_id(service, &gap_req.instance_id) {
        return rejection;
    }
    if let Some(rejection) = check_graph_id(target, &gap_req.graph_id) {
        return rejection;
    }
    if let Some(rejection) = check_service_available(service, target) {
        return rejection;
    }
    match service.declare_gap(target, gap_req).await {
        Ok((res, metadata)) => {
            let mut response = (StatusCode::OK, Json(res)).into_response();
            inject_metadata_headers(response.headers_mut(), metadata);
            response
        }
        Err(err) => feeder_error_on(target, err),
    }
}

/// Verifies a synchronization barrier and promotes the published graph to Ready.
pub(crate) async fn feeder_barrier(
    headers: HeaderMap,
    State(service): State<Service>,
    request: Result<SimdJson<crate::service::BarrierRequest>, Response>,
) -> Response {
    feeder_barrier_on(&service, &Target::Default, &headers, request).await
}

/// The checks and execution of `feeder_barrier` after authorization, on `target`
/// (shared with the per-graph feeder route).
pub(crate) async fn feeder_barrier_on(
    service: &Service,
    target: &Target,
    headers: &HeaderMap,
    request: Result<SimdJson<crate::service::BarrierRequest>, Response>,
) -> Response {
    if let Some(rejection) = check_feeder_headers(service, target, headers) {
        return rejection;
    }
    let SimdJson(barrier_req) = match request {
        Ok(req) => req,
        Err(response) => return response,
    };
    if let Some(rejection) = check_body_instance_id(service, &barrier_req.instance_id) {
        return rejection;
    }
    if let Some(rejection) = check_graph_id(target, &barrier_req.graph_id) {
        return rejection;
    }
    if let Some(rejection) = check_service_available(service, target) {
        return rejection;
    }
    match service.declare_barrier(target, barrier_req).await {
        Ok((res, metadata)) => {
            let mut response = (StatusCode::OK, Json(res)).into_response();
            inject_metadata_headers(response.headers_mut(), metadata);
            response
        }
        Err(err) => feeder_error_on(target, err),
    }
}

/// The response to a refused or failed feeder request on `target`: as
/// [`feeder_error`], except that a failed created graph answers 409
/// `graph_unavailable` and a created graph deleted after its lookup answers
/// 404 `graph_not_found`.
fn feeder_error_on(target: &Target, err: crate::service::FeederError) -> Response {
    use crate::service::FeederError;
    match err {
        FeederError::Unavailable if !target.is_default() => {
            service_error_on(target, ServiceError::Unavailable)
        }
        FeederError::GraphGone if !target.is_default() => {
            service_error_on(target, ServiceError::GraphGone)
        }
        err => feeder_error(err),
    }
}

pub(crate) fn feeder_error(err: crate::service::FeederError) -> Response {
    use crate::service::{FeederError, Lane};
    match err {
        FeederError::Cluster(refusal) => cluster_refusal(refusal),
        FeederError::Memory(refusal) => refusal.response(),
        FeederError::GraphLoadFailed => graph_load_failed(),
        FeederError::ImportInProgress => error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::ImportInProgress,
            "import capacity exhausted; another import is in progress".into(),
        ),
        FeederError::LaneBusy(lane) => error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::Busy,
            match lane {
                Lane::FeederControl => {
                    "feeder control capacity (session, heartbeat) exhausted; retry later"
                }
                // Only the two feeder lanes produce `LaneBusy`: feeder calls
                // never use the shared lane, and imports take the import
                // permit (`ImportInProgress`), not an admission lane.
                Lane::FeederData | Lane::Shared | Lane::Import => {
                    "feeder data capacity (events, barrier, gap) exhausted; retry later"
                }
            }
            .into(),
        ),
        FeederError::Unavailable | FeederError::GraphGone => error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::Unavailable,
            "graph worker unavailable".into(),
        ),
        FeederError::Loading => graph_loading(),
        FeederError::ModeMismatch => error_response(
            StatusCode::CONFLICT,
            ErrorCode::ModeConflict,
            "feeder endpoints are only available in source_managed mode".into(),
        ),
        FeederError::AuthorityMismatch => authority_mismatch(),
        FeederError::StaleInstanceId(msg) => {
            error_response(StatusCode::CONFLICT, ErrorCode::StaleInstanceId, msg)
        }
        FeederError::InvalidInstanceId(msg) => {
            error_response(StatusCode::BAD_REQUEST, ErrorCode::InvalidInstanceId, msg)
        }
        FeederError::InvalidGraphId(msg) => {
            error_response(StatusCode::BAD_REQUEST, ErrorCode::InvalidGraphId, msg)
        }
        FeederError::SessionRequired => error_response(
            StatusCode::CONFLICT,
            ErrorCode::SessionRequired,
            "active feeder session required; register via POST /v1/feeder/session".into(),
        ),
        FeederError::FencedSession => error_response(
            StatusCode::CONFLICT,
            ErrorCode::FencedFeederSession,
            "feeder session or epoch is stale/fenced".into(),
        ),
        FeederError::LeaseExpired => error_response(
            StatusCode::CONFLICT,
            ErrorCode::LeaseExpired,
            "feeder lease expired; renew lease or register new session".into(),
        ),
        FeederError::GraphAlreadyInitialized => error_response(
            StatusCode::CONFLICT,
            ErrorCode::GraphAlreadyInitialized,
            "create_only requires uninitialized graph (generation 0)".into(),
        ),
        FeederError::GraphUninitialized => error_response(
            StatusCode::CONFLICT,
            ErrorCode::GraphUninitialized,
            "graph is uninitialized; baseline import required".into(),
        ),
        FeederError::GraphDesynchronized => error_response(
            StatusCode::CONFLICT,
            ErrorCode::GraphDesynchronized,
            "graph is desynchronized; full rebuild required".into(),
        ),
        FeederError::GenerationExhausted => error_response(
            StatusCode::CONFLICT,
            ErrorCode::GenerationExhausted,
            "generation counter exhausted; server restart required".into(),
        ),
        FeederError::StaleGeneration(msg) => {
            error_response(StatusCode::CONFLICT, ErrorCode::StaleGeneration, msg)
        }
        FeederError::SourceMismatch(msg) => {
            error_response(StatusCode::CONFLICT, ErrorCode::SourceMismatch, msg)
        }
        FeederError::SourceEpochMismatch(msg) => {
            error_response(StatusCode::CONFLICT, ErrorCode::SourceEpochMismatch, msg)
        }
        FeederError::OutOfOrderSequence { expected, received } => (
            StatusCode::CONFLICT,
            Json(Outcome::Error {
                code: ErrorCode::OutOfOrderSequence,
                message: format!(
                    "expected delivery sequence {}, received {}",
                    expected, received
                ),
                expected_sequence: Some(expected),
            }),
        )
            .into_response(),
        FeederError::SourcePredecessorMismatch(msg) => error_response(
            StatusCode::CONFLICT,
            ErrorCode::SourcePredecessorMismatch,
            msg,
        ),
        FeederError::ConflictingDuplicate(msg) => {
            error_response(StatusCode::CONFLICT, ErrorCode::ConflictingDuplicate, msg)
        }
        FeederError::UnverifiableDuplicate(msg) => {
            error_response(StatusCode::CONFLICT, ErrorCode::UnverifiableDuplicate, msg)
        }
        FeederError::SequenceExhausted => error_response(
            StatusCode::CONFLICT,
            ErrorCode::SequenceExhausted,
            "delivery sequence counter exhausted; server restart required".into(),
        ),
        FeederError::PreconditionFailed(msg) => error_response(
            StatusCode::PRECONDITION_FAILED,
            ErrorCode::PreconditionFailed,
            msg,
        ),
        FeederError::BarrierPositionMismatch { expected } => error_response(
            StatusCode::CONFLICT,
            ErrorCode::BarrierPositionMismatch,
            format!("barrier_source_position does not match applied position '{expected}'"),
        ),
        FeederError::BarrierNotReached { expected, received } => error_response(
            StatusCode::CONFLICT,
            ErrorCode::BarrierNotReached,
            format!(
                "barrier delivery sequence {} has not been reached; currently at {}",
                received, expected
            ),
        ),
        FeederError::SupersededBarrier { expected, received } => error_response(
            StatusCode::CONFLICT,
            ErrorCode::SupersededBarrier,
            format!(
                "barrier delivery sequence {} is superseded by applied delivery sequence {}",
                received, expected
            ),
        ),
        FeederError::InvalidLeaseDuration => error_response(
            StatusCode::BAD_REQUEST,
            ErrorCode::InvalidLeaseDuration,
            format!(
                "lease_duration_ms must be between {MIN_LEASE_DURATION_MS} and {MAX_LEASE_DURATION_MS}"
            ),
        ),
        FeederError::MalformedJson => error_response(
            StatusCode::BAD_REQUEST,
            ErrorCode::InvalidRequest,
            "request body is not valid JSON".into(),
        ),
        FeederError::UnprocessableJson(msg) => error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorCode::InvalidRequest,
            msg,
        ),
        FeederError::PayloadTooLarge => error_response(
            StatusCode::PAYLOAD_TOO_LARGE,
            ErrorCode::PayloadTooLarge,
            "import payload exceeds size limit".into(),
        ),
        FeederError::Domain(code, msg) => {
            error_response(StatusCode::UNPROCESSABLE_ENTITY, code, msg)
        }
        FeederError::InvalidRequest(msg) => error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorCode::InvalidRequest,
            msg,
        ),
        FeederError::TopologyLifecycleDisabled => lifecycle_disabled_response(),
    }
}

pub(crate) fn service_error(error: ServiceError) -> Response {
    service_error_on(&Target::Default, error)
}

/// The `X-Knotrel-Graph-Id` value: the default graph's static identifier
/// without copying, or a created graph's (always a valid header value).
fn graph_id_value(id: std::borrow::Cow<'static, str>) -> Option<axum::http::HeaderValue> {
    match id {
        std::borrow::Cow::Borrowed(id) => Some(axum::http::HeaderValue::from_static(id)),
        std::borrow::Cow::Owned(id) => axum::http::HeaderValue::try_from(id).ok(),
    }
}

/// The response to a refused or failed job on `target`.
///
/// A full lane and a tenant at its pending-job quota both answer 503 `busy`.
/// A failed graph answers 503 `unavailable` on the default graph's routes
/// and 409 `graph_unavailable` on the per-graph routes (per-graph
/// fail-stop: the server and its other graphs keep serving). A created graph
/// deleted after its lookup answers 404 `graph_not_found`.
/// A graph whose state is still being restored at startup: 503
/// `unavailable` on every route, to retry once the restore has ended.
fn graph_loading() -> Response {
    error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorCode::Unavailable,
        "the graph is loading (restored at startup); retry later".into(),
    )
}

pub(crate) fn service_error_on(target: &Target, error: ServiceError) -> Response {
    let (status, code, message) = match error {
        ServiceError::Cluster(refusal) => return cluster_refusal(refusal),
        ServiceError::Memory(refusal) => return refusal.response(),
        ServiceError::GraphLoadFailed => return graph_load_failed(),
        ServiceError::Busy | ServiceError::TenantQuota => (
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::Busy,
            "request capacity exhausted; retry later",
        ),
        ServiceError::GraphGone if !target.is_default() => (
            StatusCode::NOT_FOUND,
            ErrorCode::GraphNotFound,
            crate::graphs::NOT_FOUND_MESSAGE,
        ),
        ServiceError::Unavailable if !target.is_default() => {
            tracing::error!("graph failed while handling request");
            (
                StatusCode::CONFLICT,
                ErrorCode::GraphUnavailable,
                "the graph has failed and refuses all work; delete and recreate it",
            )
        }
        ServiceError::DurabilityFailed => {
            tracing::error!("durable graph failed: its log could not be written or synced");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorCode::DurabilityFailed,
                "the graph's log could not be written or synced; the graph is failed until it \
                 is recovered from disk and the outcome of this request is unknown: retry with \
                 the same Idempotency-Key after recovery",
            )
        }
        ServiceError::IdempotencyKeyReused => (
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorCode::IdempotencyKeyReused,
            "this Idempotency-Key was used with a different request",
        ),
        ServiceError::Loading => return graph_loading(),
        ServiceError::Unavailable | ServiceError::GraphGone => {
            tracing::error!("graph worker unavailable while handling request");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorCode::Unavailable,
                "graph worker unavailable",
            )
        }
    };
    error_response(status, code, message.into())
}

/// The answer of a job that a node in cluster mode did not serve
/// (ADR 0027): 503 `graph_owner_unavailable` when nothing was applied, 503
/// `commit_unconfirmed` when a write was applied without a confirmed lease,
/// 503 `graph_moving` when a write was refused in a move's cutover, 503
/// `replication_unavailable` when too few replicas are in sync, and 503
/// `replication_lagging` when they are too far behind.
pub(crate) fn cluster_refusal(refusal: crate::service::ClusterRefusal) -> Response {
    match refusal {
        crate::service::ClusterRefusal::OwnerUnavailable => crate::cluster::owner_unavailable(),
        crate::service::ClusterRefusal::Moving { retry_after } => {
            crate::cluster::moving(retry_after)
        }
        crate::service::ClusterRefusal::Unreplicated => crate::cluster::unreplicated(),
        crate::service::ClusterRefusal::Lagging => crate::cluster::lagging(),
        crate::service::ClusterRefusal::CommitUnconfirmed => error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::CommitUnconfirmed,
            "the change was applied, but this node lost its ownership of the graph before \
             confirming it: the outcome is unknown; for a durable graph, retry with the same \
             Idempotency-Key on the current owner"
                .into(),
        ),
    }
}

/// 503 `graph_load_failed`: the unloaded graph could not be loaded from its
/// files; it stays unloaded, the next request tries again, and other graphs
/// are not affected (ADR 0020 decision 7).
fn graph_load_failed() -> Response {
    error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorCode::GraphLoadFailed,
        "the graph could not be loaded from disk; it stays unloaded and the next request \
         tries again"
            .into(),
    )
}

pub(crate) fn error_response(status: StatusCode, code: ErrorCode, message: String) -> Response {
    (
        status,
        Json(Outcome::Error {
            code,
            message,
            expected_sequence: None,
        }),
    )
        .into_response()
}

/// `GET /v1/info` body: the startup metadata plus the authentication mode.
#[derive(Serialize)]
pub(crate) struct InfoBody {
    #[serde(flatten)]
    info: crate::ServerInfo,
    /// Serialized only when an authentication extension is enabled.
    #[serde(skip_serializing_if = "Option::is_none")]
    authentication: Option<&'static str>,
    /// Serialized only when a rate limit is configured.
    #[serde(skip_serializing_if = "Option::is_none")]
    rate_limit: Option<RateLimitInfo>,
}

/// The `rate_limit` member of `GET /v1/info`.
#[derive(Serialize)]
pub(crate) struct RateLimitInfo {
    requests: u32,
    per: &'static str,
    burst: u32,
}

impl From<crate::auth::RateLimit> for RateLimitInfo {
    fn from(limit: crate::auth::RateLimit) -> Self {
        Self {
            requests: limit.requests(),
            per: limit.period().as_str(),
            burst: limit.burst(),
        }
    }
}

/// Returns startup metadata without taking the graph lock or a worker permit.
pub(crate) async fn info(
    State(service): State<Service>,
    grant: Option<axum::Extension<crate::auth::Grant>>,
) -> Json<InfoBody> {
    Json(InfoBody {
        info: service.info(),
        authentication: grant.as_ref().map(|grant| grant.mode()),
        rate_limit: grant
            .as_ref()
            .and_then(|grant| grant.rate_limit())
            .map(RateLimitInfo::from),
    })
}

/// Reads live graph state through bounded worker admission and the graph mutex.
pub(crate) async fn stats(State(service): State<Service>) -> Response {
    stats_on(&service, &Target::Default).await
}

/// `GET /v1/stats` on `target` (shared with `GET /v1/graphs/{graph_id}/stats`).
pub(crate) async fn stats_on(service: &Service, target: &Target) -> Response {
    let mut response = match service.stats(target).await {
        Ok(stats_result) => {
            let mut res = Json(stats_result.snapshot).into_response();
            inject_metadata_headers(res.headers_mut(), stats_result.metadata);
            res
        }
        Err(error) => service_error_on(target, error),
    };
    // Monitoring reads must not be served from an intermediary's stored response.
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    response
}

/// `POST /v1/snapshots`: takes a snapshot of the default graph
/// (experimental, new in 1.3, ADR 0016). The body is ignored.
pub(crate) async fn create_snapshot(State(service): State<Service>) -> Response {
    snapshot_response(service.create_snapshot().await)
}

/// The response of a snapshot request (`POST /v1/snapshots`,
/// `POST /v1/graphs/{graph_id}/snapshots`).
pub(crate) fn snapshot_response(
    result: Result<
        Result<crate::snapshot::SnapshotCreated, crate::snapshot::SnapshotRefusal>,
        ServiceError,
    >,
) -> Response {
    use crate::snapshot::SnapshotRefusal;
    let refusal = match result {
        Ok(Ok(created)) => {
            let mut response = Json(created).into_response();
            response.headers_mut().insert(
                axum::http::header::CACHE_CONTROL,
                axum::http::HeaderValue::from_static("no-store"),
            );
            return response;
        }
        Ok(Err(refusal)) => refusal,
        Err(error) => return service_error(error),
    };
    let (status, code, message) = match refusal {
        SnapshotRefusal::Disabled => (
            StatusCode::CONFLICT,
            ErrorCode::SnapshotsDisabled,
            "snapshots are disabled: the graph's persistence is not snapshot \
             (KNOTREL_SNAPSHOT_DIR or KNOTREL_DATA_DIR, mode source_managed)"
                .to_owned(),
        ),
        SnapshotRefusal::InProgress => (
            StatusCode::CONFLICT,
            ErrorCode::SnapshotInProgress,
            "another snapshot is being taken; retry later".to_owned(),
        ),
        SnapshotRefusal::Uninitialized => (
            StatusCode::CONFLICT,
            ErrorCode::GraphUninitialized,
            "the graph has no generation yet; there is nothing to snapshot".to_owned(),
        ),
        SnapshotRefusal::Desynchronized => (
            StatusCode::CONFLICT,
            ErrorCode::GraphDesynchronized,
            "the graph is desynchronized; it matches no source position".to_owned(),
        ),
        SnapshotRefusal::Failed(reason) => (
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorCode::SnapshotFailed,
            format!("snapshot failed; earlier snapshots are unchanged: {reason}"),
        ),
    };
    error_response(status, code, message)
}

// ----- Inspection routes (read-only; KNOTREL_INSPECTION) -----

/// Default page size of the inspection routes.
const INSPECTION_DEFAULT_LIMIT: usize = 100;

/// Wire form of one node (`GET /v1/nodes`, `GET /v1/nodes/{node}`).
#[derive(Serialize)]
struct WireNodeRecord {
    node: String,
    active: bool,
    degree: Option<usize>,
}

impl From<crate::graph::NodeRecord> for WireNodeRecord {
    fn from(record: crate::graph::NodeRecord) -> Self {
        Self {
            node: record.node.to_string(),
            active: record.active,
            degree: record.degree,
        }
    }
}

#[derive(Serialize)]
struct WireNodePage {
    nodes: Vec<WireNodeRecord>,
    next_after: Option<String>,
}

#[derive(Serialize)]
struct WireIncidentEdge {
    neighbor: String,
    enabled: bool,
    effective: bool,
}

#[derive(Serialize)]
struct WireIncidentPage {
    node: WireNodeRecord,
    edges: Vec<WireIncidentEdge>,
    next_after: Option<String>,
}

#[derive(Serialize)]
struct WirePairRecord {
    source: String,
    target: String,
    enabled: bool,
    effective: bool,
}

#[derive(Serialize)]
struct WireEdgePage {
    edges: Vec<WirePairRecord>,
    next_after_source: Option<String>,
    next_after_target: Option<String>,
}

fn invalid_query(message: impl Into<String>) -> Response {
    error_response(
        StatusCode::UNPROCESSABLE_ENTITY,
        ErrorCode::InvalidRequest,
        message.into(),
    )
}

/// Validated query parameters of an inspection route. Unknown or repeated
/// parameters are rejected, like unknown JSON fields.
struct InspectQuery<'a> {
    pairs: Vec<(&'a str, &'a str)>,
}

impl<'a> InspectQuery<'a> {
    fn new(pairs: &'a [(String, String)], allowed: &[&str]) -> Result<Self, String> {
        let mut seen: Vec<(&str, &str)> = Vec::with_capacity(pairs.len());
        for (name, value) in pairs {
            if !allowed.contains(&name.as_str()) {
                // The unknown name is client input and is never quoted (T1.9).
                return Err(format!(
                    "unknown query parameter; allowed: {}",
                    if allowed.is_empty() {
                        "none".to_owned()
                    } else {
                        allowed.join(", ")
                    }
                ));
            }
            if seen.iter().any(|(seen_name, _)| *seen_name == name) {
                return Err(format!("duplicate query parameter `{name}`"));
            }
            seen.push((name, value));
        }
        Ok(Self { pairs: seen })
    }

    fn get(&self, name: &str) -> Option<&'a str> {
        self.pairs
            .iter()
            .find(|(key, _)| *key == name)
            .map(|(_, value)| *value)
    }

    fn node(&self, name: &str) -> Result<Option<u64>, String> {
        self.get(name)
            .map(|value| {
                WireNode::parse(value)
                    .map(|node| node.0)
                    .map_err(|reason| format!("`{name}`: {reason}"))
            })
            .transpose()
    }

    fn limit(&self) -> Result<usize, String> {
        let Some(value) = self.get("limit") else {
            return Ok(INSPECTION_DEFAULT_LIMIT);
        };
        match value.parse::<usize>() {
            Ok(limit)
                if value.bytes().all(|b| b.is_ascii_digit())
                    && (1..=crate::graph::INSPECTION_MAX_LIMIT).contains(&limit) =>
            {
                Ok(limit)
            }
            _ => Err(format!(
                "`limit` must be an integer from 1 to {}",
                crate::graph::INSPECTION_MAX_LIMIT
            )),
        }
    }

    fn node_filter(&self) -> Result<crate::graph::NodeFilter, String> {
        use crate::graph::NodeFilter;
        match self.get("state") {
            None | Some("all") => Ok(NodeFilter::All),
            Some("active") => Ok(NodeFilter::Active),
            Some("inactive") => Ok(NodeFilter::Inactive),
            Some(_) => Err("`state` must be all, active or inactive".into()),
        }
    }

    fn edge_filter(&self) -> Result<crate::graph::EdgeFilter, String> {
        use crate::graph::EdgeFilter;
        match self.get("state") {
            None | Some("all") => Ok(EdgeFilter::All),
            Some("enabled") => Ok(EdgeFilter::Enabled),
            Some("disabled") => Ok(EdgeFilter::Disabled),
            Some("effective") => Ok(EdgeFilter::Effective),
            Some("ineffective") => Ok(EdgeFilter::Ineffective),
            Some(_) => {
                Err("`state` must be all, enabled, disabled, effective or ineffective".into())
            }
        }
    }
}

fn inspect_error(error: crate::graph::InspectError) -> Response {
    use crate::graph::InspectError;
    match error {
        InspectError::Disabled => error_response(
            StatusCode::CONFLICT,
            ErrorCode::InspectionDisabled,
            "inspection routes are disabled; set KNOTREL_INSPECTION=true".into(),
        ),
        InspectError::Unsupported => error_response(
            StatusCode::CONFLICT,
            ErrorCode::InspectionUnsupported,
            "incident and edge listing require KNOTREL_ENGINE=compact-bfs or lifecycle support"
                .into(),
        ),
        InspectError::UnknownNode => error_response(
            StatusCode::NOT_FOUND,
            ErrorCode::UnknownNode,
            "unknown node".into(),
        ),
        InspectError::InvalidCursor => error_response(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorCode::InvalidCursor,
            "the cursor names a node that is not registered; restart the listing".into(),
        ),
    }
}

/// Runs one inspection read and renders it with the version headers captured
/// under the same lock acquisition. Every response carries `no-store`.
async fn inspect_response<T, W>(
    service: &Service,
    target: &Target,
    read: impl FnOnce(&crate::graph::ServiceGraph) -> Result<T, crate::graph::InspectError>
    + Send
    + 'static,
    render: impl FnOnce(T) -> W,
) -> Response
where
    T: Send + 'static,
    W: Serialize,
{
    let mut response = if service.inspection() {
        match service.inspect(target, read).await {
            Ok((Ok(value), metadata)) => {
                let mut response = Json(render(value)).into_response();
                inject_metadata_headers(response.headers_mut(), metadata);
                response
            }
            Ok((Err(error), _)) => inspect_error(error),
            Err(error) => service_error_on(target, error),
        }
    } else {
        // Rejected before admission: a disabled feature consumes no permit.
        inspect_error(crate::graph::InspectError::Disabled)
    };
    response.headers_mut().insert(
        axum::http::header::CACHE_CONTROL,
        axum::http::HeaderValue::from_static("no-store"),
    );
    response
}

pub(crate) type QueryPairs =
    Result<QueryString<Vec<(String, String)>>, axum::extract::rejection::QueryRejection>;

pub(crate) fn query_pairs(query: QueryPairs) -> Result<Vec<(String, String)>, String> {
    query
        .map(|QueryString(pairs)| pairs)
        .map_err(|_| "malformed query string".to_owned())
}

/// The query parameters of an inspection request, or why they are malformed.
pub(crate) type InspectPairs = Result<Vec<(String, String)>, String>;

/// `GET /v1/nodes`: nodes in ascending ID order.
pub(crate) async fn list_nodes(State(service): State<Service>, query: QueryPairs) -> Response {
    list_nodes_on(&service, &Target::Default, query_pairs(query)).await
}

/// `GET /v1/nodes` on `target` (shared with `GET /v1/graphs/{graph_id}/nodes`).
pub(crate) async fn list_nodes_on(
    service: &Service,
    target: &Target,
    query: InspectPairs,
) -> Response {
    let parsed = query.and_then(|pairs| {
        let query = InspectQuery::new(&pairs, &["after", "limit", "state"])?;
        Ok((query.node("after")?, query.limit()?, query.node_filter()?))
    });
    let (after, limit, filter) = match parsed {
        Ok(parsed) => parsed,
        Err(message) => return invalid_query(message),
    };
    inspect_response(
        service,
        target,
        move |graph| graph.list_nodes(after, limit, filter),
        |page| WireNodePage {
            nodes: page.nodes.into_iter().map(WireNodeRecord::from).collect(),
            next_after: page.next_after.map(|node| node.to_string()),
        },
    )
    .await
}

fn path_node(node: &str) -> Result<u64, String> {
    WireNode::parse(node)
        .map(|node| node.0)
        .map_err(|reason| format!("node: {reason}"))
}

/// The `{node}` segment of an inspection path. Axum rejects a segment that
/// does not percent-decode to UTF-8 (e.g. `%FF`) with a plain-text 400; the
/// handlers turn that rejection into the JSON error envelope instead.
type PathNode = Result<Path<String>, axum::extract::rejection::PathRejection>;

/// The response for a [`PathNode`] rejection (a segment that is not UTF-8):
/// 409 `inspection_disabled` when inspection is off (the switch is checked
/// first, so a disabled route never parses its path), and otherwise 422
/// `invalid_request`, like any other malformed node ID.
fn path_rejection(service: &Service) -> Response {
    if service.inspection() {
        // Like every other malformed node ID: no `Cache-Control`.
        invalid_query("node: path segment is not valid UTF-8")
    } else {
        let mut response = inspect_error(crate::graph::InspectError::Disabled);
        response.headers_mut().insert(
            axum::http::header::CACHE_CONTROL,
            axum::http::HeaderValue::from_static("no-store"),
        );
        response
    }
}

/// `GET /v1/nodes/{node}`: one node.
pub(crate) async fn get_node(
    State(service): State<Service>,
    node: PathNode,
    query: QueryPairs,
) -> Response {
    let Ok(Path(node)) = node else {
        return path_rejection(&service);
    };
    get_node_on(&service, &Target::Default, &node, query_pairs(query)).await
}

/// `GET /v1/nodes/{node}` on `target` (shared with
/// `GET /v1/graphs/{graph_id}/nodes/{node}`).
pub(crate) async fn get_node_on(
    service: &Service,
    target: &Target,
    node: &str,
    query: InspectPairs,
) -> Response {
    let parsed = query
        .and_then(|pairs| InspectQuery::new(&pairs, &[]).map(|_| ()))
        .and_then(|()| path_node(node));
    let node = match parsed {
        Ok(node) => node,
        Err(message) => return invalid_query(message),
    };
    inspect_response(
        service,
        target,
        move |graph| graph.inspect_node(node),
        WireNodeRecord::from,
    )
    .await
}

/// `GET /v1/nodes/{node}/edges`: incident edges of one node.
pub(crate) async fn list_node_edges(
    State(service): State<Service>,
    node: PathNode,
    query: QueryPairs,
) -> Response {
    let Ok(Path(node)) = node else {
        return path_rejection(&service);
    };
    list_node_edges_on(&service, &Target::Default, &node, query_pairs(query)).await
}

/// `GET /v1/nodes/{node}/edges` on `target` (shared with
/// `GET /v1/graphs/{graph_id}/nodes/{node}/edges`).
pub(crate) async fn list_node_edges_on(
    service: &Service,
    target: &Target,
    node: &str,
    query: InspectPairs,
) -> Response {
    let parsed = query.and_then(|pairs| {
        let query = InspectQuery::new(&pairs, &["after", "limit", "state"])?;
        Ok((
            path_node(node)?,
            query.node("after")?,
            query.limit()?,
            query.edge_filter()?,
        ))
    });
    let (node, after, limit, filter) = match parsed {
        Ok(parsed) => parsed,
        Err(message) => return invalid_query(message),
    };
    inspect_response(
        service,
        target,
        move |graph| graph.list_incident(node, after, limit, filter),
        |page| WireIncidentPage {
            node: page.node.into(),
            edges: page
                .edges
                .into_iter()
                .map(|edge| WireIncidentEdge {
                    neighbor: edge.neighbor.to_string(),
                    enabled: edge.enabled,
                    effective: edge.effective,
                })
                .collect(),
            next_after: page.next_after.map(|node| node.to_string()),
        },
    )
    .await
}

/// `GET /v1/edges`: every edge once, as `source < target`.
pub(crate) async fn list_edges(State(service): State<Service>, query: QueryPairs) -> Response {
    list_edges_on(&service, &Target::Default, query_pairs(query)).await
}

/// `GET /v1/edges` on `target` (shared with `GET /v1/graphs/{graph_id}/edges`).
pub(crate) async fn list_edges_on(
    service: &Service,
    target: &Target,
    query: InspectPairs,
) -> Response {
    let parsed = query.and_then(|pairs| {
        let query = InspectQuery::new(&pairs, &["after_source", "after_target", "limit", "state"])?;
        let after = match (query.node("after_source")?, query.node("after_target")?) {
            (None, None) => None,
            (Some(source), target) => Some((source, target)),
            (None, Some(_)) => {
                return Err("`after_target` requires `after_source`".to_owned());
            }
        };
        Ok((after, query.limit()?, query.edge_filter()?))
    });
    let (after, limit, filter) = match parsed {
        Ok(parsed) => parsed,
        Err(message) => return invalid_query(message),
    };
    inspect_response(
        service,
        target,
        move |graph| graph.list_edges(after, limit, filter),
        |page| WireEdgePage {
            edges: page
                .edges
                .into_iter()
                .map(|edge| WirePairRecord {
                    source: edge.source.to_string(),
                    target: edge.target.to_string(),
                    enabled: edge.enabled,
                    effective: edge.effective,
                })
                .collect(),
            next_after_source: page.next.map(|(source, _)| source.to_string()),
            next_after_target: page
                .next
                .and_then(|(_, target)| target.map(|target| target.to_string())),
        },
    )
    .await
}

/// Injects coherent graph identity and version headers into an HTTP response.
pub(crate) fn inject_metadata_headers(
    headers: &mut HeaderMap,
    metadata: crate::service::ResponseMetadata,
) {
    use axum::http::HeaderValue;
    // Correlation fields for the request's log lines (M6.3); recording on a
    // disabled span does nothing and allocates nothing.
    let span = tracing::Span::current();
    if !span.is_disabled() {
        span.record("generation", metadata.generation);
        span.record("state_version", metadata.state_version.as_str());
        if let Some(status) = metadata.sync_status {
            span.record("sync_status", status.as_str());
        }
    }
    // Owned strings become header values without another copy, and the
    // source position is percent-encoded once for both the ETag and its header.
    let encoded_position = metadata
        .source_position
        .as_deref()
        .map(crate::service::percent_encode_position);
    let etag = metadata.etag_with_encoded_position(encoded_position.as_deref().unwrap_or(""));
    if let Ok(val) = HeaderValue::try_from(etag) {
        headers.insert(axum::http::header::ETAG, val);
    }
    if let Ok(val) = HeaderValue::try_from(metadata.instance_id) {
        headers.insert(INSTANCE_ID_HEADER, val);
    }
    if let Some(graph_id) = graph_id_value(metadata.graph_id) {
        headers.insert(GRAPH_ID_HEADER, graph_id);
    }
    headers.insert(GENERATION_HEADER, HeaderValue::from(metadata.generation));
    if let Ok(val) = HeaderValue::try_from(metadata.state_version) {
        headers.insert(STATE_VERSION_HEADER, val);
    }
    if let Some(encoded) = encoded_position
        && let Ok(val) = HeaderValue::try_from(encoded)
    {
        headers.insert(SOURCE_POSITION_HEADER, val);
    }
    if let Some(status) = metadata.sync_status {
        headers.insert(
            SYNC_STATUS_HEADER,
            HeaderValue::from_static(status.as_str()),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The streaming import parser classifies and reports every body exactly
    /// as the former `simd_json` path did: the same decoded request, or the
    /// same 400/422 split with the same stable message.
    #[test]
    fn import_body_parser_matches_former_simd_json_classification() {
        fn former(body: &[u8]) -> Result<String, Option<String>> {
            let mut buffer = body.to_vec();
            simd_json::from_slice::<ImportRequest>(&mut buffer)
                .map(|request| format!("{request:?}"))
                .map_err(|err| err.is_data().then(|| request_error_message(&err)))
        }
        let head = r#""mode":"create_only","instance_id":"i","graph_id":"default","source_id":"s","source_epoch":"e","source_position":"p","feeder_session_id":"f","feeder_epoch":1"#;
        let with = |rest: &str| format!("{{{head},{rest}}}");
        let mut cases: Vec<Vec<u8>> = [
            with(r#""nodes":[],"edges":[]"#),
            with(r#""nodes":["1","2",{"node":"3","active":false}],"edges":[{"source":"1","target":"2"},{"source":"2","target":"3","enabled":false}]"#),
            with(r#""nodes":["\u0031\u0032"],"edges":[]"#),
            with(r#""nodes":["1"]"#),
            with(r#""nodes":[],"nodes":[],"edges":[]"#),
            with(r#""nodes":[],"edges":[],"extra":1"#),
            with(r#""nodes":{},"edges":[]"#),
            with(r#""nodes":["abc"],"edges":[]"#),
            with(r#""nodes":["-1"],"edges":[]"#),
            with(r#""nodes":[""],"edges":[]"#),
            with(r#""nodes":["99999999999999999999999"],"edges":[]"#),
            with(r#""nodes":[1],"edges":[]"#),
            with(r#""nodes":[null],"edges":[]"#),
            with(r#""nodes":[{"node":"1","active":null}],"edges":[]"#),
            with(r#""nodes":[{"node":"1","active":"no"}],"edges":[]"#),
            with(r#""nodes":[{"node":"1"}],"edges":[]"#),
            with(r#""nodes":[{"node":"1","active":true,"x":1}],"edges":[]"#),
            with(r#""nodes":[],"edges":[{"source":"1","target":"2","enabled":null}]"#),
            with(r#""nodes":[],"edges":[{"source":"1"}]"#),
            with(r#""nodes":[],"edges":[["1","2"]]"#),
            with(r#""nodes":[],"edges":[],"mode":"replace""#),
            format!(r#"{{"mode":"upsert",{}}}"#, &head[21..]),
            format!(r#"{{{}}}"#, head.replace("\"feeder_epoch\":1", "\"feeder_epoch\":-1")),
            format!(r#"{{{}}}"#, head.replace("\"feeder_epoch\":1", "\"feeder_epoch\":1.5")),
            format!(r#"{{{}}}"#, head.replace("\"feeder_epoch\":1", "\"feeder_epoch\":18446744073709551616")),
            format!(r#"{{{},"nodes":[],"edges":[]}}"#, head.replace("\"feeder_epoch\":1", "\"feeder_epoch\":\"1\"")),
            String::new(),
            "   ".into(),
            "[]".into(),
            "null".into(),
            "{".into(),
            with(r#""nodes":[],"edges":[]"#) + " x",
            with(r#""nodes":[],"edges":[]"#)[..40].into(),
            with(r#""nodes":["1",],"edges":[]"#),
            with(r#""nodes":["1"] "edges":[]"#),
            format!("\u{feff}{}", with(r#""nodes":[],"edges":[]"#)),
            "[".repeat(200) + &"]".repeat(200),
        ]
        .into_iter()
        .map(String::into_bytes)
        .collect();
        cases.push(b"{\"mode\":\"create_only\xff\"}".to_vec());
        for extra in [
            r#""nodes":[18446744073709551616],"edges":[]"#,
            r#""nodes":[-9223372036854775809],"edges":[]"#,
            r#""nodes":[1e400],"edges":[]"#,
            r#""nodes":[1.0],"edges":[]"#,
            r#""nodes":[-0],"edges":[]"#,
            r#""nodes":[01],"edges":[]"#,
            r#""nodes":[NaN],"edges":[]"#,
            r#""nodes":["\ud800"],"edges":[]"#,
            r#""nodes":["\x"],"edges":[]"#,
            r#""nodes":["a	b"],"edges":[]"#,
            r#""nodes":[true],"edges":[]"#,
            r#""nodes":["0","18446744073709551615"],"edges":[]"#,
        ] {
            cases.push(with(extra).into_bytes());
        }
        // Accepted bodies with escapes and number spellings decode alike.
        for epoch in ["0", "-0", "18446744073709551615", "1e2", "1.0"] {
            cases.push(
                format!(
                    r#"{{{},"nodes":[],"edges":[]}}"#,
                    head.replace("\"feeder_epoch\":1", &format!("\"feeder_epoch\":{epoch}"))
                )
                .into_bytes(),
            );
        }
        // Escapes in an accepted body decode alike.
        let escaped = head.replace(
            r#""source_position":"p""#,
            r#""source_position":"a\n\u0000\/\"b""#,
        );
        cases.push(format!(r#"{{{escaped},"nodes":["7"],"edges":[]}}"#).into_bytes());
        for extra in [
            r#""nodes":["\ud800\u0041"],"edges":[]"#,
            r#""nodes":["\udc00"],"edges":[]"#,
            r#""nodes":["1"],"edges":[{"source":"1","target":"2","source":"3"}]"#,
            r#""nodes":[{"node":"1","active":false,"node":"2"}],"edges":[]"#,
            r#""nodes":["1"],"edges":[],"edges":[]"#,
            r#""nodes":["1"],"edges":[{"source":"1","target":"2","enabled":0}]"#,
            r#""nodes":["1\u0000"],"edges":[]"#,
            r#""nodes":["1"],"edges":[]  "#,
            r#""nodes":["１"],"edges":[]"#,
            r#""nodes":["1"],"edges":[{"source":"1","target":"2","enabled":true}]"#,
            r#""nodes":["1"],"edges":[{"target":"2","source":"1"}]"#,
            r#""nodes":["1"],"edges":[["1","2",false]]"#,
            r#""nodes":["1"],"edges":[["1"]]"#,
            r#""nodes":["1"],"edges":[["1","2",false,1]]"#,
        ] {
            cases.push(with(extra).into_bytes());
        }
        cases.push(
            with(r#""nodes":["1"],"edges":[]"#)
                .into_bytes()
                .into_iter()
                .chain(*b"\n\t ")
                .collect(),
        );
        cases.push(
            with(r#""nodes":["1"],"edges":[]"#)
                .into_bytes()
                .into_iter()
                .chain(*b"\0")
                .collect(),
        );
        cases.push(b"{\"mode\":\"create_only\",\"instance_id\":\"\xc3\x28\"}".to_vec());
        cases.push(b"{\"mode\":\"create_only\",\"instance_id\":\"\xed\xa0\x80\"}".to_vec());
        cases.push(("{".repeat(300) + &"}".repeat(300)).into_bytes());
        cases.push(
            with(r#""nodes":["1"],"edges":[]"#)
                .replace(':', " : ")
                .into_bytes(),
        );
        cases.push(
            with(r#""nodes":["1"],"edges":[]"#)
                .replace(',', "\r\n,")
                .into_bytes(),
        );
        // The fast path must classify every body as serde_json does.
        for body in &cases {
            assert_eq!(
                sonic_rs::from_slice::<ImportRequest>(body)
                    .map(|r| format!("{r:?}"))
                    .ok(),
                serde_json::from_slice::<ImportRequest>(body)
                    .map(|r| format!("{r:?}"))
                    .ok(),
                "{:?}",
                String::from_utf8_lossy(body)
            );
        }
        let accepted = cases.iter().filter(|body| former(body).is_ok()).count();
        assert!(accepted >= 6, "{accepted} accepted bodies");
        for body in &cases {
            let streaming = parse_import_body(body).map(|request| format!("{request:?}"));
            assert_eq!(
                streaming,
                former(body),
                "{:?}",
                String::from_utf8_lossy(body)
            );
        }
    }
    /// Seeded byte mutations of valid bodies: `sonic_rs` accepts exactly
    /// what `serde_json` accepts and decodes it identically.
    #[test]
    fn import_fast_parser_matches_serde_json_under_mutation() {
        let seeds: [&[u8]; 2] = [
            br#"{"mode":"create_only","instance_id":"i","graph_id":"default","source_id":"s","source_epoch":"e","source_position":"p","feeder_session_id":"f","feeder_epoch":1,"nodes":["1",{"node":"2","active":false},"3"],"edges":[{"source":"1","target":"2"},{"source":"2","target":"3","enabled":false}]}"#,
            br#"{"mode":"replace","instance_id":"i\n\u00e9","graph_id":"default","source_id":"s","source_epoch":"e","source_position":"p\"q","feeder_session_id":"f","feeder_epoch":18446744073709551615,"nodes":["1",{"node":"2","active":true}],"edges":[["1","2"],{"source":"2","target":"1","enabled":false}]}"#,
        ];
        let alphabet = b"{}[]\",:0123456789-+.eE \\/ubnrtfx\x00\x7f\xc3\xa9\xffnodeactivesourcetargetenabledtruefalsenull";
        let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut accepted = 0;
        for i in 0..20_000 {
            let mut body = seeds[i % seeds.len()].to_vec();
            for _ in 0..1 + next() % 3 {
                let at = (next() as usize) % body.len();
                let byte = alphabet[(next() as usize) % alphabet.len()];
                match next() % 3 {
                    0 => body[at] = byte,
                    1 => body.insert(at, byte),
                    _ => {
                        body.remove(at);
                    }
                }
            }
            let fast = sonic_rs::from_slice::<ImportRequest>(&body).map(|r| format!("{r:?}"));
            let reference =
                serde_json::from_slice::<ImportRequest>(&body).map(|r| format!("{r:?}"));
            accepted += usize::from(reference.is_ok());
            assert_eq!(
                fast.ok(),
                reference.ok(),
                "{:?}",
                String::from_utf8_lossy(&body)
            );
        }
        assert!(accepted > 100, "{accepted} mutated bodies accepted");
    }

    use crate::{Lifecycle, ServerConfig, ServerMode};
    use axum::http::HeaderValue;

    /// Lifecycle operations that reach a plain graph (request validation
    /// rejects them earlier) still fail with `topology_lifecycle_disabled`
    /// (409), never as a silent no-op; `UnsupportedEngine` maps to
    /// `invalid_request`; an import node of the wrong JSON type is refused.
    #[test]
    fn lifecycle_paths_on_a_plain_graph_and_error_mappings() {
        let mut graph: ServiceGraph =
            knotrel_core::ConnectivityGraph::new(knotrel_core::EngineConfig::CompactBfs).into();
        for operation in [
            Operation::SetNodeActive {
                node: WireNode(1),
                active: false,
            },
            Operation::RemoveNode { node: WireNode(1) },
            Operation::NodeState { node: WireNode(1) },
            Operation::EdgeState {
                source: WireNode(1),
                target: WireNode(2),
            },
        ] {
            let outcome = operation.apply(&mut graph);
            assert!(matches!(
                outcome,
                Outcome::Error {
                    code: ErrorCode::TopologyLifecycleDisabled,
                    ..
                }
            ));
            assert_eq!(outcome.into_response().status(), StatusCode::CONFLICT);
        }
        let (code, message) = lifecycle_error_code(LifecycleError::UnsupportedEngine {
            engine: knotrel_core::EngineConfig::Hdt,
        });
        assert_eq!(code, ErrorCode::InvalidRequest);
        assert!(message.contains("hdt"), "{message}");
        let error = serde_json::from_str::<ImportNode>("5")
            .unwrap_err()
            .to_string();
        assert!(error.contains("a string"), "{error}");
    }

    #[test]
    fn typed_wire_vocabulary_matches_the_http_contract() {
        assert_eq!(
            Route::ALL.map(Route::as_str),
            [
                "/health",
                "/ready",
                "/ready/cluster",
                "/metrics",
                "/v1/info",
                "/v1/stats",
                "/v1/operations",
                "/v1/batch",
                "/v1/import",
                "/v1/feeder/session",
                "/v1/feeder/heartbeat",
                "/v1/feeder/import",
                "/v1/feeder/events",
                "/v1/feeder/gap",
                "/v1/feeder/barrier",
                "/v1/nodes",
                "/v1/nodes/{node}",
                "/v1/nodes/{node}/edges",
                "/v1/edges",
                "/v1/graphs",
                "/v1/graphs/{graph_id}",
                "/v1/snapshots",
                "/v1/backups",
                "/v1/backups/{backup_id}",
                "/v1/backups/{backup_id}/restore",
                "/v1/cluster/nodes",
                "/v1/cluster/graphs",
                "/v1/cluster/graphs/{graph_id}",
                "/v1/cluster/graphs/{graph_id}/move",
                "/v1/cluster/nodes/{node}/drain",
                "/v1/cluster/graphs/{graph_id}/adopt",
                "/v1/cluster/graphs/{graph_id}/promote",
                "/v1/cluster/copies",
                "/v1/cluster/copies/{graph_id}",
                "/v1/cluster/copies/{graph_id}/release",
            ]
        );
        assert_eq!(INSTANCE_ID_HEADER.as_str(), "x-knotrel-instance-id");
        assert_eq!(GRAPH_ID_HEADER.as_str(), "x-knotrel-graph-id");
        assert_eq!(GENERATION_HEADER.as_str(), "x-knotrel-generation");
        assert_eq!(STATE_VERSION_HEADER.as_str(), "x-knotrel-state-version");
        assert_eq!(SOURCE_POSITION_HEADER.as_str(), "x-knotrel-source-position");
        assert_eq!(SYNC_STATUS_HEADER.as_str(), "x-knotrel-sync-status");
        assert_eq!(DEFAULT_GRAPH_ID, "default");
        assert_eq!(MIN_LEASE_DURATION_MS, 1_000);
        assert_eq!(MAX_LEASE_DURATION_MS, 60_000);
        assert_eq!(MAX_EVENT_ID_BYTES, 64);
        assert_eq!(MAX_SOURCE_POSITION_BYTES, 256);

        assert_eq!(
            FeederOperation::ALL.map(FeederOperation::as_str),
            [
                "link",
                "cut",
                "add_node",
                "progress",
                "set_node_active",
                "set_edge_enabled",
                "remove_node"
            ]
        );
        for operation in FeederOperation::ALL {
            assert_eq!(FeederOperation::parse(operation.as_str()), Some(operation));
        }
        assert_eq!(FeederOperation::parse("unknown"), None);
        assert_eq!(
            FeederResult::ALL.map(|result| serde_json::to_string(&result).unwrap()),
            [
                "\"published\"",
                "\"session_acquired\"",
                "\"heartbeat_acknowledged\"",
                "\"applied\"",
                "\"duplicate\"",
                "\"partial_failure\"",
                "\"gap_acknowledged\"",
                "\"already_synchronized\"",
                "\"synchronized\"",
            ]
        );
        assert_eq!(
            serde_json::to_string(&DuplicateStatus::AlreadyApplied).unwrap(),
            "\"already_applied\""
        );
        assert_eq!(
            serde_json::to_string(&RequiredAction::FullRebuildRequired).unwrap(),
            "\"full_rebuild_required\""
        );

        assert_eq!(
            ErrorCode::ALL.map(ErrorCode::as_str),
            [
                "adoption_not_assigned",
                "adoption_refused",
                "authority_mismatch",
                "backup_corrupt",
                "backup_exists",
                "backup_in_progress",
                "backup_incomplete",
                "backup_not_found",
                "backup_unsupported",
                "backup_unsupported_version",
                "backups_disabled",
                "barrier_not_reached",
                "barrier_position_mismatch",
                "busy",
                "cluster_discovery_disabled",
                "cluster_node_not_found",
                "cluster_unavailable",
                "commit_unconfirmed",
                "conflicting_duplicate",
                "copy_corrupt",
                "desynchronized",
                "direct_mutation_disabled",
                "durability_failed",
                "edge_limit_exceeded",
                "event_failed",
                "fenced_feeder_session",
                "forbidden",
                "generation_exhausted",
                "graph_already_initialized",
                "graph_desynchronized",
                "graph_id_taken",
                "graph_load_failed",
                "graph_moving",
                "graph_not_found",
                "graph_not_owned",
                "graph_owner_unavailable",
                "graph_quota_exceeded",
                "graph_replicated",
                "graph_too_large",
                "graph_unavailable",
                "graph_uninitialized",
                "idempotency_key_reused",
                "idempotency_window_full",
                "import_in_progress",
                "import_stalled",
                "inspection_disabled",
                "inspection_unsupported",
                "invalid_batch_size",
                "invalid_cursor",
                "invalid_edge",
                "invalid_graph_id",
                "invalid_instance_id",
                "invalid_lease_duration",
                "invalid_node",
                "invalid_request",
                "lease_expired",
                "loading",
                "memory_budget_exceeded",
                "memory_busy",
                "mode_conflict",
                "move_refused",
                "node_limit_exceeded",
                "nothing_to_back_up",
                "out_of_order_sequence",
                "payload_too_large",
                "persistence_unavailable",
                "precondition_failed",
                "promotion_not_assigned",
                "promotion_refused",
                "rate_limited",
                "release_refused",
                "replication_lagging",
                "replication_no_placement",
                "replication_requires_mutual_tls",
                "replication_unavailable",
                "replication_unsupported",
                "request_timeout",
                "self_loop",
                "sequence_exhausted",
                "session_required",
                "shutting_down",
                "snapshot_failed",
                "snapshot_in_progress",
                "snapshots_disabled",
                "source_epoch_mismatch",
                "source_mismatch",
                "source_predecessor_mismatch",
                "stale_generation",
                "stale_instance_id",
                "superseded_barrier",
                "too_many_connections",
                "topology_lifecycle_disabled",
                "unauthenticated",
                "unavailable",
                "uninitialized",
                "unknown_edge",
                "unknown_node",
                "unverifiable_duplicate",
                "wrong_node",
            ]
        );
    }

    /// Ties the Rust error-code enum to the `ErrorCode` schema of
    /// `docs/openapi.yaml`: the same codes, in the same (sorted) order, so a
    /// code cannot be added on one side only (decision 5 of the v1.0
    /// contract freeze review).
    #[test]
    fn error_codes_match_the_openapi_enum() {
        let path = concat!(env!("CARGO_MANIFEST_DIR"), "/../../docs/openapi.yaml");
        let spec = std::fs::read_to_string(path).unwrap();
        let mut lines = spec
            .lines()
            .skip_while(|line| *line != "    ErrorCode:")
            .skip(1);
        assert!(
            lines.any(|line| line == "      enum:"),
            "ErrorCode schema without an enum in {path}"
        );
        let documented: Vec<&str> = lines
            .map_while(|line| line.strip_prefix("        - "))
            .collect();
        let implemented: Vec<&str> = ErrorCode::ALL.iter().map(|c| c.as_str()).collect();
        assert_eq!(implemented, documented);
        let mut sorted = documented.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(sorted, documented, "OpenAPI ErrorCode enum must be sorted");
        // Every code serializes to its documented string.
        for code in ErrorCode::ALL {
            assert_eq!(
                serde_json::to_value(code).unwrap(),
                serde_json::Value::from(code.as_str())
            );
        }
    }

    fn make_service(mode: ServerMode) -> Service {
        let config = ServerConfig::default().with_mode(mode);
        Service::with_config(
            knotrel_core::ConnectivityGraph::default(),
            2,
            Lifecycle::new(),
            &config,
        )
    }

    #[test]
    fn test_wire_node_parsing() {
        assert_eq!(WireNode::parse("123").unwrap().0, 123);
        assert_eq!(WireNode::parse("0").unwrap().0, 0);
        assert!(WireNode::parse("").is_err());
        assert!(WireNode::parse("abc").is_err());
        assert!(WireNode::parse("-1").is_err());
        assert!(WireNode::parse("18446744073709551616").is_err());
    }

    /// Pins the node-ID wire contract through the real JSON parser: accepted
    /// forms, the client-visible message of every rejection, and its status.
    #[test]
    fn wire_node_json_contract_is_preserved() {
        fn parse(body: &str) -> Result<Operation, (bool, String)> {
            let mut bytes = body.as_bytes().to_vec();
            simd_json::from_slice::<Operation>(&mut bytes)
                .map_err(|err| (err.is_data(), request_error_message(&err)))
        }
        let connected = |source: &str, target: &str| {
            format!(r#"{{"op":"connected","source":{source},"target":{target}}}"#)
        };
        for (source, expected) in [
            (r#""0""#, 0),
            (r#""42""#, 42),
            (r#""18446744073709551615""#, u64::MAX),
            (r#""007""#, 7),
            (r#""\u0031\u0032""#, 12),
        ] {
            let parsed = parse(&connected(source, r#""1""#));
            assert!(
                matches!(&parsed, Ok(Operation::Connected { source, target })
                    if (source.0, target.0) == (expected, 1)),
                "{source}: {parsed:?}"
            );
        }
        let digits = "node IDs must be nonempty strings of ASCII decimal digits";
        let shape = "request body does not match the expected shape";
        for (source, message) in [
            (r#""""#, digits),
            (r#""abc""#, digits),
            (r#""-1""#, digits),
            (r#""+1""#, digits),
            (r#"" 1""#, digits),
            (r#""1.0""#, digits),
            (r#""\u0661""#, digits),
            (r#""18446744073709551616""#, shape),
            ("1", shape),
            ("-1", shape),
            ("1.5", shape),
            ("null", shape),
            ("true", shape),
            ("[]", shape),
            ("{}", shape),
        ] {
            assert_eq!(
                parse(&connected(source, r#""1""#)).unwrap_err(),
                (true, message.to_owned()),
                "{source}"
            );
        }
        assert_eq!(
            parse(r#"{"op":"connected","source":"1""#).unwrap_err(),
            (false, "request body is not valid JSON".to_owned())
        );
    }

    /// Known feeder operations resolve while parsing; unknown names survive
    /// for validation's message; non-strings remain shape errors.
    #[test]
    fn feeder_event_op_json_contract_is_preserved() {
        fn parse(op: &str) -> Result<FeederEvent, (bool, String)> {
            let mut bytes = format!(
                r#"{{"event_id":"e","delivery_sequence":1,"prev_delivery_sequence":0,"source_position":"p","prev_source_position":"","op":{op}}}"#
            )
            .into_bytes();
            simd_json::from_slice::<FeederEvent>(&mut bytes)
                .map_err(|err| (err.is_data(), request_error_message(&err)))
        }
        for operation in FeederOperation::ALL {
            let event = parse(&format!(r#""{}""#, operation.as_str())).unwrap();
            assert_eq!(event.op, WireOp::Known(operation));
        }
        assert_eq!(
            parse(r#""LINK""#).unwrap().op,
            WireOp::Unknown("LINK".into())
        );
        assert_eq!(parse(r#""""#).unwrap().op, WireOp::Unknown(String::new()));
        for op in ["1", "null", "[]"] {
            assert_eq!(
                parse(op).unwrap_err(),
                (
                    true,
                    "request body does not match the expected shape".to_owned()
                ),
                "{op}"
            );
            // Type errors read exactly like those of `String`.
            let wire = serde_json::from_str::<WireOp>(op).unwrap_err().to_string();
            let string = serde_json::from_str::<String>(op).unwrap_err().to_string();
            assert_eq!(wire, string, "{op}");
            assert!(wire.contains("expected a string"), "{wire}");
        }
    }

    #[test]
    fn test_inject_metadata_headers() {
        let mut headers = HeaderMap::new();
        let metadata = crate::service::ResponseMetadata {
            instance_id: "srv-test-1".into(),
            graph_id: "default".into(),
            generation: 2,
            state_version: "42".into(),
            source_position: Some("pos/1".into()),
            sync_status: Some(crate::service::SyncStatus::CatchingUp),
        };
        inject_metadata_headers(&mut headers, metadata);
        assert_eq!(headers.get("etag").unwrap(), "\"2.42.pos%2F1\"");
        assert_eq!(headers.get("x-knotrel-instance-id").unwrap(), "srv-test-1");
        assert_eq!(headers.get("x-knotrel-graph-id").unwrap(), "default");
        assert_eq!(headers.get("x-knotrel-generation").unwrap(), "2");
        assert_eq!(headers.get("x-knotrel-state-version").unwrap(), "42");
        assert_eq!(headers.get("x-knotrel-source-position").unwrap(), "pos%2F1");
        assert_eq!(headers.get("x-knotrel-sync-status").unwrap(), "catching_up");
    }

    #[tokio::test]
    async fn test_feeder_session_validation() {
        let standalone = make_service(ServerMode::Standalone);
        let resp = feeder_session(
            HeaderMap::new(),
            State(standalone),
            Err(StatusCode::BAD_REQUEST.into_response()),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);

        let sm = make_service(ServerMode::SourceManaged);
        let instance_id = sm.instance_id().to_string();

        // Missing header
        let resp = feeder_session(
            HeaderMap::new(),
            State(sm.clone()),
            Err(StatusCode::BAD_REQUEST.into_response()),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // Header mismatch
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-knotrel-instance-id",
            HeaderValue::from_static("srv-wrong"),
        );
        let resp = feeder_session(
            headers.clone(),
            State(sm.clone()),
            Err(StatusCode::BAD_REQUEST.into_response()),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);

        // Body mismatch
        let mut valid_headers = HeaderMap::new();
        valid_headers.insert(
            "x-knotrel-instance-id",
            HeaderValue::from_str(&instance_id).unwrap(),
        );
        let body_mismatch = SessionRequest {
            instance_id: "srv-wrong".into(),
            feeder_session_id: "f-1".into(),
            feeder_epoch: 1,
            lease_duration_ms: 1000,
        };
        let resp = feeder_session(
            valid_headers.clone(),
            State(sm.clone()),
            Ok(SimdJson(body_mismatch)),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn test_feeder_heartbeat_validation() {
        let standalone = make_service(ServerMode::Standalone);
        let resp = feeder_heartbeat(
            HeaderMap::new(),
            State(standalone),
            Err(StatusCode::BAD_REQUEST.into_response()),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);

        let sm = make_service(ServerMode::SourceManaged);
        let instance_id = sm.instance_id().to_string();

        let resp = feeder_heartbeat(
            HeaderMap::new(),
            State(sm.clone()),
            Err(StatusCode::BAD_REQUEST.into_response()),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let mut valid_headers = HeaderMap::new();
        valid_headers.insert(
            "x-knotrel-instance-id",
            HeaderValue::from_str(&instance_id).unwrap(),
        );
        let body_mismatch = HeartbeatRequest {
            instance_id: "srv-wrong".into(),
            feeder_session_id: "f-1".into(),
            feeder_epoch: 1,
        };
        let resp = feeder_heartbeat(
            valid_headers,
            State(sm.clone()),
            Ok(SimdJson(body_mismatch)),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn test_feeder_events_validation() {
        let standalone = make_service(ServerMode::Standalone);
        let resp = feeder_events(
            HeaderMap::new(),
            State(standalone),
            Err(StatusCode::BAD_REQUEST.into_response()),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);

        let sm = make_service(ServerMode::SourceManaged);
        let instance_id = sm.instance_id().to_string();

        let resp = feeder_events(
            HeaderMap::new(),
            State(sm.clone()),
            Err(StatusCode::BAD_REQUEST.into_response()),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let mut valid_headers = HeaderMap::new();
        valid_headers.insert(
            "x-knotrel-instance-id",
            HeaderValue::from_str(&instance_id).unwrap(),
        );
        let body_mismatch = FeederEventsRequest {
            instance_id: "srv-wrong".into(),
            graph_id: "default".into(),
            generation: 1,
            feeder_session_id: "f-1".into(),
            feeder_epoch: 1,
            source_id: "pg-1".into(),
            source_epoch: "ep-1".into(),
            events: vec![],
        };
        let resp = feeder_events(
            valid_headers,
            State(sm.clone()),
            Ok(SimdJson(body_mismatch)),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn test_feeder_gap_validation() {
        let standalone = make_service(ServerMode::Standalone);
        let resp = feeder_gap(
            HeaderMap::new(),
            State(standalone),
            Err(StatusCode::BAD_REQUEST.into_response()),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);

        let sm = make_service(ServerMode::SourceManaged);
        let instance_id = sm.instance_id().to_string();

        let resp = feeder_gap(
            HeaderMap::new(),
            State(sm.clone()),
            Err(StatusCode::BAD_REQUEST.into_response()),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let mut valid_headers = HeaderMap::new();
        valid_headers.insert(
            "x-knotrel-instance-id",
            HeaderValue::from_str(&instance_id).unwrap(),
        );
        let body_mismatch = GapRequest {
            instance_id: "srv-wrong".into(),
            graph_id: "default".into(),
            generation: 1,
            feeder_session_id: "f-1".into(),
            feeder_epoch: 1,
            failed_delivery_sequence: 1,
            reason: Some("test".into()),
        };
        let resp = feeder_gap(
            valid_headers,
            State(sm.clone()),
            Ok(SimdJson(body_mismatch)),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn test_source_managed_mutation_rejection() {
        let sm = make_service(ServerMode::SourceManaged);
        let op_link1 = Operation::Link {
            source: WireNode(1),
            target: WireNode(2),
        };
        let op_link2 = Operation::Link {
            source: WireNode(1),
            target: WireNode(2),
        };
        let resp = single(
            State(sm.clone()),
            None,
            HeaderMap::new(),
            Ok(SimdJson(op_link1)),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);

        let batch_req = Batch {
            operations: vec![op_link2],
        };
        let resp_b = batch(
            State(sm.clone()),
            None,
            HeaderMap::new(),
            Ok(SimdJson(batch_req)),
        )
        .await;
        assert_eq!(resp_b.status(), StatusCode::CONFLICT);

        let empty_batch = Batch { operations: vec![] };
        let resp_empty = batch(
            State(sm.clone()),
            None,
            HeaderMap::new(),
            Ok(SimdJson(empty_batch)),
        )
        .await;
        assert_eq!(resp_empty.status(), StatusCode::UNPROCESSABLE_ENTITY);
    }

    #[test]
    fn test_feeder_error_status_mapping() {
        use crate::service::FeederError;
        let cases = [
            (
                FeederError::InvalidInstanceId("test".into()),
                StatusCode::BAD_REQUEST,
            ),
            (
                FeederError::StaleInstanceId("test".into()),
                StatusCode::CONFLICT,
            ),
            (
                FeederError::InvalidGraphId("test".into()),
                StatusCode::BAD_REQUEST,
            ),
            (
                FeederError::StaleGeneration("test".into()),
                StatusCode::CONFLICT,
            ),
            (FeederError::FencedSession, StatusCode::CONFLICT),
            (FeederError::LeaseExpired, StatusCode::CONFLICT),
            (FeederError::GraphAlreadyInitialized, StatusCode::CONFLICT),
            (FeederError::GraphUninitialized, StatusCode::CONFLICT),
            (FeederError::GraphDesynchronized, StatusCode::CONFLICT),
            (
                FeederError::PreconditionFailed("test".into()),
                StatusCode::PRECONDITION_FAILED,
            ),
            (
                FeederError::SourceMismatch("test".into()),
                StatusCode::CONFLICT,
            ),
            (
                FeederError::SourceEpochMismatch("test".into()),
                StatusCode::CONFLICT,
            ),
            (
                FeederError::OutOfOrderSequence {
                    expected: 1,
                    received: 2,
                },
                StatusCode::CONFLICT,
            ),
            (
                FeederError::ConflictingDuplicate("test".into()),
                StatusCode::CONFLICT,
            ),
            (
                FeederError::UnverifiableDuplicate("test".into()),
                StatusCode::CONFLICT,
            ),
            (FeederError::SequenceExhausted, StatusCode::CONFLICT),
            (FeederError::GenerationExhausted, StatusCode::CONFLICT),
            (
                FeederError::InvalidRequest("test".into()),
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
            (FeederError::Unavailable, StatusCode::SERVICE_UNAVAILABLE),
            (
                FeederError::ImportInProgress,
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (
                FeederError::LaneBusy(crate::service::Lane::FeederData),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (
                FeederError::LaneBusy(crate::service::Lane::FeederControl),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (FeederError::SessionRequired, StatusCode::CONFLICT),
            (FeederError::ModeMismatch, StatusCode::CONFLICT),
            (FeederError::InvalidLeaseDuration, StatusCode::BAD_REQUEST),
            (FeederError::MalformedJson, StatusCode::BAD_REQUEST),
            (
                FeederError::UnprocessableJson("err".into()),
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
            (FeederError::PayloadTooLarge, StatusCode::PAYLOAD_TOO_LARGE),
            (
                FeederError::Domain(ErrorCode::InvalidEdge, "err_msg".into()),
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
            (
                FeederError::SupersededBarrier {
                    expected: 1,
                    received: 0,
                },
                StatusCode::CONFLICT,
            ),
            (
                FeederError::SourcePredecessorMismatch("err".into()),
                StatusCode::CONFLICT,
            ),
        ];
        for (err, expected_status) in cases {
            let resp = feeder_error(err);
            assert_eq!(resp.status(), expected_status);
        }
    }

    /// Every counted feeder rejection is labelled with the wire code its
    /// response carries, except domain errors, which collapse to
    /// `event_failed`; admission, adapter-only and import-only errors are
    /// not counted.
    #[tokio::test]
    async fn feeder_rejection_labels_match_wire_codes() {
        use crate::metrics::FeederRejection;
        use crate::service::FeederError;
        let s = || "x".to_owned();
        let cases = [
            (FeederError::ImportInProgress, None),
            (
                FeederError::LaneBusy(crate::service::Lane::FeederData),
                None,
            ),
            (
                FeederError::LaneBusy(crate::service::Lane::FeederControl),
                None,
            ),
            (FeederError::Unavailable, None),
            (FeederError::ModeMismatch, None),
            (FeederError::StaleInstanceId(s()), None),
            (FeederError::InvalidInstanceId(s()), None),
            (FeederError::InvalidGraphId(s()), None),
            (FeederError::SessionRequired, Some("session_required")),
            (FeederError::FencedSession, Some("fenced_feeder_session")),
            (FeederError::LeaseExpired, Some("lease_expired")),
            (FeederError::GraphAlreadyInitialized, None),
            (FeederError::GraphUninitialized, Some("graph_uninitialized")),
            (
                FeederError::GraphDesynchronized,
                Some("graph_desynchronized"),
            ),
            (FeederError::GenerationExhausted, None),
            (FeederError::StaleGeneration(s()), Some("stale_generation")),
            (FeederError::SourceMismatch(s()), Some("source_mismatch")),
            (
                FeederError::SourceEpochMismatch(s()),
                Some("source_epoch_mismatch"),
            ),
            (
                FeederError::OutOfOrderSequence {
                    expected: 1,
                    received: 2,
                },
                Some("out_of_order_sequence"),
            ),
            (
                FeederError::SourcePredecessorMismatch(s()),
                Some("source_predecessor_mismatch"),
            ),
            (
                FeederError::ConflictingDuplicate(s()),
                Some("conflicting_duplicate"),
            ),
            (
                FeederError::UnverifiableDuplicate(s()),
                Some("unverifiable_duplicate"),
            ),
            (FeederError::SequenceExhausted, Some("sequence_exhausted")),
            (FeederError::PreconditionFailed(s()), None),
            (
                FeederError::InvalidLeaseDuration,
                Some("invalid_lease_duration"),
            ),
            (FeederError::MalformedJson, None),
            (FeederError::UnprocessableJson(s()), None),
            (FeederError::PayloadTooLarge, None),
            (
                FeederError::Domain(ErrorCode::SelfLoop, s()),
                Some("event_failed"),
            ),
            (FeederError::InvalidRequest(s()), Some("invalid_request")),
            (
                FeederError::BarrierPositionMismatch { expected: s() },
                Some("barrier_position_mismatch"),
            ),
            (
                FeederError::BarrierNotReached {
                    expected: 1,
                    received: 2,
                },
                Some("barrier_not_reached"),
            ),
            (
                FeederError::SupersededBarrier {
                    expected: 1,
                    received: 0,
                },
                Some("superseded_barrier"),
            ),
            (
                FeederError::TopologyLifecycleDisabled,
                Some("topology_lifecycle_disabled"),
            ),
        ];
        let mut labels = std::collections::BTreeSet::new();
        for (err, expected) in cases {
            let label = FeederRejection::of(&err).map(FeederRejection::label);
            assert_eq!(label, expected, "{err:?}");
            let is_domain = matches!(err, FeederError::Domain(..));
            let response = feeder_error(err);
            let bytes = axum::body::to_bytes(response.into_body(), 1 << 16)
                .await
                .unwrap();
            let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            if let Some(label) = label {
                let wire = if is_domain {
                    "event_failed"
                } else {
                    body["code"].as_str().unwrap()
                };
                assert_eq!(wire, label);
                labels.insert(label);
            }
        }
        let all: std::collections::BTreeSet<_> =
            FeederRejection::ALL.iter().map(|r| r.label()).collect();
        assert_eq!(labels, all);
    }

    #[tokio::test]
    async fn test_feeder_checks_and_batch_handling() {
        use axum::extract::State;
        let service = make_service(ServerMode::SourceManaged);

        // 1. Invalid UTF-8 in X-Knotrel-Instance-Id header
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-knotrel-instance-id",
            HeaderValue::from_bytes(b"\xff").unwrap(),
        );
        let resp = check_feeder_headers(&service, &Target::Default, &headers).unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // 2. Non-default graph_id
        let resp = check_graph_id(&Target::Default, "custom_graph").unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        assert!(check_graph_id(&Target::Default, "default").is_none());

        // 3. check_service_available
        assert!(check_service_available(&service, &Target::Default).is_none());
        service.mark_unavailable_for_test();
        let resp = check_service_available(&service, &Target::Default).unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

        // 4. Batch size bounds: empty and oversized
        let standalone_service = make_service(ServerMode::Standalone);
        let empty_batch = Batch { operations: vec![] };
        let resp = batch(
            State(standalone_service.clone()),
            None,
            HeaderMap::new(),
            Ok(SimdJson(empty_batch)),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);

        let mut ops = Vec::new();
        for _ in 0..crate::MAX_BATCH_OPERATIONS + 1 {
            ops.push(Operation::Connected {
                source: WireNode(1),
                target: WireNode(2),
            });
        }
        let oversized_batch = Batch { operations: ops };
        let resp = batch(
            State(standalone_service),
            None,
            HeaderMap::new(),
            Ok(SimdJson(oversized_batch)),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);

        let err_resp = error_response(
            StatusCode::BAD_REQUEST,
            ErrorCode::InvalidRequest,
            "bad".into(),
        );
        let resp = batch(
            State(make_service(ServerMode::Standalone)),
            None,
            HeaderMap::new(),
            Err(err_resp),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // 5. service_error mappings
        assert_eq!(
            service_error(ServiceError::Busy).status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            service_error(ServiceError::Unavailable).status(),
            StatusCode::SERVICE_UNAVAILABLE
        );

        // 6. Batch error path when service is unavailable
        let unavailable_service = make_service(ServerMode::Standalone);
        unavailable_service.mark_unavailable_for_test();
        let valid_batch = Batch {
            operations: vec![Operation::Connected {
                source: WireNode(1),
                target: WireNode(2),
            }],
        };
        let resp = batch(
            State(unavailable_service),
            None,
            HeaderMap::new(),
            Ok(SimdJson(valid_batch)),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

        // 7. SimdJson error propagation in feeder handlers
        let make_err = || {
            error_response(
                StatusCode::BAD_REQUEST,
                ErrorCode::InvalidRequest,
                "syntax error".into(),
            )
        };
        let headers = HeaderMap::new();

        let resp = feeder_session(headers.clone(), State(service.clone()), Err(make_err())).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let resp = feeder_heartbeat(headers.clone(), State(service.clone()), Err(make_err())).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let resp = feeder_events(headers.clone(), State(service.clone()), Err(make_err())).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let resp = feeder_gap(headers.clone(), State(service.clone()), Err(make_err())).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let resp = feeder_barrier(headers.clone(), State(service.clone()), Err(make_err())).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // 8. Graph ID and instance ID validation in feeder handlers
        let mut valid_headers = HeaderMap::new();
        valid_headers.insert(
            "x-knotrel-instance-id",
            HeaderValue::from_str(service.instance_id()).unwrap(),
        );

        let make_events = |graph: &str| FeederEventsRequest {
            instance_id: service.instance_id().to_string(),
            graph_id: graph.into(),
            generation: 1,
            source_id: "s".into(),
            source_epoch: "1".into(),
            feeder_session_id: "s1".into(),
            feeder_epoch: 1,
            events: vec![],
        };
        let resp = feeder_events(
            valid_headers.clone(),
            State(service.clone()),
            Ok(SimdJson(make_events("invalid"))),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let make_gap = |graph: &str| GapRequest {
            instance_id: service.instance_id().to_string(),
            graph_id: graph.into(),
            generation: 1,
            feeder_session_id: "s1".into(),
            feeder_epoch: 1,
            failed_delivery_sequence: 1,
            reason: None,
        };
        let resp = feeder_gap(
            valid_headers.clone(),
            State(service.clone()),
            Ok(SimdJson(make_gap("invalid"))),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let make_barrier = |graph: &str, inst: &str| crate::service::BarrierRequest {
            instance_id: inst.into(),
            graph_id: graph.into(),
            generation: 1,
            feeder_session_id: "s1".into(),
            feeder_epoch: 1,
            barrier_delivery_sequence: 1,
            barrier_source_position: Some("0".into()),
        };
        let resp = feeder_barrier(
            valid_headers.clone(),
            State(service.clone()),
            Ok(SimdJson(make_barrier("invalid", service.instance_id()))),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let resp = feeder_barrier(
            valid_headers.clone(),
            State(service.clone()),
            Ok(SimdJson(make_barrier("default", "wrong_inst"))),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);

        // 9. Unavailable service check in feeder handlers
        let unavail = make_service(ServerMode::SourceManaged);
        unavail.mark_unavailable_for_test();

        let mut unavail_headers = HeaderMap::new();
        unavail_headers.insert(
            "x-knotrel-instance-id",
            HeaderValue::from_str(unavail.instance_id()).unwrap(),
        );

        let mut unavail_import_hdrs = unavail_headers.clone();
        unavail_import_hdrs.insert(
            axum::http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        let resp = feeder_import(
            State(unavail.clone()),
            unavail_import_hdrs,
            axum::body::Body::from("{}"),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

        let mut unavail_events = make_events("default");
        unavail_events.instance_id = unavail.instance_id().to_string();
        let resp = feeder_events(
            unavail_headers.clone(),
            State(unavail.clone()),
            Ok(SimdJson(unavail_events)),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

        let mut unavail_gap = make_gap("default");
        unavail_gap.instance_id = unavail.instance_id().to_string();
        let resp = feeder_gap(
            unavail_headers.clone(),
            State(unavail.clone()),
            Ok(SimdJson(unavail_gap)),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

        let resp = feeder_barrier(
            unavail_headers,
            State(unavail.clone()),
            Ok(SimdJson(make_barrier("default", unavail.instance_id()))),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

        // 10. feeder_gap error propagation
        let gap_service = make_service(ServerMode::SourceManaged);
        let mut gap_headers = HeaderMap::new();
        gap_headers.insert(
            "x-knotrel-instance-id",
            HeaderValue::from_str(gap_service.instance_id()).unwrap(),
        );
        let mut gap_req = make_gap("default");
        gap_req.instance_id = gap_service.instance_id().to_string();
        let resp = feeder_gap(gap_headers, State(gap_service), Ok(SimdJson(gap_req))).await;
        assert_eq!(resp.status(), StatusCode::CONFLICT);

        // 11. feeder_import payload too large
        let small_limit_service = Service::with_config(
            knotrel_core::ConnectivityGraph::default(),
            2,
            Lifecycle::ready(),
            &crate::ServerConfig::default()
                .with_mode(ServerMode::SourceManaged)
                .with_max_import_body_bytes(10)
                .unwrap(),
        );
        let mut hdrs2 = HeaderMap::new();
        hdrs2.insert(
            "x-knotrel-instance-id",
            HeaderValue::from_str(small_limit_service.instance_id()).unwrap(),
        );
        hdrs2.insert(
            axum::http::header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        let resp = feeder_import(
            State(small_limit_service),
            hdrs2,
            axum::body::Body::from(vec![b'x'; 20]),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::PAYLOAD_TOO_LARGE);
    }
}
