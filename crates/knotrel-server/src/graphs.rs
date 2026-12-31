//! Graph resources (`/v1/graphs`, experimental, new in 1.3; #155, ADR 0015).
//!
//! Create, list, read, update and delete graphs owned by a tenant. The owning
//! tenant always comes from the authenticated principal
//! ([`crate::auth::graph_scope`]), never from the request. Lookups happen
//! only in that tenant's scope, so another tenant's graph, a graph being
//! deleted, an unknown and a malformed identifier all answer the same 404.
//!
//! The routes manage graph records only; reading and changing graph content
//! goes through the per-graph data routes ([`crate::graph_data`]).
//!
//! Without a data directory, records live in memory, like graphs, and are
//! lost on restart. With one (`KNOTREL_DATA_DIR`, ADR 0022), the records of
//! `source_managed` graphs are catalogued: creation, record updates and
//! deletion are durable before their response, through the catalog's
//! transaction, and the creation `Idempotency-Key` is stored with the record
//! (24 hours, at most 256 per tenant). `standalone` graphs stay in memory.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::{
    Extension, Json,
    extract::{Path, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use knotrel_core::EngineConfig;
use knotrel_runtime::{
    AdmissionLimits, Authority, CataloguedGraph, CreateError, CreationKey, DeleteError,
    DrainOutcome, GraphEntry, GraphId, GraphKind, GraphRecord, GraphStatus, Persistence,
    RecordError, RecordPatch, Residency, ResidencyState, TenantId, UpdateError,
};
use knotrel_storage::StoreError;
use knotrel_storage::catalog::CreationDecision;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};

use crate::api::{ErrorCode, SimdJson, error_response};
use crate::auth::{Action, Grant, ScopeError, graph_scope};
use crate::graph::ServiceGraph;
use crate::persistence::Persistence as DataDir;
use crate::replication::setting::{NEEDS_LAYOUT_2, Refused, Setting, View};
use crate::service::{GraphState, Service};
use crate::{ServerConfig, ServerMode};

/// Default page size of `GET /v1/graphs`.
const DEFAULT_LIMIT: usize = 50;
/// Largest page size of `GET /v1/graphs`.
const MAX_LIMIT: usize = 100;
/// Idempotency keys kept per tenant.
const IDEMPOTENCY_KEYS_PER_TENANT: usize = 256;
/// How long an idempotency key is kept.
const IDEMPOTENCY_RETENTION: Duration = Duration::from_secs(24 * 60 * 60);
/// Longest accepted `Idempotency-Key`, in bytes.
const MAX_IDEMPOTENCY_KEY_BYTES: usize = 64;
const IDEMPOTENCY_KEY: &str = "idempotency-key";
pub(crate) const NOT_FOUND_MESSAGE: &str = "graph not found";

/// Settings and state shared by the graph resource handlers.
pub(crate) struct Graphs {
    pub(crate) config: ServerConfig,
    pub(crate) limits: AdmissionLimits,
    /// How long `DELETE` waits for admitted work before answering 202.
    delete_wait: Duration,
    idempotency: Mutex<Idempotency>,
    /// The data directory, if configured: catalogued graphs go through it.
    pub(crate) data_dir: Option<Arc<DataDir>>,
}

/// The admission lanes of every created graph: as the default graph's.
pub(crate) fn admission_limits(config: &ServerConfig) -> AdmissionLimits {
    // `ServerConfig` validates them.
    AdmissionLimits::new(
        config.max_pending_jobs(),
        config.feeder_reserved_jobs(),
        crate::service::FEEDER_CONTROL_PERMITS,
    )
    .and_then(|limits| limits.with_max_concurrent_queries(config.max_concurrent_queries()))
    .expect("ServerConfig validates the admission limits")
}

impl Graphs {
    pub(crate) fn new(config: &ServerConfig) -> Self {
        Self {
            config: config.clone(),
            limits: admission_limits(config),
            data_dir: config.persistence().cloned(),
            // Leave the request timeout room to answer.
            delete_wait: (config.request_timeout() / 2)
                .min(knotrel_runtime::RuntimeConfig::DEFAULT_DELETION_DRAIN_DEADLINE),
            idempotency: Mutex::new(Idempotency::default()),
        }
    }

    /// The server's time limit for one request.
    pub(crate) fn request_timeout(&self) -> std::time::Duration {
        self.config.request_timeout()
    }
}

/// Recently used idempotency keys of successful creations, per tenant, in
/// insertion order. Bounded: at most [`IDEMPOTENCY_KEYS_PER_TENANT`] keys per
/// tenant (oldest evicted first) for at most [`IDEMPOTENCY_RETENTION`], and
/// tenants without keys are dropped. Lookups scan one tenant's keys: O(256).
#[derive(Default)]
struct Idempotency {
    tenants: HashMap<TenantId, VecDeque<Remembered>>,
}

struct Remembered {
    key: String,
    request: CreateBody,
    graph: GraphId,
    at: Instant,
}

impl Idempotency {
    fn prune(&mut self, now: Instant) {
        self.tenants.retain(|_, keys| {
            while keys
                .front()
                .is_some_and(|entry| now.duration_since(entry.at) > IDEMPOTENCY_RETENTION)
            {
                keys.pop_front();
            }
            !keys.is_empty()
        });
    }

    fn find(&self, tenant: &TenantId, key: &str) -> Option<&Remembered> {
        self.tenants
            .get(tenant)?
            .iter()
            .find(|entry| entry.key == key)
    }

    fn remember(&mut self, tenant: TenantId, entry: Remembered) {
        let keys = self.tenants.entry(tenant).or_default();
        if keys.len() == IDEMPOTENCY_KEYS_PER_TENANT {
            keys.pop_front();
        }
        keys.push_back(entry);
    }
}

/// `POST /v1/graphs` body. Every field is optional; unknown fields are refused.
///
/// Only a JSON object is accepted. Every member is optional, so serde's
/// derived visitor would also read a JSON array (`[]`, `[null]`) as a tuple of
/// members; the `Deserialize` impl below asks for a map instead (#267).
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields, remote = "Self")]
pub(crate) struct CreateBody {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    environment: Option<String>,
    #[serde(default)]
    metadata: BTreeMap<String, String>,
    #[serde(default)]
    engine: Option<String>,
    #[serde(default)]
    mode: Option<String>,
    #[serde(default)]
    persistence: Option<String>,
    #[serde(default)]
    residency: Option<String>,
    /// As in `PATCH /v1/graphs/{graph_id}`; `null` is the same as absent.
    #[serde(default)]
    replication: Option<serde_json::Value>,
}

impl<'de> Deserialize<'de> for CreateBody {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Object;
        impl<'de> serde::de::Visitor<'de> for Object {
            type Value = CreateBody;
            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                map: A,
            ) -> Result<CreateBody, A::Error> {
                CreateBody::deserialize(serde::de::value::MapAccessDeserializer::new(map))
            }
        }
        deserializer.deserialize_map(Object)
    }
}

/// Query parameters of the graph resource routes.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ScopeQuery {
    pub(crate) tenant: Option<String>,
}

/// Query parameters of `GET /v1/graphs`.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ListQuery {
    tenant: Option<String>,
    limit: Option<String>,
    after: Option<String>,
}

/// The wire form of a graph resource.
#[derive(Serialize)]
pub(crate) struct GraphResource {
    id: String,
    object: &'static str,
    tenant: Option<String>,
    created_at: String,
    revision: String,
    engine: Option<String>,
    mode: Option<String>,
    authority: &'static str,
    persistence: String,
    status: &'static str,
    name: Option<String>,
    description: Option<String>,
    environment: Option<String>,
    metadata: BTreeMap<String, String>,
    residency: &'static str,
    residency_state: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    accounted_bytes: Option<String>,
    /// Only for a replicated graph.
    #[serde(skip_serializing_if = "Option::is_none")]
    replication: Option<View>,
}

/// Where a graph's state is (ADR 0020): its residency, its residency state
/// and, with a memory budget, its accounted bytes.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Residence {
    residency: &'static str,
    state: &'static str,
    accounted_bytes: Option<u64>,
}

impl Residence {
    /// A graph's residence, read lock-free.
    pub(crate) fn of(handle: &knotrel_runtime::GraphHandle<GraphState>) -> Self {
        Self {
            residency: match handle.residency() {
                Residency::Bounded => "bounded",
                _ => "resident",
            },
            state: match handle.residency_state() {
                ResidencyState::Unloading => "unloading",
                ResidencyState::Unloaded => "unloaded",
                ResidencyState::Loading => "loading",
                _ => "resident",
            },
            accounted_bytes: handle.accounted_bytes(),
        }
    }

    /// A graph listed but deleted since: reported as resident.
    const GONE: Self = Self {
        residency: "resident",
        state: "resident",
        accounted_bytes: None,
    };

    /// A graph of another node, from its catalog record: its residency,
    /// with the residency state reported as `resident` and no accounted
    /// bytes (only the owner knows its memory).
    fn remote(bounded: bool) -> Self {
        Self {
            residency: if bounded { "bounded" } else { "resident" },
            state: "resident",
            accounted_bytes: None,
        }
    }
}

impl GraphResource {
    pub(crate) fn new(
        id: &GraphId,
        tenant: &TenantId,
        status: GraphStatus,
        record: GraphRecord,
        residence: Residence,
    ) -> Self {
        Self {
            id: id.as_str().to_owned(),
            object: "graph",
            tenant: tenant.name().map(str::to_owned),
            created_at: rfc3339(record.created_at()),
            revision: record.revision().to_string(),
            engine: record.engine().map(str::to_owned),
            authority: match record.mode() {
                Some("source_managed") => Authority::External.as_str(),
                Some(crate::durable::MODE) => Authority::Knotrel.as_str(),
                _ => Authority::Direct.as_str(),
            },
            persistence: record.persistence().unwrap_or("none").to_owned(),
            mode: record.mode().map(str::to_owned),
            status: status_name(status),
            name: record.name().map(str::to_owned),
            description: record.description().map(str::to_owned),
            environment: record.environment().map(str::to_owned),
            metadata: record.metadata().clone(),
            residency: residence.residency,
            residency_state: residence.state,
            accounted_bytes: residence.accounted_bytes.map(|bytes| bytes.to_string()),
            replication: None,
        }
    }

    /// The resource of a graph whose catalog entry is `entry`.
    fn replicated_as(self, entry: &knotrel_cluster::CatalogEntry) -> Self {
        let set = entry.replica_set.as_ref();
        Self {
            replication: set.map(View::of),
            ..self
        }
    }
}

#[derive(Serialize)]
struct GraphList {
    graphs: Vec<GraphResource>,
    next_after: Option<String>,
}

fn status_name(status: GraphStatus) -> &'static str {
    match status {
        GraphStatus::Loading => "loading",
        GraphStatus::Active => "active",
        GraphStatus::Failed => "failed",
        _ => "deleting",
    }
}

/// Formats seconds since the Unix epoch as RFC 3339 UTC (`YYYY-MM-DDThh:mm:ssZ`).
///
/// Converts the day count to a civil date with Howard Hinnant's
/// `civil_from_days` algorithm (proleptic Gregorian calendar; "chrono-Compatible
/// Low-Level Date Algorithms", <https://howardhinnant.github.io/date_algorithms.html>).
/// O(1). Valid for every `u64` up to year 9999's end; later instants are clamped
/// to `9999-12-31T23:59:59Z` so the output always has four year digits.
pub(crate) fn rfc3339(seconds: u64) -> String {
    const MAX: u64 = 253_402_300_799; // 9999-12-31T23:59:59Z
    let seconds = seconds.min(MAX);
    let days = seconds / 86_400;
    let rem = seconds % 86_400;
    // civil_from_days with z = days since 1970-01-01, shifted to start eras on 0000-03-01.
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z - era * 146_097; // [0, 146096]
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365; // [0, 399]
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100); // [0, 365]
    let mp = (5 * doy + 2) / 153; // [0, 11]
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + u64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

pub(crate) fn not_found() -> Response {
    error_response(
        StatusCode::NOT_FOUND,
        ErrorCode::GraphNotFound,
        NOT_FOUND_MESSAGE.into(),
    )
}

pub(crate) fn invalid(message: impl Into<String>) -> Response {
    error_response(
        StatusCode::UNPROCESSABLE_ENTITY,
        ErrorCode::InvalidRequest,
        message.into(),
    )
}

fn record_error(error: RecordError) -> Response {
    invalid(error.to_string())
}

pub(crate) fn scope_error(error: ScopeError) -> Response {
    match error {
        ScopeError::InvalidSelection(message) => invalid(message),
        ScopeError::Forbidden => crate::auth::forbidden_response(),
    }
}

fn precondition_failed() -> Response {
    error_response(
        StatusCode::PRECONDITION_FAILED,
        ErrorCode::PreconditionFailed,
        "If-Match does not match the graph's current revision".into(),
    )
}

/// Parses a graph identifier from the path. Anything malformed is simply not
/// found: identifiers are opaque.
pub(crate) fn graph_id(text: &str) -> Option<GraphId> {
    GraphId::parse(text).ok().filter(|id| !id.is_default())
}

/// The strong entity tag of a record revision.
pub(crate) fn etag(revision: u64) -> HeaderValue {
    HeaderValue::from_str(&format!("\"{revision}\"")).expect("digits and quotes are a valid header")
}

/// The revision an `If-Match` header requires.
enum Precondition {
    /// No `If-Match`: unconditional.
    None,
    /// `If-Match: *`: the graph must exist (it does once found).
    Any,
    /// One or more strong tags; matches if any equals the revision.
    Revisions(Vec<u64>),
    /// Only tags that can never match (weak or malformed).
    Never,
}

impl Precondition {
    fn parse(headers: &HeaderMap) -> Self {
        let mut values = headers.get_all(header::IF_MATCH).iter().peekable();
        if values.peek().is_none() {
            return Self::None;
        }
        let mut revisions = Vec::new();
        for value in values {
            let Ok(text) = value.to_str() else { continue };
            for tag in text.split(',').map(str::trim) {
                if tag == "*" {
                    return Self::Any;
                }
                // Strong comparison (RFC 9110 §13.1.1): weak tags never match.
                if let Some(digits) = tag.strip_prefix('"').and_then(|t| t.strip_suffix('"'))
                    && !digits.is_empty()
                    && digits.bytes().all(|b| b.is_ascii_digit())
                    && let Ok(revision) = digits.parse()
                {
                    revisions.push(revision);
                }
            }
        }
        if revisions.is_empty() {
            Self::Never
        } else {
            Self::Revisions(revisions)
        }
    }

    /// The single revision to compare atomically, `Ok(None)` when any
    /// revision passes, or `Err` when none can.
    fn expected(&self, current: u64) -> Result<Option<u64>, ()> {
        match self {
            Self::None | Self::Any => Ok(None),
            Self::Never => Err(()),
            // Several tags: the one equal to the current revision, if any.
            Self::Revisions(revisions) => revisions
                .iter()
                .find(|revision| **revision == current)
                .map(|revision| Some(*revision))
                .ok_or(()),
        }
    }
}

fn resource_response(
    status: StatusCode,
    id: &GraphId,
    tenant: &TenantId,
    graph_status: GraphStatus,
    record: GraphRecord,
    residence: Residence,
) -> Response {
    let revision = record.revision();
    let resource = GraphResource::new(id, tenant, graph_status, record, residence);
    with_etag(status, revision, resource)
}

/// The response with `resource`, whose record is at `revision`.
fn with_etag(status: StatusCode, revision: u64, resource: GraphResource) -> Response {
    let mut response = (status, Json(resource)).into_response();
    let headers = response.headers_mut();
    headers.insert(header::ETAG, etag(revision));
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// Why a creation request names no valid kind of graph.
enum KindRefusal {
    /// 422 `invalid_request`.
    Invalid(&'static str),
    /// 409 `persistence_unavailable`: persistence `snapshot` or `wal`
    /// (named here) without a data directory.
    Unavailable(&'static str),
}

impl KindRefusal {
    fn response(self) -> Response {
        match self {
            Self::Invalid(message) => invalid(message),
            Self::Unavailable(persistence) => error_response(
                StatusCode::CONFLICT,
                ErrorCode::PersistenceUnavailable,
                format!("persistence {persistence} needs a data directory (KNOTREL_DATA_DIR)"),
            ),
        }
    }
}

/// The mode of a new graph, as requested: the server's two modes, or
/// `durable` (authority `knotrel`, persistence `wal`, ADR 0019 decision 1),
/// which only a created graph can have.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CreationMode {
    Server(ServerMode),
    Durable,
}

impl CreationMode {
    /// The mode token recorded at creation.
    fn as_str(self) -> &'static str {
        match self {
            Self::Server(mode) => mode.as_str(),
            Self::Durable => crate::durable::MODE,
        }
    }
}

/// The engine, mode and kind of a new graph, from the request or the server
/// defaults. A `source_managed` graph defaults to persistence `snapshot`
/// with a data directory and `none` without (ADR 0022 decision 3); a
/// `durable` graph has persistence `wal` and needs a data directory.
fn resolve_kind(
    config: &ServerConfig,
    body: &CreateBody,
) -> Result<(EngineConfig, CreationMode, GraphKind), KindRefusal> {
    let (engine, mode) = resolve_engine_and_mode(config, body).map_err(KindRefusal::Invalid)?;
    let data_dir = config.persistence().is_some();
    let persistence = match (mode, body.persistence.as_deref()) {
        (CreationMode::Durable, None | Some("wal")) if data_dir => Persistence::Wal,
        (CreationMode::Durable, None | Some("wal")) => return Err(KindRefusal::Unavailable("wal")),
        (CreationMode::Durable, Some(_)) => {
            return Err(KindRefusal::Invalid("a durable graph has persistence wal"));
        }
        (CreationMode::Server(ServerMode::Standalone), None | Some("none")) => Persistence::None,
        (CreationMode::Server(ServerMode::Standalone), Some(_)) => {
            return Err(KindRefusal::Invalid(
                "a standalone graph has persistence none",
            ));
        }
        (CreationMode::Server(ServerMode::SourceManaged), None) if data_dir => {
            Persistence::Snapshot
        }
        (CreationMode::Server(ServerMode::SourceManaged), None | Some("none")) => Persistence::None,
        (CreationMode::Server(ServerMode::SourceManaged), Some("snapshot")) if data_dir => {
            Persistence::Snapshot
        }
        (CreationMode::Server(ServerMode::SourceManaged), Some("snapshot")) => {
            return Err(KindRefusal::Unavailable("snapshot"));
        }
        (CreationMode::Server(ServerMode::SourceManaged), Some(_)) => {
            return Err(KindRefusal::Invalid(
                "a source_managed graph has persistence none or snapshot",
            ));
        }
    };
    let authority = match mode {
        CreationMode::Server(ServerMode::Standalone) => Authority::Direct,
        CreationMode::Server(ServerMode::SourceManaged) => Authority::External,
        CreationMode::Durable => Authority::Knotrel,
    };
    let kind = GraphKind::new(authority, persistence).expect("valid pairs only");
    Ok((engine, mode, kind))
}

/// The residency of a new graph of `kind` (ADR 0020 decision 3): `resident`
/// unless the request asks for `bounded`, which only a graph that a load can
/// rebuild may have (`knotrel/wal`, or `external/snapshot`).
fn resolve_residency(body: &CreateBody, kind: GraphKind) -> Result<Residency, &'static str> {
    match body.residency.as_deref() {
        None | Some("resident") => Ok(Residency::Resident),
        Some("bounded")
            if matches!(kind.persistence(), Persistence::Wal | Persistence::Snapshot) =>
        {
            Ok(Residency::Bounded)
        }
        Some("bounded") => Err(
            "residency bounded needs a durable graph or a source_managed graph with persistence \
             snapshot",
        ),
        Some(_) => Err("residency must be resident or bounded"),
    }
}

/// The engine and mode of a new graph, from the request or the server
/// defaults.
fn resolve_engine_and_mode(
    config: &ServerConfig,
    body: &CreateBody,
) -> Result<(EngineConfig, CreationMode), &'static str> {
    let engine = match body.engine.as_deref() {
        None => config.engine(),
        Some("compact-bfs") => EngineConfig::CompactBfs,
        Some("ett") => EngineConfig::EulerTour,
        Some("hdt") => EngineConfig::Hdt,
        Some("cluster-forest") => EngineConfig::ClusterForest,
        Some(_) => {
            return Err("engine must be compact-bfs, ett, hdt or cluster-forest");
        }
    };
    if config.topology_lifecycle() && !knotrel_core::LifecycleGraph::supports_engine(engine) {
        return Err(
            "this server enables topology lifecycle, which requires engine compact-bfs or cluster-forest",
        );
    }
    let mode = match body.mode.as_deref() {
        None => CreationMode::Server(config.mode()),
        Some("standalone") => CreationMode::Server(ServerMode::Standalone),
        Some("source_managed") => CreationMode::Server(ServerMode::SourceManaged),
        Some("durable") => CreationMode::Durable,
        Some(_) => return Err("mode must be standalone, source_managed or durable"),
    };
    Ok((engine, mode))
}

fn creation_patch(body: &CreateBody) -> RecordPatch {
    RecordPatch {
        name: body.name.clone().map(Some),
        description: body.description.clone().map(Some),
        environment: body.environment.clone().map(Some),
        metadata: body
            .metadata
            .iter()
            .map(|(key, value)| (key.clone(), Some(value.clone())))
            .collect(),
        ..RecordPatch::default()
    }
}

/// The request digest of a creation, stored with its catalog entry: SHA-256
/// of a canonical encoding of the body (every member, length-prefixed, in a
/// fixed order, metadata in key order). Two bodies have the same digest
/// exactly when they are equal (up to SHA-256 collisions).
fn creation_digest(body: &CreateBody, replication: Option<Setting>) -> [u8; 32] {
    fn field(out: &mut Vec<u8>, value: Option<&str>) {
        match value {
            None => out.push(0),
            Some(text) => {
                out.push(1);
                out.extend_from_slice(&(text.len() as u64).to_le_bytes());
                out.extend_from_slice(text.as_bytes());
            }
        }
    }
    let mut out = b"knotrel.create.v1".to_vec();
    for value in [
        &body.name,
        &body.description,
        &body.environment,
        &body.engine,
        &body.mode,
        &body.persistence,
    ] {
        field(&mut out, value.as_deref());
    }
    out.extend_from_slice(&(body.metadata.len() as u64).to_le_bytes());
    for (key, value) in &body.metadata {
        field(&mut out, Some(key));
        field(&mut out, Some(value));
    }
    // Added in 1.4 after the other members, and only when present, so the
    // digest of a body without it is unchanged.
    if let Some(residency) = &body.residency {
        field(&mut out, Some("residency"));
        field(&mut out, Some(residency));
    }
    // Added in 1.9 in the same way.
    if let Some(Setting { replicas, ack }) = replication {
        let min_in_sync = match ack {
            knotrel_cluster::ReplicaAck::InSync { min_in_sync } => min_in_sync,
            knotrel_cluster::ReplicaAck::Leader => 0,
        };
        field(&mut out, Some("replication"));
        field(&mut out, Some(&format!("{replicas} {min_in_sync}")));
    }
    knotrel_storage::sha256(&out)
}

pub(crate) fn idempotency_key(headers: &HeaderMap) -> Result<Option<String>, &'static str> {
    let mut values = headers.get_all(IDEMPOTENCY_KEY).iter();
    let Some(value) = values.next() else {
        return Ok(None);
    };
    let bytes = value.as_bytes();
    let valid = values.next().is_none()
        && !bytes.is_empty()
        && bytes.len() <= MAX_IDEMPOTENCY_KEY_BYTES
        && bytes.iter().all(|b| (b' '..=b'~').contains(b));
    if valid {
        Ok(Some(String::from_utf8_lossy(bytes).into_owned()))
    } else {
        Err("Idempotency-Key must be one header of 1 to 64 printable ASCII bytes")
    }
}

/// `POST /v1/graphs`: creates an empty graph owned by the caller's tenant.
pub(crate) async fn create(
    State(service): State<Service>,
    Extension(graphs): Extension<Arc<Graphs>>,
    grant: Option<Extension<Grant>>,
    query: Result<Query<ScopeQuery>, axum::extract::rejection::QueryRejection>,
    headers: HeaderMap,
    body: Result<SimdJson<CreateBody>, Response>,
) -> Response {
    let Ok(Query(query)) = query else {
        return invalid("the only query parameter is tenant, at most once");
    };
    let tenant = match graph_scope(
        grant.as_deref(),
        query.tenant.as_deref(),
        Action::GraphAdmin,
    ) {
        Ok(tenant) => tenant,
        Err(error) => return scope_error(error),
    };
    let SimdJson(body) = match body {
        Ok(body) => body,
        Err(response) => return response,
    };
    let key = match idempotency_key(&headers) {
        Ok(key) => key,
        Err(message) => return invalid(message),
    };
    let (engine, mode, kind) = match resolve_kind(&graphs.config, &body) {
        Ok(kind) => kind,
        Err(refusal) => return refusal.response(),
    };
    let residency = match resolve_residency(&body, kind) {
        Ok(residency) => residency,
        Err(message) => return invalid(message),
    };
    let record = match GraphRecord::new(unix_now())
        .with_engine(engine.as_str())
        .and_then(|record| record.with_mode(mode.as_str()))
        .and_then(|record| record.with_persistence(kind.persistence().as_str()))
        .and_then(|record| record.with_patch(&creation_patch(&body)))
    {
        Ok(record) => record,
        Err(error) => return record_error(error),
    };
    // Without replicas the member asks for nothing.
    let replication = match body.replication.as_ref() {
        Some(asked) => match Setting::merged(None, asked) {
            Ok(setting) => Some(setting).filter(|setting| setting.replicas > 0),
            Err(message) => return invalid(message),
        },
        None => None,
    };
    if let Some(cluster) = service.cluster().cloned() {
        let request = PersistedCreation {
            tenant,
            key,
            digest: creation_digest(&body, replication),
            engine,
            kind,
            residency,
            record,
            replication,
        };
        return create_in_cluster(service, graphs, cluster, request).await;
    }
    if replication.is_some() {
        return no_cluster_to_replicate("created");
    }
    if kind.is_catalogued()
        && let Some(data_dir) = graphs.data_dir.clone()
    {
        let request = PersistedCreation {
            tenant,
            key,
            digest: creation_digest(&body, replication),
            engine,
            kind,
            residency,
            record,
            replication,
        };
        let graphs = Arc::clone(&graphs);
        return joined(
            tokio::task::spawn_blocking(move || {
                create_persisted(&service, &graphs, &data_dir, request)
            })
            .await,
        );
    }

    // Held across creation so two requests with one key create one graph.
    // Creating an empty graph is short and does not wait for any job.
    let mut idempotency = graphs.idempotency.lock();
    if let Some(key) = &key {
        idempotency.prune(Instant::now());
        if let Some(remembered) = idempotency.find(&tenant, key) {
            if remembered.request != body {
                return key_reused();
            }
            return match service.runtime().get(&tenant, &remembered.graph) {
                Ok(handle) => created(
                    &handle.record(),
                    handle.id(),
                    &tenant,
                    handle.status(),
                    Residence::of(&handle),
                ),
                Err(_) => not_found(),
            };
        }
    }
    // Reserved before anything changes; given back once the graph's own
    // bytes are accounted (ADR 0020 decisions 5 and 7).
    let _reservation = match crate::residency::reserve(
        &service,
        &tenant,
        None,
        crate::residency::creation_bytes(&graphs.config, engine),
    ) {
        Ok(reservation) => reservation,
        Err(refusal) => return refusal.response(),
    };
    let state = GraphState::new(
        ServiceGraph::empty(
            engine,
            graphs.config.graph_limits(),
            graphs.config.topology_lifecycle(),
            graphs.config.inspection(),
        ),
        graphs.config.dedup_window_size(),
    );
    let handle = match service
        .runtime()
        .create_with_record(&tenant, graphs.limits, record, state)
    {
        Ok(handle) => handle,
        Err(error) => return creation_failure(error),
    };
    // Before the identifier leaves this handler (idempotent replay or
    // response), so every response of the graph carries it.
    let _ = handle.write_now(|state| state.set_graph_id(handle.id().as_str()));
    if let Some(key) = key {
        idempotency.remember(
            tenant.clone(),
            Remembered {
                key,
                request: body,
                graph: handle.id().clone(),
                at: Instant::now(),
            },
        );
    }
    drop(idempotency);
    let record = handle.record();
    tracing::info!(
        event = "graph_created",
        graph_id = handle.id().as_str(),
        revision = record.revision(),
        "graph resource changed"
    );
    created(
        &record,
        handle.id(),
        &tenant,
        handle.status(),
        Residence::of(&handle),
    )
}

/// How many owners a creation tries before it falls back to this node: an
/// owner whose room changed since it advertised it refuses the reservation,
/// and the next placement passes it over.
const PLACEMENT_ATTEMPTS: usize = 3;

/// Creates a graph in cluster mode ([ADR 0030]). A persisted graph goes
/// where [`ClusterNode::placement`] chooses: this node when it has room,
/// else the registered node with the most room. A graph with persistence
/// `none` is always created here.
///
/// The catalog entry is created first, naming the owner, with the creation
/// key and a capacity reservation on the owner in the same transaction.
/// Then the owner claims the graph at epoch 1, creates it locally
/// (publishing a persisted graph in its local catalog without a key: the
/// control plane holds the key) and activates the entry. The 201 follows
/// the activation; on another node, it is served from the catalog.
///
/// A retry with the same key is answered from the control plane, once a
/// creation still `loading` is confirmed: 201 on the node that owns the
/// graph, 421 with the owner hint elsewhere, 404 if it was deleted. A
/// failure after the entry was created, or an owner that does not confirm
/// within the wait, answers 503 `unavailable`; a retry with the same key
/// then completes or reports the graph.
///
/// [ADR 0030]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0030-graph-creation-in-cluster-mode.md
/// [`ClusterNode::placement`]: crate::cluster::ClusterNode::placement
async fn create_in_cluster(
    service: Service,
    graphs: Arc<Graphs>,
    cluster: crate::cluster::ClusterNode,
    request: PersistedCreation,
) -> Response {
    // Checked before anything changes: without a lease the claim would fail
    // after the catalog entry was created.
    if !cluster.has_valid_lease() {
        return crate::cluster::owner_unavailable();
    }
    placed_creation(service, graphs, cluster, request)
        .await
        .unwrap_or_else(creation_failure)
}

/// The answer to a creation in cluster mode, placed by
/// [`ClusterNode::placement`] (see [`create_in_cluster`]).
///
/// # Errors
///
/// [`CreateError::Id`] when no identifier could be generated for a graph
/// placed on another node.
///
/// [`ClusterNode::placement`]: crate::cluster::ClusterNode::placement
async fn placed_creation(
    service: Service,
    graphs: Arc<Graphs>,
    cluster: crate::cluster::ClusterNode,
    request: PersistedCreation,
) -> Result<Response, CreateError> {
    use crate::cluster::placement::{Choice, Owner};
    use crate::cluster::telemetry::{Placed, Placing};

    let bytes = crate::residency::creation_bytes(&graphs.config, request.engine);
    let replicas = match request.replication {
        Some(setting) => {
            match crate::replication::setting::at_creation(
                &cluster,
                &request.record,
                bytes,
                setting,
            )
            .await
            {
                Ok(set) => Some(set),
                Err(refused) => {
                    return not_replicated(&service, &graphs, &cluster, &request, refused).await;
                }
            }
        }
        None => None,
    };
    // On control-plane layout 2 a node writes only its own keys, so it
    // cannot write an entry naming another owner (ADR 0037 decision 2): it
    // creates every graph on itself, and the operator balances with moves.
    // A graph with replicas needs layout 2, which its transaction checks.
    let count = |placed| cluster.telemetry().placement(Placing::Create, placed);
    if request.kind.is_catalogued() && (cluster.layout2() || replicas.is_some()) {
        let room = cluster.capacity().room();
        count(if room.fits(1, bytes) {
            Placed::Local
        } else {
            Placed::NoRoom
        });
    } else if request.kind.is_catalogued() {
        let mut placed = Placed::Fallback;
        let scope = crate::cluster::cluster_tenant(&request.tenant);
        let mut full = Vec::new();
        for _ in 0..PLACEMENT_ATTEMPTS {
            let owner = match cluster.placement(&scope, &full, bytes).await {
                Ok(Choice::Here) => {
                    placed = Placed::Local;
                    break;
                }
                Ok(Choice::NoRoom { tenant_quota }) => {
                    placed = Placed::no_room(tenant_quota);
                    break;
                }
                Ok(Choice::On {
                    node,
                    registration,
                    room,
                }) => Owner {
                    node,
                    registration,
                    room,
                },
                Err(error) => {
                    count(Placed::Error);
                    return Ok(placement_failure(&error));
                }
            };
            let node = owner.node.clone();
            match create_elsewhere(&service, &graphs, &cluster, &request, owner, bytes).await? {
                Some(response) => {
                    count(Placed::Remote);
                    return Ok(response);
                }
                None => full.push(node),
            }
        }
        count(placed);
    }
    Ok(create_here(service, graphs, cluster, request, bytes, replicas).await)
}

/// The answer to a creation whose graph cannot have its replicas: the graph
/// that its key created earlier, if any, else why it was refused.
///
/// # Errors
///
/// [`CreateError::Id`] when no identifier could be generated.
async fn not_replicated(
    service: &Service,
    graphs: &Graphs,
    cluster: &crate::cluster::ClusterNode,
    request: &PersistedCreation,
    refused: Refused,
) -> Result<Response, CreateError> {
    use knotrel_cluster::CreateOutcome;

    if let Some(creation) = creation_request(request) {
        let id = GraphId::generate().map_err(CreateError::Id)?;
        let scope = crate::cluster::cluster_tenant(&request.tenant);
        let graph = crate::cluster::cluster_graph(&id);
        match cluster
            .earlier_creation(scope.clone(), graph, creation)
            .await
        {
            Ok(Some(CreateOutcome::Deleted { .. })) => return Ok(not_found()),
            Ok(Some(CreateOutcome::Created(entry) | CreateOutcome::Replay(entry))) => {
                let wait = confirmation_wait(graphs);
                let tenant = &request.tenant;
                return Ok(replayed(service, cluster, tenant, &scope, &entry, wait).await);
            }
            Ok(None) => {}
            Err(error) => return Ok(placement_failure(&error)),
        }
    }
    Ok(replication_refused(&refused, "created").unwrap_or_else(|| {
        tracing::warn!(?refused, "a graph with replicas was not created");
        crate::cluster::owner_unavailable()
    }))
}

/// The creation key of `request`, if it has one. An Idempotency-Key (1 to
/// 64 printable bytes) is a valid creation key.
fn creation_request(request: &PersistedCreation) -> Option<knotrel_cluster::CreationRequest> {
    catalog_creation(request.key.as_deref(), &request.digest)
}

/// The cluster catalog's creation key of a request with `key` and `digest`.
fn catalog_creation(
    key: Option<&str>,
    digest: &[u8; 32],
) -> Option<knotrel_cluster::CreationRequest> {
    key.map(|key| knotrel_cluster::CreationRequest {
        key: knotrel_cluster::CreationKey::new(key)
            .expect("Idempotency-Key is a valid creation key"),
        digest: knotrel_cluster::RequestDigest::new(digest.to_vec())
            .expect("a SHA-256 digest is a valid request digest"),
    })
}

/// How long a creation waits for its owner's confirmation: most of the
/// request timeout, so the answer leaves before the timeout's 503.
fn confirmation_wait(graphs: &Graphs) -> std::time::Duration {
    graphs.config.request_timeout().mul_f64(0.8)
}

/// Creates `request`'s graph on `owner`, another node: writes the entry
/// naming it, then waits for its confirmation. `None` when the owner has no
/// room for the reservation (nothing was written): the caller places the
/// graph again.
///
/// # Errors
///
/// [`CreateError::Id`] when no identifier could be generated; nothing was
/// written.
async fn create_elsewhere(
    service: &Service,
    graphs: &Graphs,
    cluster: &crate::cluster::ClusterNode,
    request: &PersistedCreation,
    owner: crate::cluster::placement::Owner,
    bytes: u64,
) -> Result<Option<Response>, CreateError> {
    use crate::cluster::placement::Confirmation;
    use knotrel_cluster::{Conflict, ControlPlaneError, CreateOutcome};

    let id = GraphId::generate().map_err(CreateError::Id)?;
    let graph = crate::cluster::cluster_graph(&id);
    let scope = crate::cluster::cluster_tenant(&request.tenant);
    let record = crate::cluster::encode_record(&request.record, request.residency);
    let placed = cluster
        .place(
            scope.clone(),
            graph.clone(),
            record,
            creation_request(request),
            bytes,
            crate::cluster::placement::Site::Node(owner),
        )
        .await;
    if let Err(error) = &placed {
        cluster.telemetry().reservation_refused(error);
    }
    let wait = confirmation_wait(graphs);
    Ok(Some(match placed {
        Ok(CreateOutcome::Created(_)) => match cluster.confirmation(&graph, wait).await {
            Confirmation::Active(entry) => {
                tracing::info!(
                    event = "graph_created",
                    graph_id = id.as_str(),
                    owner = entry.value.owner.as_str(),
                    "graph resource changed"
                );
                let mut response =
                    catalog_resource(service, &request.tenant, &entry, StatusCode::CREATED);
                response.headers_mut().insert(
                    header::LOCATION,
                    HeaderValue::from_str(&format!("/v1/graphs/{}", id.as_str()))
                        .expect("graph identifiers are valid header text"),
                );
                response
            }
            Confirmation::Abandoned => {
                tracing::error!(
                    graph_id = id.as_str(),
                    "graph creation failed: the owner gave it up"
                );
                unavailable("graph creation failed")
            }
            Confirmation::Unknown => {
                tracing::warn!(
                    graph_id = id.as_str(),
                    "the graph's owner did not confirm its creation in time"
                );
                unavailable(
                    "the graph's owner did not confirm the creation in time; retry with the same \
                     Idempotency-Key to learn its outcome",
                )
            }
        },
        Ok(CreateOutcome::Replay(entry)) => {
            replayed(service, cluster, &request.tenant, &scope, &entry, wait).await
        }
        Ok(CreateOutcome::Deleted { .. }) => not_found(),
        Err(ControlPlaneError::Conflict(
            Conflict::CapacityExceeded { .. }
            | Conflict::RevisionMismatch { .. }
            | Conflict::NodeNotRegistered
            | Conflict::NodeDraining,
        )) => return Ok(None),
        Err(error) => placement_failure(&error),
    }))
}

/// Creates `request`'s graph on this node: the entry first, then the claim
/// at epoch 1, the local graph and the confirmation.
async fn create_here(
    service: Service,
    graphs: Arc<Graphs>,
    cluster: crate::cluster::ClusterNode,
    request: PersistedCreation,
    bytes: u64,
    replicas: Option<knotrel_cluster::ReplicaSet>,
) -> Response {
    use knotrel_cluster::CreateOutcome;

    let creation = creation_request(&request);
    let PersistedCreation {
        tenant,
        engine,
        kind,
        residency,
        record,
        ..
    } = request;
    let scope = crate::cluster::cluster_tenant(&tenant);
    let reservation = match crate::residency::reserve(&service, &tenant, None, bytes) {
        Ok(reservation) => reservation,
        Err(refusal) => return refusal.response(),
    };
    let loading = match service.runtime().create_loading_with_record(
        &tenant,
        graphs.limits,
        record.clone(),
        residency,
    ) {
        Ok(loading) => loading,
        Err(error) => return creation_failure(error),
    };
    let id = loading.id().clone();
    let graph = crate::cluster::cluster_graph(&id);
    // Held until the confirmation, so this node's creation task does not
    // finish the same creation meanwhile.
    let _creating = cluster.begin_creation(id.as_str());
    match cluster
        .place(
            scope.clone(),
            graph.clone(),
            crate::cluster::encode_record(&record, residency),
            creation,
            bytes,
            crate::cluster::placement::Site::Here(replicas.clone()),
        )
        .await
    {
        Ok(CreateOutcome::Created(entry)) => {
            if replicas.is_some() {
                crate::replication::setting::audited(&cluster, &entry, None);
                withhold_new(&service, &cluster, &tenant, &id);
            }
        }
        Ok(CreateOutcome::Replay(entry)) => {
            drop(loading);
            let wait = confirmation_wait(&graphs);
            return replayed(&service, &cluster, &tenant, &scope, &entry, wait).await;
        }
        Ok(CreateOutcome::Deleted { .. }) => return not_found(),
        Err(error) => return placement_failure(&error),
    }
    let epoch = match cluster
        .claim(&tenant, &graph, knotrel_cluster::Epoch::ZERO)
        .await
    {
        Ok(epoch) => epoch,
        Err(error) => {
            tracing::error!(%error, graph_id = id.as_str(), "graph creation failed: the graph could not be claimed");
            cluster.leading().not_created(&graph);
            return unavailable("graph creation failed");
        }
    };
    let created_here = if kind.is_catalogued() {
        let data_dir = Arc::clone(
            graphs
                .data_dir
                .as_ref()
                .expect("cluster mode requires a data directory"),
        );
        let (service, graphs, tenant) = (service.clone(), Arc::clone(&graphs), tenant.clone());
        joined(
            tokio::task::spawn_blocking(move || {
                let _reservation = reservation;
                let catalog = data_dir.catalog();
                let mut txn = catalog.transaction();
                if !txn.has_room() {
                    return Err(Box::new(server_graph_limit()));
                }
                publish_catalogued(
                    &service,
                    &graphs,
                    &data_dir,
                    &mut txn,
                    loading,
                    None,
                    Catalogued {
                        tenant: &tenant,
                        engine,
                        kind,
                        residency,
                        record,
                    },
                )
            })
            .await,
        )
    } else {
        let mut state = GraphState::new(
            ServiceGraph::empty(
                engine,
                graphs.config.graph_limits(),
                graphs.config.topology_lifecycle(),
                graphs.config.inspection(),
            ),
            graphs.config.dedup_window_size(),
        );
        state.set_graph_id(id.as_str());
        let handle = loading
            .finish(state)
            .expect("a graph being created is not deleted before its creation answers");
        drop(reservation);
        Ok(handle)
    };
    let handle = match created_here {
        Ok(handle) => handle,
        Err(response) => {
            cluster.forget(id.as_str());
            cluster.leading().not_created(&graph);
            return *response;
        }
    };
    if replicas.is_some() {
        cluster.leading().claimed_knowing(&graph, epoch, None);
    }
    if let Err(error) = cluster.confirm(graph.clone(), epoch).await {
        tracing::error!(%error, graph_id = id.as_str(), "graph creation failed: the catalog entry was not activated");
        return unavailable("graph creation failed");
    }
    let record = handle.record();
    tracing::info!(
        event = "graph_created",
        graph_id = handle.id().as_str(),
        revision = record.revision(),
        persistence = kind.persistence().as_str(),
        epoch = epoch.get(),
        "graph resource changed"
    );
    if replicas.is_some() && cluster.runs_background() {
        // Until then it answers nothing.
        let wait = confirmation_wait(&graphs);
        cluster.leading().is_led(&graph, wait).await;
    }
    created_as(&handle, &tenant, replicas.as_ref())
}

/// Withholds the new graph `id`, which has replicas, before this node claims
/// it: it answers nothing until this node leads it.
fn withhold_new(
    service: &Service,
    cluster: &crate::cluster::ClusterNode,
    tenant: &TenantId,
    id: &GraphId,
) {
    let handle = service
        .runtime()
        .get(tenant, id)
        .expect("a graph being created is registered");
    let graph = crate::cluster::cluster_graph(id);
    cluster.leading().withhold(&graph, &handle);
}

/// The 201 of the graph `handle`, with the replicas of `set`.
fn created_as(
    handle: &knotrel_runtime::GraphHandle<GraphState>,
    tenant: &TenantId,
    set: Option<&knotrel_cluster::ReplicaSet>,
) -> Response {
    let (status, residence) = (handle.status(), Residence::of(handle));
    let replication = set.map(View::of);
    created_replicated(
        &handle.record(),
        handle.id(),
        tenant,
        status,
        residence,
        replication,
    )
}

/// A graph published on this node with its content, about to enter the
/// cluster catalog ([`enter_catalog`]).
pub(crate) struct Entering {
    pub(crate) tenant: TenantId,
    pub(crate) id: GraphId,
    pub(crate) residency: Residency,
    /// The request's `Idempotency-Key` and digest.
    pub(crate) key: Option<String>,
    pub(crate) digest: [u8; 32],
    /// The memory the graph takes on this node.
    pub(crate) bytes: u64,
}

/// Enters a graph this node already published locally, content included and
/// stamped with [`ClusterNode::first_stamp`], into the cluster catalog as
/// this node's: the entry, the claim at epoch 1 and the confirmation.
///
/// Unlike an empty creation ([`create_here`]), the content comes first, so
/// the catalog never names a graph whose content is missing. After a crash,
/// the restarted node adopts the copy if the entry was created
/// ([`ClusterNode::adopt_read`]), and otherwise quarantines it: nothing is
/// lost, and nobody was told the graph exists.
///
/// # Errors
///
/// The answer when the graph is not confirmed, or when the key replays an
/// earlier graph. The local copy is deleted when the catalog certainly has
/// no entry for it, and kept otherwise.
///
/// [`ClusterNode::first_stamp`]: crate::cluster::ClusterNode::first_stamp
/// [`ClusterNode::adopt_read`]: crate::cluster::ClusterNode::adopt_read
pub(crate) async fn enter_catalog(
    service: &Service,
    graphs: &Graphs,
    cluster: &crate::cluster::ClusterNode,
    entering: Entering,
) -> Result<(), Response> {
    use knotrel_cluster::{Conflict, ControlPlaneError, CreateOutcome};

    let Entering {
        tenant,
        id,
        residency,
        key,
        digest,
        bytes,
    } = entering;
    let Ok(handle) = service.runtime().get(&tenant, &id) else {
        return Err(not_found());
    };
    let scope = crate::cluster::cluster_tenant(&tenant);
    let graph = crate::cluster::cluster_graph(&id);
    let record = crate::cluster::encode_record(&handle.record(), residency);
    // Held until the confirmation, as in `create_here`.
    let _creating = cluster.begin_creation(id.as_str());
    let creation = catalog_creation(key.as_deref(), &digest);
    let placed = cluster
        .place(
            scope.clone(),
            graph.clone(),
            record,
            creation,
            bytes,
            crate::cluster::placement::Site::Here(None),
        )
        .await;
    let refusal = match placed {
        Ok(CreateOutcome::Created(_)) => None,
        Ok(CreateOutcome::Replay(entry)) => {
            let wait = confirmation_wait(graphs);
            Some(replayed(service, cluster, &tenant, &scope, &entry, wait).await)
        }
        Ok(CreateOutcome::Deleted { .. }) => Some(not_found()),
        Err(ControlPlaneError::Conflict(Conflict::GraphExists)) => {
            Some(crate::backup::graph_id_taken())
        }
        Err(error) if error.may_have_applied() => return Err(placement_failure(&error)),
        Err(error) => Some(placement_failure(&error)),
    };
    if let Some(refusal) = refusal {
        let _ = delete_local(service, graphs, tenant, handle, Precondition::None).await;
        return Err(refusal);
    }
    drop(handle);
    let entered = match cluster
        .claim(&tenant, &graph, knotrel_cluster::Epoch::ZERO)
        .await
    {
        Ok(epoch) => cluster.confirm(graph, epoch).await,
        Err(error) => Err(error),
    };
    entered.map_err(|error| {
        tracing::error!(%error, graph_id = id.as_str(), "the graph's catalog entry was not claimed and activated; the copy is kept");
        unavailable("the graph could not be confirmed in the cluster catalog")
    })
}

/// The answer to a creation whose catalog entry was not created: the key's
/// conflicts as in 1.4, 503 `graph_owner_unavailable` when nothing was
/// applied, else 503 `unavailable` (the entry may exist; a retry with the
/// same key settles it).
fn placement_failure(error: &knotrel_cluster::ControlPlaneError) -> Response {
    use knotrel_cluster::{Conflict, ControlPlaneError};
    match error {
        ControlPlaneError::Conflict(Conflict::CreationKeyReused { .. }) => key_reused(),
        ControlPlaneError::Conflict(Conflict::CreationWindowFull) => window_full(),
        ControlPlaneError::Conflict(Conflict::TenantQuotaExceeded { .. }) => {
            creation_failure(CreateError::TenantQuota)
        }
        ControlPlaneError::Conflict(Conflict::ReplicationUnsupported) => error_response(
            StatusCode::CONFLICT,
            ErrorCode::ReplicationUnsupported,
            format!("{NEEDS_LAYOUT_2}; nothing was created"),
        ),
        error if !error.may_have_applied() => {
            tracing::warn!(%error, "graph creation refused by the cluster catalog");
            crate::cluster::owner_unavailable()
        }
        error => {
            tracing::error!(%error, "graph creation failed: the catalog entry may exist");
            unavailable("graph creation failed")
        }
    }
}

/// The answer to a cluster-mode creation retried with the same key, once
/// a creation still `loading` is confirmed or `wait` ends: the graph's 201
/// on its owner, otherwise where it lives (421 with the owner hint, 404, or
/// 503).
async fn replayed(
    service: &Service,
    cluster: &crate::cluster::ClusterNode,
    tenant: &TenantId,
    scope: &knotrel_cluster::TenantId,
    entry: &knotrel_cluster::Versioned<knotrel_cluster::CatalogEntry>,
    wait: std::time::Duration,
) -> Response {
    let entry = &entry.value;
    if entry.state == knotrel_cluster::GraphState::Loading {
        cluster.confirmation(&entry.graph, wait).await;
    }
    let local = GraphId::parse(entry.graph.as_str())
        .ok()
        .and_then(|id| service.runtime().get(tenant, &id).ok());
    if cluster.owns_entry(entry)
        && let Some(handle) = local
    {
        return created_as(&handle, tenant, entry.replica_set.as_ref());
    }
    crate::cluster::answer(cluster.locate(&entry.graph).await, scope, cluster.cutover())
        .unwrap_or_else(not_found)
}

/// A creation of a catalogued graph, resolved and validated.
struct PersistedCreation {
    tenant: TenantId,
    key: Option<String>,
    digest: [u8; 32],
    engine: EngineConfig,
    kind: GraphKind,
    residency: Residency,
    record: GraphRecord,
    /// The replicas it starts with: only in cluster mode, at least one.
    replication: Option<Setting>,
}

/// The result of a blocking task; its panic, if any, resumes here.
pub(crate) fn joined<T>(result: Result<T, tokio::task::JoinError>) -> T {
    result.unwrap_or_else(|error| std::panic::resume_unwind(error.into_panic()))
}

/// 503 `unavailable`, logged by the caller.
pub(crate) fn unavailable(message: &str) -> Response {
    error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorCode::Unavailable,
        message.into(),
    )
}

/// Creates a catalogued graph (ADR 0022). Blocking: the catalog's
/// transaction is held across the key's decision, the registry insertion
/// and the publication, so a concurrent retry with the same key sees the
/// outcome. The creation is durable once the catalog is published, before
/// the 201.
fn create_persisted(
    service: &Service,
    graphs: &Graphs,
    data_dir: &DataDir,
    request: PersistedCreation,
) -> Response {
    let PersistedCreation {
        tenant,
        key,
        digest,
        engine,
        kind,
        residency,
        record,
        replication: _,
    } = request;
    let catalog = data_dir.catalog();
    let mut txn = catalog.transaction();
    let creation = key.as_deref().map(|key| CreationKey {
        key,
        request_digest: &digest,
    });
    if let Some(creation) = creation {
        match txn.decide_creation(&tenant, creation) {
            CreationDecision::New => {}
            CreationDecision::Replay { graph_id } => {
                drop(txn);
                // A deleted graph's key is decided `Deleted`, so the graph
                // is found unless a deletion is racing this retry.
                let replayed = GraphId::parse(&graph_id)
                    .ok()
                    .and_then(|id| service.runtime().get(&tenant, &id).ok());
                return replayed.map_or_else(not_found, |handle| {
                    created(
                        &handle.record(),
                        handle.id(),
                        &tenant,
                        handle.status(),
                        Residence::of(&handle),
                    )
                });
            }
            CreationDecision::Deleted { .. } => return not_found(),
            CreationDecision::Reused { .. } => return key_reused(),
            CreationDecision::WindowFull => return window_full(),
        }
    }
    if !txn.has_room() {
        return server_graph_limit();
    }
    // Reserved before the registry or the catalog changes; given back once
    // the graph's own bytes are accounted (ADR 0020 decisions 5 and 7).
    let _reservation = match crate::residency::reserve(
        service,
        &tenant,
        None,
        crate::residency::creation_bytes(&graphs.config, engine),
    ) {
        Ok(reservation) => reservation,
        Err(refusal) => return refusal.response(),
    };
    let loading = match service.runtime().create_loading_with_record(
        &tenant,
        graphs.limits,
        record.clone(),
        residency,
    ) {
        Ok(loading) => loading,
        Err(error) => return creation_failure(error),
    };
    let handle = match publish_catalogued(
        service,
        graphs,
        data_dir,
        &mut txn,
        loading,
        creation,
        Catalogued {
            tenant: &tenant,
            engine,
            kind,
            residency,
            record,
        },
    ) {
        Ok(handle) => handle,
        Err(response) => return *response,
    };
    drop(txn);
    let record = handle.record();
    tracing::info!(
        event = "graph_created",
        graph_id = handle.id().as_str(),
        revision = record.revision(),
        persistence = kind.persistence().as_str(),
        "graph resource changed"
    );
    created(
        &record,
        handle.id(),
        &tenant,
        handle.status(),
        Residence::of(&handle),
    )
}

/// A catalogued graph about to be published: what [`publish_catalogued`]
/// writes.
pub(crate) struct Catalogued<'a> {
    pub(crate) tenant: &'a TenantId,
    pub(crate) engine: EngineConfig,
    pub(crate) kind: GraphKind,
    pub(crate) residency: Residency,
    pub(crate) record: GraphRecord,
}

/// Publishes the catalog record of `loading` under the caller's catalog
/// transaction (with its creation key, if any), prepares its files, opens a
/// durable graph's log, and installs its state. Dropping `loading` on a
/// failed publication abandons the graph in memory.
pub(crate) fn publish_catalogued(
    service: &Service,
    graphs: &Graphs,
    data_dir: &DataDir,
    txn: &mut knotrel_runtime::CatalogTxn<'_>,
    loading: knotrel_runtime::LoadingGraph<GraphState>,
    creation: Option<CreationKey<'_>>,
    graph: Catalogued<'_>,
) -> Result<knotrel_runtime::GraphHandle<GraphState>, Box<Response>> {
    let Catalogued {
        tenant: graph_tenant,
        engine,
        kind,
        residency,
        record,
    } = graph;
    let mut graph = CataloguedGraph::new(
        data_dir.catalog().layout(),
        loading.id().clone(),
        graph_tenant.clone(),
        kind,
        residency,
        record,
    )
    .expect("resolve_kind returns catalogued kinds only here");
    // In cluster mode the epoch claimed before the local creation is
    // recorded with it (ADR 0026 decision 3).
    if let Some(stamp) = service
        .cluster()
        .and_then(|cluster| cluster.stamp_of(graph.id.as_str()))
    {
        graph = graph.with_ownership(stamp);
    }
    // A durable graph's log is created and opened before the record is
    // published, so a published durable graph always has an open log.
    let mut durable = None;
    let published = txn.publish_creation(&graph, creation, |_dirs| {
        let settings = crate::persistence::settings(&graphs.config, &graph)?;
        crate::durable::prepare(&graph, &settings)?;
        if kind.persistence() == Persistence::Wal {
            durable = Some(crate::durable::open(&graph, &settings, &graphs.config)?);
        }
        Ok(())
    });
    if let Err(error) = published {
        // Dropping `loading` abandons the graph in memory.
        drop(loading);
        tracing::error!(%error, "graph creation failed: the catalog was not published");
        return Err(Box::new(unavailable("graph creation failed")));
    }
    let state = durable.unwrap_or_else(|| {
        let mut state = GraphState::new(
            ServiceGraph::empty(
                engine,
                graphs.config.graph_limits(),
                graphs.config.topology_lifecycle(),
                graphs.config.inspection(),
            ),
            graphs.config.dedup_window_size(),
        );
        // Before the identifier leaves this handler (idempotent replay or
        // response), so every response of the graph carries it.
        state.set_graph_id(graph.id.as_str());
        state
    });
    let handle = loading
        .finish(state)
        .expect("a catalogued graph is deleted only under the catalog transaction");
    if residency == Residency::Bounded
        && let Some(loader) = &service.loader
    {
        loader.track(graph);
    }
    Ok(handle)
}

pub(crate) fn key_reused() -> Response {
    error_response(
        StatusCode::UNPROCESSABLE_ENTITY,
        ErrorCode::IdempotencyKeyReused,
        "this Idempotency-Key was used with a different request".into(),
    )
}

pub(crate) fn window_full() -> Response {
    error_response(
        StatusCode::CONFLICT,
        ErrorCode::IdempotencyWindowFull,
        "the tenant already has 256 creation idempotency keys within their 24 hours".into(),
    )
}

pub(crate) fn server_graph_limit() -> Response {
    error_response(
        StatusCode::CONFLICT,
        ErrorCode::GraphQuotaExceeded,
        "the server's limit of persisted graphs (KNOTREL_MAX_GRAPHS) is reached".into(),
    )
}

fn created(
    record: &GraphRecord,
    id: &GraphId,
    tenant: &TenantId,
    status: GraphStatus,
    residence: Residence,
) -> Response {
    created_replicated(record, id, tenant, status, residence, None)
}

/// [`created`], of a graph with `replication`.
fn created_replicated(
    record: &GraphRecord,
    id: &GraphId,
    tenant: &TenantId,
    status: GraphStatus,
    residence: Residence,
    replication: Option<View>,
) -> Response {
    let resource = GraphResource {
        replication,
        ..GraphResource::new(id, tenant, status, record.clone(), residence)
    };
    let mut response = with_etag(StatusCode::CREATED, record.revision(), resource);
    response.headers_mut().insert(
        header::LOCATION,
        HeaderValue::from_str(&format!("/v1/graphs/{}", id.as_str()))
            .expect("graph identifiers are valid header text"),
    );
    response
}

/// `GET /v1/graphs`: one page of the caller's tenant's graphs.
pub(crate) async fn list(
    State(service): State<Service>,
    grant: Option<Extension<Grant>>,
    query: Result<Query<ListQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    let Ok(Query(query)) = query else {
        return invalid("query parameters must be tenant, limit and after, each at most once");
    };
    let tenant = match graph_scope(grant.as_deref(), query.tenant.as_deref(), Action::Read) {
        Ok(tenant) => tenant,
        Err(error) => return scope_error(error),
    };
    let limit = match query.limit.as_deref() {
        None => DEFAULT_LIMIT,
        Some(text) => match text.parse::<usize>() {
            Ok(limit)
                if (1..=MAX_LIMIT).contains(&limit) && text.bytes().all(|b| b.is_ascii_digit()) =>
            {
                limit
            }
            _ => return invalid("limit must be an integer from 1 to 100"),
        },
    };
    let after = match query.after.as_deref() {
        None => None,
        Some(text) => match graph_id(text) {
            Some(id) => Some(id),
            None => {
                return error_response(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    ErrorCode::InvalidCursor,
                    "after must be a graph identifier".into(),
                );
            }
        },
    };
    if let Some(cluster) = service.cluster() {
        return cluster_list(&service, cluster, &tenant, after, limit).await;
    }
    let page = service.runtime().list_page(&tenant, after.as_ref(), limit);
    let body = GraphList {
        graphs: page
            .entries
            .into_iter()
            .map(
                |GraphEntry {
                     id, status, record, ..
                 }| {
                    let residence = service
                        .runtime()
                        .get(&tenant, &id)
                        .map_or(Residence::GONE, |handle| Residence::of(&handle));
                    GraphResource::new(&id, &tenant, status, record, residence)
                },
            )
            .collect(),
        next_after: page.next_after.map(|id| id.as_str().to_owned()),
    };
    let mut response = Json(body).into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// `GET /v1/graphs/{graph_id}`.
pub(crate) async fn get(
    State(service): State<Service>,
    grant: Option<Extension<Grant>>,
    Path(id): Path<String>,
    query: Result<Query<ScopeQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    let Ok(Query(query)) = query else {
        return invalid("the only query parameter is tenant, at most once");
    };
    let tenant = match graph_scope(grant.as_deref(), query.tenant.as_deref(), Action::Read) {
        Ok(tenant) => tenant,
        Err(error) => return scope_error(error),
    };
    if let Some(cluster) = service.cluster() {
        return match catalogued(cluster, &tenant, &id).await {
            Ok((_, entry)) => catalog_resource(&service, &tenant, &entry, StatusCode::OK),
            Err(response) => *response,
        };
    }
    let Some(handle) = graph_id(&id).and_then(|id| service.runtime().get(&tenant, &id).ok()) else {
        return not_found();
    };
    resource_response(
        StatusCode::OK,
        handle.id(),
        &tenant,
        handle.status(),
        handle.record(),
        Residence::of(&handle),
    )
}

/// `POST /v1/graphs/{graph_id}/snapshots`: takes a snapshot of a created
/// `external/snapshot` graph into `graphs/<graph_id>/snapshots/` (ADR 0022
/// decision 3), like `POST /v1/snapshots` for the default graph, or a
/// checkpoint of a durable graph (ADR 0019 decision 7). One at a time per
/// graph; 409 `snapshots_disabled` for any other persistence.
pub(crate) async fn snapshot(
    State(service): State<Service>,
    Extension(graphs): Extension<Arc<Graphs>>,
    grant: Option<Extension<Grant>>,
    Path(id): Path<String>,
    query: Result<Query<ScopeQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    use crate::snapshot::{SnapshotDir, SnapshotRefusal};
    let Ok(Query(query)) = query else {
        return invalid("the only query parameter is tenant, at most once");
    };
    let tenant = match graph_scope(
        grant.as_deref(),
        query.tenant.as_deref(),
        Action::GraphAdmin,
    ) {
        Ok(tenant) => tenant,
        Err(error) => return scope_error(error),
    };
    let handle = match crate::cluster::owned_graph(&service, &tenant, &id).await {
        Ok(handle) => handle,
        Err(response) => return *response,
    };
    if handle.record().mode() == Some(crate::durable::MODE) {
        // A durable graph's snapshot is a checkpoint (ADR 0019 decision 7).
        let target = crate::service::Target::Graph(Arc::new(crate::service::ScopedGraph::new(
            handle,
            ServerMode::Standalone,
        )));
        return crate::api::snapshot_response(service.checkpoint(&target).await);
    }
    // Only a data directory gives a created graph persistence `snapshot`.
    let data_dir = graphs
        .data_dir
        .as_ref()
        .filter(|_| handle.record().persistence() == Some("snapshot"));
    let Some(data_dir) = data_dir else {
        return crate::api::snapshot_response(Ok(Err(SnapshotRefusal::Disabled)));
    };
    // An unloaded graph is loaded first: its load reads this directory,
    // which the snapshot below holds locked.
    if handle.residency_state() != ResidencyState::Resident {
        let target = crate::service::Target::Graph(Arc::new(crate::service::ScopedGraph::new(
            handle.clone(),
            ServerMode::SourceManaged,
        )));
        if let Err(error) = service.stats(&target).await {
            return crate::api::service_error_on(&target, error);
        }
    }
    let id = handle.id().clone();
    let path = data_dir.catalog().layout().graph(&id).snapshots;
    let (graph_id, tenant_id) = (id.as_str().to_owned(), tenant.name().map(str::to_owned));
    let open = async move {
        joined(
            tokio::task::spawn_blocking(move || {
                SnapshotDir::open_graph(path, &graph_id, tenant_id.as_deref())
            })
            .await,
        )
    };
    // A graph still loading is being restored from this directory: the
    // restore must not lose the lock to a snapshot.
    let loading = handle.status() == GraphStatus::Loading;
    #[rustfmt::skip]
    let opened = if loading { Err(StoreError::Locked) } else { open.await };
    let dir = match opened {
        Ok(dir) => Arc::new(dir),
        // The store's lock makes snapshots of a graph one at a time: another
        // snapshot (perhaps one whose caller went away), or the restore.
        Err(StoreError::Locked) => {
            return crate::api::snapshot_response(Ok(Err(SnapshotRefusal::InProgress)));
        }
        Err(error) => {
            tracing::error!(%error, graph_id = id.as_str(), "snapshot failed; earlier snapshots are unchanged");
            let reason = error.to_string();
            return crate::api::snapshot_response(Ok(Err(SnapshotRefusal::Failed(reason))));
        }
    };
    let target = crate::service::Target::Graph(Arc::new(crate::service::ScopedGraph::new(
        handle,
        ServerMode::SourceManaged,
    )));
    crate::api::snapshot_response(service.create_snapshot_on(&target, Some(&dir)).await)
}

/// Converts a JSON Merge Patch (RFC 7396) document into a [`RecordPatch`].
fn merge_patch(document: serde_json::Value) -> Result<RecordPatch, String> {
    let serde_json::Value::Object(members) = document else {
        return Err("the patch must be a JSON object".into());
    };
    let mut patch = RecordPatch::default();
    for (field, value) in members {
        let text = |value: serde_json::Value| -> Result<Option<String>, String> {
            match value {
                serde_json::Value::Null => Ok(None),
                serde_json::Value::String(text) => Ok(Some(text)),
                _ => Err(format!("{field} must be a string or null")),
            }
        };
        match field.as_str() {
            "name" => patch.name = Some(text(value)?),
            "description" => patch.description = Some(text(value)?),
            "environment" => patch.environment = Some(text(value)?),
            "metadata" => match value {
                serde_json::Value::Null => patch.clear_metadata = true,
                serde_json::Value::Object(entries) => {
                    for (key, value) in entries {
                        let value = match value {
                            serde_json::Value::Null => None,
                            serde_json::Value::String(text) => Some(text),
                            _ => return Err("metadata values must be strings or null".into()),
                        };
                        patch.metadata.insert(key, value);
                    }
                }
                _ => return Err("metadata must be an object or null".into()),
            },
            _ => {
                return Err(
                    "only name, description, environment, metadata and replication can be changed"
                        .into(),
                );
            }
        }
    }
    Ok(patch)
}

/// `PATCH /v1/graphs/{graph_id}`: JSON Merge Patch of the descriptive fields.
pub(crate) async fn update(
    State(service): State<Service>,
    Extension(graphs): Extension<Arc<Graphs>>,
    grant: Option<Extension<Grant>>,
    Path(id): Path<String>,
    query: Result<Query<ScopeQuery>, axum::extract::rejection::QueryRejection>,
    headers: HeaderMap,
    body: Result<SimdJson<serde_json::Value>, Response>,
) -> Response {
    let Ok(Query(query)) = query else {
        return invalid("the only query parameter is tenant, at most once");
    };
    let tenant = match graph_scope(
        grant.as_deref(),
        query.tenant.as_deref(),
        Action::GraphAdmin,
    ) {
        Ok(tenant) => tenant,
        Err(error) => return scope_error(error),
    };
    let handle = match service.cluster() {
        // The record is the catalog's: the graph may be on another node.
        Some(_) => None,
        None => match graph_id(&id).and_then(|id| service.runtime().get(&tenant, &id).ok()) {
            Some(handle) => Some(handle),
            None => return not_found(),
        },
    };
    let SimdJson(document) = match body {
        Ok(body) => body,
        Err(response) => return response,
    };
    let precondition = Precondition::parse(&headers);
    if let Some(replication) = document.get("replication") {
        if document
            .as_object()
            .is_some_and(|members| members.len() > 1)
        {
            return invalid("replication is changed in a request of its own");
        }
        return replicate(&service, &tenant, &id, &precondition, replication).await;
    }
    let patch = match merge_patch(document) {
        Ok(patch) => patch,
        Err(message) => return invalid(message),
    };
    let Some(handle) = handle else {
        let cluster = service
            .cluster()
            .expect("no handle is looked up in cluster mode only");
        return cluster_update(&service, cluster, &tenant, &id, &precondition, &patch).await;
    };
    if let Some(data_dir) = graphs.data_dir.clone() {
        return joined(
            tokio::task::spawn_blocking(move || {
                update_catalogued(&service, &data_dir, &tenant, handle, &precondition, &patch)
            })
            .await,
        );
    }
    update_in_memory(&service, &tenant, &handle, &precondition, &patch)
}

/// The `replication` member of `PATCH /v1/graphs/{graph_id}`: applied by the
/// graph's leader (421 elsewhere). The record's revision does not count it.
async fn replicate(
    service: &Service,
    tenant: &TenantId,
    id: &str,
    precondition: &Precondition,
    patch: &serde_json::Value,
) -> Response {
    let Some(cluster) = service.cluster() else {
        return no_cluster_to_replicate("changed");
    };
    let (graph, entry) = match catalogued(cluster, tenant, id).await {
        Ok(found) => found,
        Err(response) => return *response,
    };
    let Some(decoded) = crate::cluster::decode_record(&entry.value.record) else {
        return catalog_resource(service, tenant, &entry, StatusCode::OK);
    };
    if precondition.expected(decoded.record.revision()).is_err() {
        return precondition_failed();
    }
    let patch = patch.clone();
    let wanted = move |set: Option<&_>| Setting::merged(set, &patch);
    let refused = match crate::replication::setting::change(service, graph.clone(), wanted).await {
        Ok(entry) => return catalog_resource(service, tenant, &entry, StatusCode::OK),
        Err(refused) => refused,
    };
    if let Some(response) = replication_refused(&refused, "changed") {
        return response;
    }
    match refused {
        Refused::NotFound => not_found(),
        Refused::NotOwner => not_the_writer(cluster, tenant, &graph).await,
        Refused::Moving => crate::cluster::moving(cluster.cutover()),
        refused => {
            tracing::warn!(
                graph_id = id,
                ?refused,
                "the replication of a graph was not set"
            );
            unavailable("the replication of the graph was not set; read the graph, then retry")
        }
    }
}

/// The answer to `replication` on a server that is not in cluster mode.
/// `done`: what was not done to the graph.
fn no_cluster_to_replicate(done: &str) -> Response {
    error_response(
        StatusCode::CONFLICT,
        ErrorCode::ReplicationUnsupported,
        format!("replication needs cluster mode; nothing was {done}"),
    )
}

/// The answer to a `replication` that a graph cannot have, and `None` for a
/// refusal that says something else. `done` as in
/// [`no_cluster_to_replicate`].
fn replication_refused(refused: &Refused, done: &str) -> Option<Response> {
    let (code, message) = match refused {
        Refused::Invalid(message) => return Some(invalid(message.clone())),
        Refused::NotDurable => (
            ErrorCode::ModeConflict,
            "only a durable graph can be replicated".to_owned(),
        ),
        Refused::NoMutualTls => (
            ErrorCode::ReplicationRequiresMutualTls,
            "replication needs KNOTREL_CLUSTER_INTERNAL_TLS=mutual".to_owned(),
        ),
        Refused::Unsupported(reason) => (ErrorCode::ReplicationUnsupported, reason.clone()),
        Refused::NoPlace(why) => (ErrorCode::ReplicationNoPlacement, why.to_string()),
        Refused::NotFound | Refused::NotOwner | Refused::Moving | Refused::Unavailable(_) => {
            return None;
        }
    };
    let message = format!("{message}; nothing was {done}");
    Some(error_response(StatusCode::CONFLICT, code, message))
}

/// Applies a record update to a graph that is not catalogued.
fn update_in_memory(
    service: &Service,
    tenant: &TenantId,
    handle: &knotrel_runtime::GraphHandle<GraphState>,
    precondition: &Precondition,
    patch: &RecordPatch,
) -> Response {
    let current = handle.record().revision();
    let Ok(expected) = precondition.expected(current) else {
        return precondition_failed();
    };
    match service
        .runtime()
        .update_record(tenant, handle.id(), expected, patch)
    {
        Ok(record) => updated(handle, tenant, current, record),
        Err(error) => update_failure(error),
    }
}

/// The 200 of a record update, logged when the revision changed.
fn updated(
    handle: &knotrel_runtime::GraphHandle<GraphState>,
    tenant: &TenantId,
    before: u64,
    record: GraphRecord,
) -> Response {
    if record.revision() != before {
        tracing::info!(
            event = "graph_updated",
            graph_id = handle.id().as_str(),
            revision = record.revision(),
            "graph resource changed"
        );
    }
    resource_response(
        StatusCode::OK,
        handle.id(),
        tenant,
        handle.status(),
        record,
        Residence::of(handle),
    )
}

/// Applies a record update with a data directory. Blocking. A catalogued
/// graph's update is published before it is applied in memory (ADR 0022
/// decision 2); the transaction keeps the revision stable meanwhile, since
/// every change of a catalogued record takes it.
fn update_catalogued(
    service: &Service,
    data_dir: &DataDir,
    tenant: &TenantId,
    handle: knotrel_runtime::GraphHandle<GraphState>,
    precondition: &Precondition,
    patch: &RecordPatch,
) -> Response {
    let mut txn = data_dir.catalog().transaction();
    if txn.graph(handle.id()).is_none() {
        drop(txn);
        return update_in_memory(service, tenant, &handle, precondition, patch);
    }
    let current = handle.record();
    let before = current.revision();
    if precondition.expected(before).is_err() {
        return precondition_failed();
    }
    let mut next = current.clone();
    match next.apply(patch) {
        Ok(true) => {}
        Ok(false) => return updated(&handle, tenant, before, current),
        Err(error) => return record_error(error),
    }
    if let Err(error) = txn.publish_record(handle.id(), &next) {
        tracing::error!(%error, graph_id = handle.id().as_str(), "graph update failed: the catalog was not published");
        return unavailable("graph update failed");
    }
    match service
        .runtime()
        .update_record(tenant, handle.id(), Some(before), patch)
    {
        Ok(record) => {
            debug_assert_eq!(record, next);
            updated(&handle, tenant, before, record)
        }
        Err(error) => update_failure(error),
    }
}

// ----- Resource routes in cluster mode (ADR 0027 decision 6) -----------

/// The catalog entry of `id` visible in `tenant`'s scope: 404 when it is
/// unknown, of another tenant or being deleted (as in 1.4), 503
/// `graph_owner_unavailable` when the catalog cannot be read.
async fn catalogued(
    cluster: &crate::cluster::ClusterNode,
    tenant: &TenantId,
    id: &str,
) -> Result<
    (
        knotrel_cluster::GraphId,
        knotrel_cluster::Versioned<knotrel_cluster::CatalogEntry>,
    ),
    Box<Response>,
> {
    let Some(graph) = graph_id(id).map(|id| crate::cluster::cluster_graph(&id)) else {
        return Err(Box::new(not_found()));
    };
    let scope = crate::cluster::cluster_tenant(tenant);
    match cluster.entry(graph.clone()).await {
        Ok(Some(entry))
            if entry.value.tenant == scope
                && entry.value.state != knotrel_cluster::GraphState::Deleting =>
        {
            Ok((graph, entry))
        }
        Ok(_) => Err(Box::new(not_found())),
        Err(error) => {
            tracing::warn!(%error, "the cluster catalog cannot be read");
            Err(Box::new(crate::cluster::owner_unavailable()))
        }
    }
}

/// A catalog entry as a resource: the catalog's record, and the status and
/// residence this node knows (its own when it serves the graph, else from
/// the entry). `None` for a record this release cannot read (logged).
fn catalog_parts(
    service: &Service,
    tenant: &TenantId,
    entry: &knotrel_cluster::CatalogEntry,
) -> Option<(GraphId, GraphStatus, GraphRecord, Residence)> {
    let Some(decoded) = crate::cluster::decode_record(&entry.record) else {
        tracing::error!(
            graph_id = entry.graph.as_str(),
            "a cluster catalog record cannot be read"
        );
        return None;
    };
    let id = GraphId::parse(entry.graph.as_str()).ok()?;
    let served = service.runtime().get(tenant, &id).ok().filter(|handle| {
        service
            .cluster()
            .is_some_and(|node| node.serves(handle.id()))
    });
    let (status, residence) = match served {
        Some(handle) => (handle.status(), Residence::of(&handle)),
        None => (
            match entry.state {
                knotrel_cluster::GraphState::Loading => GraphStatus::Loading,
                _ => GraphStatus::Active,
            },
            Residence::remote(decoded.bounded),
        ),
    };
    Some((id, status, decoded.record, residence))
}

/// The response with a catalog entry's resource.
fn catalog_resource(
    service: &Service,
    tenant: &TenantId,
    entry: &knotrel_cluster::Versioned<knotrel_cluster::CatalogEntry>,
    status: StatusCode,
) -> Response {
    match catalog_parts(service, tenant, &entry.value) {
        Some((id, graph_status, record, residence)) => {
            let revision = record.revision();
            let resource = GraphResource::new(&id, tenant, graph_status, record, residence);
            with_etag(status, revision, resource.replicated_as(&entry.value))
        }
        None => unavailable("the graph's catalog record cannot be read"),
    }
}

/// `GET /v1/graphs` in cluster mode: the tenant's graphs on every node,
/// from the catalog, in identifier order.
async fn cluster_list(
    service: &Service,
    cluster: &crate::cluster::ClusterNode,
    tenant: &TenantId,
    after: Option<GraphId>,
    limit: usize,
) -> Response {
    let scope = crate::cluster::cluster_tenant(tenant);
    let after = after.map(|id| crate::cluster::cluster_graph(&id));
    let page = match cluster.list(scope, after, limit).await {
        Ok(page) => page,
        Err(error) => {
            tracing::warn!(%error, "the cluster catalog cannot be listed");
            return crate::cluster::owner_unavailable();
        }
    };
    let body = GraphList {
        graphs: page
            .entries
            .iter()
            .filter(|entry| entry.value.state != knotrel_cluster::GraphState::Deleting)
            .filter_map(|entry| {
                let parts = catalog_parts(service, tenant, &entry.value)?;
                let (id, status, record, residence) = parts;
                let resource = GraphResource::new(&id, tenant, status, record, residence);
                Some(resource.replicated_as(&entry.value))
            })
            .collect(),
        next_after: page.next_after.map(|id| id.as_str().to_owned()),
    };
    let mut response = Json(body).into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// How often a cluster record update or deletion is retried when the
/// catalog entry changed between its read and its transaction.
const CATALOG_ATTEMPTS: usize = 3;

/// The answer to a failed catalog transaction of a resource route.
pub(crate) fn catalog_failure(error: &knotrel_cluster::ControlPlaneError, what: &str) -> Response {
    use knotrel_cluster::{Conflict, ControlPlaneError};
    match error {
        ControlPlaneError::Conflict(Conflict::GraphNotFound | Conflict::GraphState { .. }) => {
            not_found()
        }
        error if !error.may_have_applied() => {
            tracing::warn!(%error, "graph {what} refused: the cluster catalog cannot be reached");
            crate::cluster::owner_unavailable()
        }
        error => {
            tracing::error!(%error, "graph {what}: the outcome is unknown");
            unavailable(&format!("graph {what} failed"))
        }
    }
}

/// The answer to a catalog write that control-plane layout 2 lets only
/// the graph's designated writer make (its holder: [ADR 0037] decision 2):
/// 421 `graph_not_owned` with the owner hint, so the client repeats the
/// request there, or the 503 or 404 answers of [`crate::cluster::answer`].
/// The write changed nothing.
///
/// [ADR 0037]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0037-per-node-write-isolation.md
async fn not_the_writer(
    cluster: &crate::cluster::ClusterNode,
    tenant: &TenantId,
    graph: &knotrel_cluster::GraphId,
) -> Response {
    let located = cluster.locate(graph).await;
    crate::cluster::answer(
        located,
        &crate::cluster::cluster_tenant(tenant),
        cluster.cutover(),
    )
    // The catalog names this node, which holds no claim now, or another
    // node that is not registered.
    .unwrap_or_else(crate::cluster::owner_unavailable)
}

/// `PATCH /v1/graphs/{graph_id}` in cluster mode: a transaction on the
/// catalog entry, guarded by its revision, served by any node on layout 1
/// and by the graph's owner on layout 2 (421 elsewhere).
async fn cluster_update(
    service: &Service,
    cluster: &crate::cluster::ClusterNode,
    tenant: &TenantId,
    id: &str,
    precondition: &Precondition,
    patch: &RecordPatch,
) -> Response {
    for _ in 0..CATALOG_ATTEMPTS {
        let (graph, entry) = match catalogued(cluster, tenant, id).await {
            Ok(found) => found,
            Err(response) => return *response,
        };
        let Some(decoded) = crate::cluster::decode_record(&entry.value.record) else {
            return catalog_resource(service, tenant, &entry, StatusCode::OK);
        };
        if precondition.expected(decoded.record.revision()).is_err() {
            return precondition_failed();
        }
        let mut next = decoded.record.clone();
        match next.apply(patch) {
            Ok(true) => {}
            Ok(false) => return catalog_resource(service, tenant, &entry, StatusCode::OK),
            Err(error) => return record_error(error),
        }
        let residency = if decoded.bounded {
            Residency::Bounded
        } else {
            Residency::Resident
        };
        let encoded = crate::cluster::encode_record(&next, residency);
        match cluster
            .update_record(graph.clone(), entry.revision, encoded)
            .await
        {
            Ok(updated) => {
                tracing::info!(
                    event = "graph_updated",
                    graph_id = id,
                    revision = next.revision(),
                    "graph resource changed"
                );
                return catalog_resource(service, tenant, &updated, StatusCode::OK);
            }
            Err(knotrel_cluster::ControlPlaneError::Conflict(
                knotrel_cluster::Conflict::RevisionMismatch { .. },
            )) => {}
            Err(knotrel_cluster::ControlPlaneError::Conflict(
                knotrel_cluster::Conflict::NotOwner { .. },
            )) => return not_the_writer(cluster, tenant, &graph).await,
            Err(error) => return catalog_failure(&error, "update"),
        }
    }
    unavailable("graph update failed: the record kept changing; retry")
}

/// `DELETE /v1/graphs/{graph_id}` in cluster mode: the catalog entry is
/// marked `Deleting` by any node (by the owner alone on layout 2, which
/// answers 421 elsewhere), and the owner completes the deletion
/// (ADR 0027 decision 6). On the owner the graph is deleted here (204, or
/// 202 while it drains); elsewhere the answer is 202, unless no node holds
/// the graph, in which case the entry is removed here (ADR 0031 decision
/// 4) and the answer is 204.
async fn cluster_delete(
    service: &Service,
    graphs: &Graphs,
    cluster: &crate::cluster::ClusterNode,
    tenant: &TenantId,
    id: &str,
    precondition: &Precondition,
) -> Response {
    use knotrel_cluster::{Conflict, ControlPlaneError};
    for _ in 0..CATALOG_ATTEMPTS {
        let (graph, entry) = match catalogued(cluster, tenant, id).await {
            Ok(found) => found,
            Err(response) => return *response,
        };
        let Some(decoded) = crate::cluster::decode_record(&entry.value.record) else {
            return catalog_resource(service, tenant, &entry, StatusCode::OK);
        };
        if precondition.expected(decoded.record.revision()).is_err() {
            return precondition_failed();
        }
        let marked = match cluster.mark_deleting(graph.clone(), entry.revision).await {
            Ok(marked) => marked,
            Err(ControlPlaneError::Conflict(Conflict::RevisionMismatch { .. })) => continue,
            // A deletion during a move waits for the move to end (aborting
            // it first is planned with the moves).
            Err(ControlPlaneError::Conflict(Conflict::MigrationOpen)) => {
                return crate::cluster::moving(cluster.cutover());
            }
            Err(ControlPlaneError::Conflict(Conflict::NotOwner { .. })) => {
                return not_the_writer(cluster, tenant, &graph).await;
            }
            Err(error) => return catalog_failure(&error, "deletion"),
        };
        let local = GraphId::parse(id)
            .ok()
            .and_then(|local| service.runtime().get(tenant, &local).ok());
        if let Some(handle) = local {
            let response =
                delete_local(service, graphs, tenant.clone(), handle, Precondition::None).await;
            if let Err(error) = cluster.remove(graph, marked.revision).await {
                tracing::warn!(%error, graph_id = id, "the deleted graph's catalog entry was not removed");
            }
            return response;
        }
        tracing::info!(
            event = "graph_deleted",
            graph_id = id,
            "graph resource changed"
        );
        if matches!(cluster.is_claimed(graph.clone()).await, Ok(false))
            && cluster.remove(graph, marked.revision).await.is_ok()
        {
            return StatusCode::NO_CONTENT.into_response();
        }
        return (StatusCode::ACCEPTED, Json(Deleting { status: "deleting" })).into_response();
    }
    unavailable("graph deletion failed: the record kept changing; retry")
}

/// Completes, on this node, a deletion another node marked in the catalog:
/// deletes the local graph (draining in the background) and removes the
/// catalog entry with this node's claim.
pub(crate) async fn complete_cluster_deletion(
    service: &Service,
    graphs: &Graphs,
    entry: &knotrel_cluster::Versioned<knotrel_cluster::CatalogEntry>,
) {
    let cluster = service
        .cluster()
        .expect("only a node in cluster mode completes catalog deletions");
    let id = entry.value.graph.as_str();
    let tenant = crate::cluster::runtime_tenant(&entry.value.tenant);
    if let Ok(local) = GraphId::parse(id)
        && let Ok(handle) = service.runtime().get(&tenant, &local)
    {
        let _ = delete_local(service, graphs, tenant, handle, Precondition::None).await;
    }
    if let Err(error) = cluster
        .remove(entry.value.graph.clone(), entry.revision)
        .await
    {
        tracing::warn!(%error, graph_id = id, "the deleted graph's catalog entry was not removed");
    }
}

/// Finishes `graph`, a creation placed on this node ([ADR 0030] decision
/// 2), unless it is already being finished or no longer awaits this node:
/// reserves its memory, claims it at epoch 1, publishes it in the local
/// catalog (a durable graph's empty log included) and confirms it. A
/// creation this node cannot take (its local limits, memory or an
/// unreadable record) is abandoned, and the receiving node answers 503; a
/// failed claim or confirmation is only logged.
///
/// [ADR 0030]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0030-graph-creation-in-cluster-mode.md
pub(crate) async fn finish_cluster_creation(
    service: &Service,
    graphs: &Arc<Graphs>,
    graph: knotrel_cluster::GraphId,
) {
    let cluster = service
        .cluster()
        .expect("only a node in cluster mode finishes creations")
        .clone();
    let Some(_creating) = cluster.begin_creation(graph.as_str()) else {
        return;
    };
    // Read again under the guard: a creation finished or deleted meanwhile
    // is left alone.
    let entry = match cluster.entry(graph.clone()).await {
        Ok(Some(entry)) if is_unfinished(service, &cluster, &entry.value) => entry.value,
        Ok(_) => return,
        Err(error) => {
            tracing::debug!(%error, graph_id = graph.as_str(), "a placed creation cannot be read");
            return;
        }
    };
    // A graph that entered the catalog with its content ([`enter_catalog`])
    // and was interrupted: this node's recovery adopts the copy it has.
    if GraphId::parse(graph.as_str()).is_ok_and(|id| cluster.data_dir().catalog().contains(&id)) {
        return;
    }
    let tenant = crate::cluster::runtime_tenant(&entry.tenant);
    let (Ok(id), Some((engine, kind, residency, record))) =
        (GraphId::parse(graph.as_str()), placed_graph(&entry.record))
    else {
        tracing::error!(
            graph_id = graph.as_str(),
            "a placed creation's record cannot be read"
        );
        cluster.abandon(&graph).await;
        return;
    };
    let bytes = crate::residency::creation_bytes(&graphs.config, engine);
    let Ok(reservation) = crate::residency::reserve(service, &tenant, None, bytes) else {
        tracing::warn!(
            graph_id = graph.as_str(),
            "a placed creation does not fit this node's memory budget"
        );
        cluster.abandon(&graph).await;
        return;
    };
    let epoch = match cluster.claim(&tenant, &graph, entry.epoch).await {
        Ok(epoch) => epoch,
        Err(error) => {
            tracing::warn!(%error, graph_id = graph.as_str(), "a placed creation could not be claimed");
            return;
        }
    };
    let data_dir = Arc::clone(
        graphs
            .data_dir
            .as_ref()
            .expect("cluster mode requires a data directory"),
    );
    let (service_now, graphs_now, tenant_now) =
        (service.clone(), Arc::clone(graphs), tenant.clone());
    let replicated = entry.replica_set.is_some();
    let cluster_now = cluster.clone();
    let published = joined(
        tokio::task::spawn_blocking(move || {
            let _reservation = reservation;
            let catalogued = CataloguedGraph::new(
                data_dir.catalog().layout(),
                id,
                tenant_now.clone(),
                kind,
                residency,
                record.clone(),
            )
            .expect("placed_graph returns catalogued kinds only");
            let loading = service_now
                .runtime()
                .register_catalogued(&catalogued, graphs_now.limits)
                .map_err(|error| error.to_string())?;
            if replicated {
                withhold_new(&service_now, &cluster_now, &tenant_now, loading.id());
            }
            let catalog = data_dir.catalog();
            let mut txn = catalog.transaction();
            if !txn.has_room() {
                return Err("the server's limit of persisted graphs is reached".to_owned());
            }
            publish_catalogued(
                &service_now,
                &graphs_now,
                &data_dir,
                &mut txn,
                loading,
                None,
                Catalogued {
                    tenant: &tenant_now,
                    engine,
                    kind,
                    residency,
                    record,
                },
            )
            .map(drop)
            .map_err(|_| "the local catalog was not published".to_owned())
        })
        .await,
    );
    if let Err(reason) = published {
        tracing::warn!(
            graph_id = graph.as_str(),
            reason,
            "this node cannot create a placed graph"
        );
        cluster.forget(graph.as_str());
        cluster.leading().not_created(&graph);
        cluster.abandon(&graph).await;
        return;
    }
    if replicated {
        cluster.leading().claimed_knowing(&graph, epoch, None);
    }
    match cluster.confirm(graph.clone(), epoch).await {
        Ok(()) => tracing::info!(
            event = "graph_created",
            graph_id = graph.as_str(),
            persistence = kind.persistence().as_str(),
            epoch = epoch.get(),
            "graph resource changed"
        ),
        Err(error) => {
            tracing::error!(%error, graph_id = graph.as_str(), "a placed creation was not confirmed");
        }
    }
}

/// Whether `entry` is a creation on this node that is still to be finished:
/// nobody claimed it, or the first claim ended, with the process that made it,
/// before there was a copy. Such a graph was never confirmed to anyone.
pub(crate) fn is_unfinished(
    service: &Service,
    cluster: &crate::cluster::ClusterNode,
    entry: &knotrel_cluster::CatalogEntry,
) -> bool {
    if cluster.awaits_here(entry) {
        return true;
    }
    let first_claim = entry.state == knotrel_cluster::GraphState::Loading
        && entry.epoch == knotrel_cluster::Epoch::new(1)
        && cluster.owns_entry(entry);
    let tenant = crate::cluster::runtime_tenant(&entry.tenant);
    first_claim
        && placed_graph(&entry.record).is_some()
        && GraphId::parse(entry.graph.as_str()).is_ok_and(|id| {
            !cluster.data_dir().catalog().contains(&id)
                && service.runtime().get(&tenant, &id).is_err()
        })
}

/// The engine, kind, residency and record of a placed creation, from its
/// catalog record; `None` for a record this node cannot create (unreadable,
/// or not persisted).
fn placed_graph(text: &str) -> Option<(EngineConfig, GraphKind, Residency, GraphRecord)> {
    let decoded = crate::cluster::decode_record(text)?;
    let record = decoded.record;
    let engine = crate::persistence::engine_from_token(record.engine()?)?;
    let authority = match record.mode()? {
        mode if mode == ServerMode::Standalone.as_str() => Authority::Direct,
        mode if mode == ServerMode::SourceManaged.as_str() => Authority::External,
        mode if mode == crate::durable::MODE => Authority::Knotrel,
        _ => return None,
    };
    let persistence = Persistence::parse(record.persistence()?)?;
    let kind = GraphKind::new(authority, persistence)
        .ok()
        .filter(|kind| kind.is_catalogued())?;
    let residency = if decoded.bounded {
        Residency::Bounded
    } else {
        Residency::Resident
    };
    Some((engine, kind, residency, record))
}

/// Deletes the registered local copy `handle` of `tenant`, which no claim
/// covers (a copy kept without serving it), at an operator's request: 204,
/// or 202 while admitted work drains.
pub(crate) async fn delete_copy(
    service: &Service,
    graphs: &Graphs,
    tenant: TenantId,
    handle: knotrel_runtime::GraphHandle<GraphState>,
) -> Response {
    delete_local(service, graphs, tenant, handle, Precondition::None).await
}

/// Deletes the local copy of `id` of `tenant` that this node handed over:
/// the source of a committed move, once its claim is released and the new
/// owner claimed the graph ([ADR 0028] decision 6). Only the catalog's record of that commit leads here, never
/// a missing entry. Admitted work, reads of the quarantined copy included,
/// is waited for without a bound. A failure is logged: the copy then stays
/// quarantined, and startup finishes a deletion already published.
///
/// [ADR 0028]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md
pub(crate) async fn remove_handed_over(service: &Service, tenant: TenantId, id: GraphId) {
    let cluster = service
        .cluster()
        .expect("only a node in cluster mode hands a graph over")
        .clone();
    let data_dir = Arc::clone(cluster.data_dir());
    let blocking = {
        let (service, data_dir, id) = (service.clone(), Arc::clone(&data_dir), id.clone());
        move || match service.runtime().get(&tenant, &id) {
            Ok(handle) => {
                let none = Precondition::None;
                match delete_with_data_dir(&service, &data_dir, &tenant, handle, &none) {
                    Ok((deletion, _)) => deletion.map(Some).map_err(|error| error.to_string()),
                    Err(_) => Err("the catalog was not published".to_owned()),
                }
            }
            // Not registered: a copy an earlier process quarantined.
            Err(_) => match cluster.purge_unloaded(&id) {
                Ok(()) | Err(knotrel_runtime::CatalogWriteError::NotCatalogued) => Ok(None),
                Err(error) => Err(error.to_string()),
            },
        }
    };
    match joined(tokio::task::spawn_blocking(blocking).await) {
        Ok(Some(deletion)) => finish_deletion(Arc::new(deletion), data_dir, id.clone()).await,
        Ok(None) => {}
        Err(error) => {
            tracing::error!(graph_id = id.as_str(), %error, "the handed-over copy was not deleted; it stays quarantined");
            return;
        }
    }
    tracing::info!(
        event = "graph_deleted",
        graph_id = id.as_str(),
        "the moved graph's copy on its old owner is deleted"
    );
}

/// The response to a refused creation: the tenant's quota (409), or no
/// identifier could be generated (503, logged).
pub(crate) fn creation_failure(error: CreateError) -> Response {
    if error == CreateError::TenantQuota {
        return error_response(
            StatusCode::CONFLICT,
            ErrorCode::GraphQuotaExceeded,
            "the tenant's graph quota is reached".into(),
        );
    }
    tracing::error!(%error, "graph creation failed");
    error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorCode::Unavailable,
        "graph creation failed".into(),
    )
}

/// The response to a refused record update. `NotFound` happens when the
/// graph is deleted between the lookup and the update.
fn update_failure(error: UpdateError) -> Response {
    match error {
        UpdateError::Invalid(error) => record_error(error),
        UpdateError::RevisionMismatch => precondition_failed(),
        _ => not_found(),
    }
}

/// The response to a refused deletion. `RevisionMismatch` happens when the
/// record changes between the precondition check and the deletion.
fn delete_failure(error: DeleteError) -> Response {
    match error {
        DeleteError::RevisionMismatch => precondition_failed(),
        _ => not_found(),
    }
}

/// 204 once the graph is removed, 202 while admitted work still drains.
fn drain_response(outcome: DrainOutcome) -> Response {
    match outcome {
        DrainOutcome::Drained => StatusCode::NO_CONTENT.into_response(),
        _ => (StatusCode::ACCEPTED, Json(Deleting { status: "deleting" })).into_response(),
    }
}

#[derive(Serialize)]
struct Deleting {
    status: &'static str,
}

/// `DELETE /v1/graphs/{graph_id}`: refuses new work at once, then waits a
/// bounded time for admitted work (204 when removed, 202 while draining).
pub(crate) async fn delete(
    State(service): State<Service>,
    Extension(graphs): Extension<Arc<Graphs>>,
    grant: Option<Extension<Grant>>,
    Path(id): Path<String>,
    query: Result<Query<ScopeQuery>, axum::extract::rejection::QueryRejection>,
    headers: HeaderMap,
) -> Response {
    let Ok(Query(query)) = query else {
        return invalid("the only query parameter is tenant, at most once");
    };
    let tenant = match graph_scope(
        grant.as_deref(),
        query.tenant.as_deref(),
        Action::GraphAdmin,
    ) {
        Ok(tenant) => tenant,
        Err(error) => return scope_error(error),
    };
    let precondition = Precondition::parse(&headers);
    if let Some(cluster) = service.cluster() {
        return cluster_delete(&service, &graphs, cluster, &tenant, &id, &precondition).await;
    }
    let Some(handle) = graph_id(&id).and_then(|id| service.runtime().get(&tenant, &id).ok()) else {
        return not_found();
    };
    delete_local(&service, &graphs, tenant, handle, precondition).await
}

/// Deletes a graph of this node: refuses new work at once, then waits a
/// bounded time for admitted work (204 when removed, 202 while draining).
async fn delete_local(
    service: &Service,
    graphs: &Graphs,
    tenant: TenantId,
    handle: knotrel_runtime::GraphHandle<GraphState>,
    precondition: Precondition,
) -> Response {
    let id = handle.id().clone();
    let (deletion, catalogued) = match graphs.data_dir.clone() {
        None => {
            let current = handle.record().revision();
            // Our own pin must not hold up the drain.
            drop(handle);
            let deletion = match precondition.expected(current) {
                Err(()) => return precondition_failed(),
                Ok(None) => service.runtime().delete(&tenant, &id),
                Ok(Some(revision)) => service.runtime().delete_at_revision(&tenant, &id, revision),
            };
            (deletion, None)
        }
        Some(data_dir) => {
            let service = service.clone();
            let catalog = Arc::clone(&data_dir);
            let started = joined(
                tokio::task::spawn_blocking(move || {
                    delete_with_data_dir(&service, &catalog, &tenant, handle, &precondition)
                })
                .await,
            );
            match started {
                Ok((deletion, catalogued)) => (deletion, catalogued.then_some(data_dir)),
                Err(response) => return *response,
            }
        }
    };
    match deletion {
        Ok(deletion) => drain(graphs, &id, deletion, catalogued).await,
        // Only a concurrent deletion or record change gets here.
        Err(error) => delete_failure(error),
    }
}

/// Starts a deletion with a data directory. Blocking. A catalogued graph's
/// deletion is durable once the catalog marking it `deleting` is published,
/// before the graph is deleted in memory (ADR 0022 decision 2). Returns the
/// runtime's deletion outcome and whether the graph is catalogued.
fn delete_with_data_dir(
    service: &Service,
    data_dir: &DataDir,
    tenant: &TenantId,
    handle: knotrel_runtime::GraphHandle<GraphState>,
    precondition: &Precondition,
) -> Result<(Result<knotrel_runtime::Deletion, DeleteError>, bool), Box<Response>> {
    let mut txn = data_dir.catalog().transaction();
    let id = handle.id().clone();
    let current = handle.record().revision();
    // Our own pin must not hold up the drain.
    drop(handle);
    let expected = precondition
        .expected(current)
        .map_err(|()| Box::new(precondition_failed()))?;
    let catalogued = txn.graph(&id).is_some();
    if catalogued && let Err(error) = txn.publish_deleting(&id) {
        tracing::error!(%error, graph_id = id.as_str(), "graph deletion failed: the catalog was not published");
        return Err(Box::new(unavailable("graph deletion failed")));
    }
    let deletion = match expected {
        // Under the transaction a catalogued record cannot change.
        Some(revision) if !catalogued => {
            service.runtime().delete_at_revision(tenant, &id, revision)
        }
        _ => service.runtime().delete(tenant, &id),
    };
    if deletion.is_ok()
        && let Some(loader) = &service.loader
    {
        loader.forget(&id);
    }
    drop(txn);
    Ok((deletion, catalogued))
}

/// Waits a bounded time for the deleted graph's admitted work (204 when
/// removed, 202 while draining). For a catalogued graph, the files and the
/// catalog entry are removed once it is drained: before the 204, or in the
/// background after a 202. A failure there is logged; startup finishes it.
async fn drain(
    graphs: &Graphs,
    id: &GraphId,
    deletion: knotrel_runtime::Deletion,
    catalogued: Option<Arc<DataDir>>,
) -> Response {
    tracing::info!(
        event = "graph_deleted",
        graph_id = id.as_str(),
        "graph resource changed"
    );
    let wait = graphs.delete_wait;
    let deletion = Arc::new(deletion);
    let waiting = Arc::clone(&deletion);
    // A runtime shutting down cancels the wait; startup finishes a
    // catalogued deletion.
    let outcome = tokio::task::spawn_blocking(move || waiting.wait_timeout(wait))
        .await
        .unwrap_or(DrainOutcome::StillDraining);
    if let Some(data_dir) = catalogued {
        // After a 202 the removal finishes in the background.
        let finishing = tokio::spawn(finish_deletion(deletion, data_dir, id.clone()));
        if outcome == DrainOutcome::Drained {
            joined(finishing.await);
        }
    }
    drain_response(outcome)
}

/// Removes the files of `id`, a catalogued graph whose deletion is
/// published, once `deletion` drained. A failure is logged: startup
/// finishes it.
async fn finish_deletion(
    deletion: Arc<knotrel_runtime::Deletion>,
    data_dir: Arc<DataDir>,
    id: GraphId,
) {
    deletion.drained().await;
    let _ = tokio::task::spawn_blocking(move || {
        if let Err(error) = data_dir.catalog().transaction().finish_deletion(&id) {
            tracing::warn!(%error, graph_id = id.as_str(), "removing a deleted graph's files failed; startup finishes it");
        }
    })
    .await;
}

/// Seconds since the Unix epoch, or 0 if the clock is before it.
pub(crate) fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refused_catalog_creation_keeps_the_single_node_answers() {
        use knotrel_cluster::{Conflict, ControlPlaneError};
        let graph = knotrel_cluster::GraphId::new("g_0123456789abcdef0123456789abcdef").unwrap();
        for (error, status) in [
            (
                ControlPlaneError::Conflict(Conflict::CreationKeyReused { graph }),
                StatusCode::UNPROCESSABLE_ENTITY,
            ),
            (
                ControlPlaneError::Conflict(Conflict::CreationWindowFull),
                window_full().status(),
            ),
            (
                ControlPlaneError::Conflict(Conflict::TenantQuotaExceeded { limit: 1 }),
                creation_failure(CreateError::TenantQuota).status(),
            ),
            (
                ControlPlaneError::Unavailable("down".into()),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
            (
                ControlPlaneError::OutcomeUnknown("lost".into()),
                StatusCode::SERVICE_UNAVAILABLE,
            ),
        ] {
            assert_eq!(placement_failure(&error).status(), status, "{error}");
        }
    }

    #[test]
    fn create_body_reads_only_a_json_object() {
        // An object reads every member and `{}` takes every default (#267).
        let body: CreateBody =
            serde_json::from_str(r#"{"name":"billing","metadata":{"team":"payments"}}"#).unwrap();
        assert_eq!(body.name.as_deref(), Some("billing"));
        assert_eq!(body.metadata["team"], "payments");
        assert_eq!(
            serde_json::from_str::<CreateBody>("{}").unwrap(),
            CreateBody::default()
        );
        // Anything else names the expected shape; the object rules still hold.
        for refused in [
            "[]",
            "[null]",
            r#"["billing"]"#,
            "null",
            r#""billing""#,
            "1",
        ] {
            let error = serde_json::from_str::<CreateBody>(refused).unwrap_err();
            assert!(
                error.to_string().contains("expected a JSON object"),
                "{refused}: {error}"
            );
        }
        let unknown = serde_json::from_str::<CreateBody>(r#"{"id":"g_1"}"#).unwrap_err();
        assert!(unknown.to_string().contains("unknown field"), "{unknown}");
        let duplicate =
            serde_json::from_str::<CreateBody>(r#"{"name":"a","name":"b"}"#).unwrap_err();
        assert!(
            duplicate.to_string().contains("duplicate field"),
            "{duplicate}"
        );
    }

    #[test]
    fn rfc3339_matches_known_instants() {
        assert_eq!(rfc3339(0), "1970-01-01T00:00:00Z");
        assert_eq!(rfc3339(951_782_400), "2000-02-29T00:00:00Z");
        assert_eq!(rfc3339(1_764_497_700), "2025-11-30T10:15:00Z");
        assert_eq!(rfc3339(4_107_542_399), "2100-02-28T23:59:59Z");
        assert_eq!(rfc3339(u64::MAX), "9999-12-31T23:59:59Z");
    }

    #[test]
    fn preconditions_compare_strongly() {
        let parse = |value: &str| {
            let mut headers = HeaderMap::new();
            headers.insert(header::IF_MATCH, HeaderValue::from_str(value).unwrap());
            Precondition::parse(&headers)
        };
        assert!(matches!(
            Precondition::parse(&HeaderMap::new()).expected(3),
            Ok(None)
        ));
        assert!(matches!(parse("*").expected(3), Ok(None)));
        assert!(matches!(parse("\"3\"").expected(3), Ok(Some(3))));
        assert!(parse("\"2\"").expected(3).is_err());
        assert!(matches!(parse("\"2\", \"3\"").expected(3), Ok(Some(3))));
        assert!(parse("W/\"3\"").expected(3).is_err());
        assert!(parse("3").expected(3).is_err());
        assert!(parse("\"\"").expected(3).is_err());
    }

    #[test]
    fn idempotency_is_bounded_per_tenant_and_in_time() {
        let mut store = Idempotency::default();
        let tenant = TenantId::new("acme").unwrap();
        let start = Instant::now();
        for index in 0..=IDEMPOTENCY_KEYS_PER_TENANT {
            store.remember(
                tenant.clone(),
                Remembered {
                    key: format!("k{index}"),
                    request: CreateBody::default(),
                    graph: GraphId::generate().unwrap(),
                    at: start,
                },
            );
        }
        assert!(store.find(&tenant, "k0").is_none(), "oldest key evicted");
        assert!(store.find(&tenant, "k256").is_some());
        assert!(
            store
                .find(&TenantId::new("other").unwrap(), "k256")
                .is_none()
        );
        store.prune(start + IDEMPOTENCY_RETENTION + Duration::from_secs(1));
        assert!(store.tenants.is_empty());
    }

    #[test]
    fn merge_patch_maps_members() {
        let patch = merge_patch(serde_json::json!({
            "name": "n",
            "description": null,
            "metadata": {"a": "1", "b": null}
        }))
        .unwrap();
        assert_eq!(patch.name, Some(Some("n".into())));
        assert_eq!(patch.description, Some(None));
        assert_eq!(patch.metadata.get("b"), Some(&None));
        assert!(
            merge_patch(serde_json::json!({"metadata": null}))
                .unwrap()
                .clear_metadata
        );
        for bad in [
            serde_json::json!([]),
            serde_json::json!({"id": "x"}),
            serde_json::json!({"name": 5}),
            serde_json::json!({"metadata": "x"}),
            serde_json::json!({"metadata": {"a": 1}}),
        ] {
            assert!(merge_patch(bad).is_err());
        }
    }

    #[test]
    fn refusals_map_to_their_responses() {
        let status = |response: Response| response.status();
        assert_eq!(
            status(creation_failure(CreateError::TenantQuota)),
            StatusCode::CONFLICT
        );
        assert_eq!(
            status(creation_failure(CreateError::DefaultExists)),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            status(update_failure(UpdateError::NotFound)),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            status(update_failure(UpdateError::RevisionMismatch)),
            StatusCode::PRECONDITION_FAILED
        );
        assert_eq!(
            status(update_failure(UpdateError::Invalid(RecordError::Name))),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        assert_eq!(
            status(delete_failure(DeleteError::RevisionMismatch)),
            StatusCode::PRECONDITION_FAILED
        );
        assert_eq!(
            status(delete_failure(DeleteError::NotFound)),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            status(drain_response(DrainOutcome::Drained)),
            StatusCode::NO_CONTENT
        );
        assert_eq!(
            status(drain_response(DrainOutcome::StillDraining)),
            StatusCode::ACCEPTED
        );
    }

    #[test]
    fn statuses_have_wire_names() {
        assert_eq!(status_name(GraphStatus::Loading), "loading");
        assert_eq!(status_name(GraphStatus::Active), "active");
        assert_eq!(status_name(GraphStatus::Failed), "failed");
        assert_eq!(status_name(GraphStatus::Deleting), "deleting");
    }
}
