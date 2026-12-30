//! Backup and restore of catalogued graphs (experimental, new in 1.4,
//! [ADR 0021], #160).
//!
//! - `POST /v1/graphs/{graph_id}/backups` takes a backup of a durable
//!   (`knotrel/wal`) or `external/snapshot` graph into `KNOTREL_BACKUP_DIR`
//!   ([`knotrel_storage::backup::take_durable_backup`],
//!   [`knotrel_storage::backup::take_snapshot_backup`]). Writes continue
//!   while it runs; it ends at the durable position read when it started.
//! - `GET /v1/backups` and `GET /v1/backups/{backup_id}` describe the
//!   tenant's complete backups, read from their manifests.
//! - `POST /v1/backups/{backup_id}/restore` restores a backup into a new
//!   catalogued graph, with a new `GraphId` by default or the original one
//!   on request when the catalog does not hold it.
//! - `POST /v1/graphs/{graph_id}/replace` replaces a durable or
//!   `external/snapshot` graph's content with a backup of the same graph, in
//!   place ([`replace`](mod@replace)).
//!
//! Every route needs the `graph-admin` role. The tenant comes from the
//! principal, or from `?tenant=` with `tenant-admin` (ADR 0017). A backup
//! belongs to the tenant recorded in its manifest: another tenant's backup
//! answers the same 404 as a missing one. Routes name backups by ID inside
//! the backup directory and never take a filesystem path.
//!
//! # Restore protocol
//!
//! 1. The manifest is read and the tenant checked; nothing is written for a
//!    refused request.
//! 2. The graph is registered as loading under its new (or original)
//!    identifier: the tenant's graph quota is checked here.
//! 3. The backup is verified completely, then materialized into
//!    `graphs/<graph_id>/` ([`knotrel_storage::backup::materialize_durable_backup`],
//!    [`knotrel_storage::backup::materialize_snapshot_backup`]), and the
//!    graph's state is built by the ordinary recovery path: a durable
//!    graph replays its records and checks every logged outcome; a snapshot
//!    graph is restored `catching_up`, ready only after its feeder's
//!    barrier. A corrupt or incompatible backup is refused here, and the
//!    directory removed.
//! 4. The catalog is published with the new record (and the creation entry
//!    of an `Idempotency-Key`): the restore's durability point, as for any
//!    creation (ADR 0022). A crash before it leaves an uncatalogued
//!    directory, which startup removes; a crash after it leaves a complete
//!    graph. Nothing is ever half-published.
//!
//! At most one backup (or replace) runs per graph at a time; another answers
//! 409 `backup_in_progress`.
//!
//! [ADR 0021]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0021-backup-restore-and-format-upgrade.md

#![allow(
    clippy::result_large_err,
    reason = "the error is the finished HTTP response, built once on a refusal path"
)]

use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;

use axum::{
    Extension, Json,
    body::Bytes,
    extract::{Path as UrlPath, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
};
use knotrel_runtime::{
    Authority, CataloguedGraph, CreateError, CreationKey, GraphId, GraphKind, GraphRecord,
    Persistence, RecordPatch, Residency, TenantId,
};
use knotrel_storage::backup::{
    BackupError, BackupGraphRecord, BackupKind, BackupManifest, BackupRequest, BackupStorage,
    FoundBackup, RestoreReport, RestoreTarget, check_backup_id, checkpoint_base,
    materialize_durable_backup,
};
use knotrel_storage::catalog::CreationDecision;
use knotrel_storage::wal::{LocalLogOptions, LocalLogStore};
use knotrel_storage::{ImageLimits, LocalStore, LocalStoreOptions, StoreError};
use parking_lot::Mutex;
use prometheus_client::metrics::{counter::Counter, family::Family, gauge::Gauge};
use prometheus_client::registry::Registry;
use serde::{Deserialize, Serialize};

use crate::ServerConfig;
use crate::api::{ErrorCode, error_response};
use crate::auth::{Action, Grant, graph_scope};
use crate::graphs::{
    GraphResource, Graphs, ScopeQuery, creation_failure, graph_id, invalid, joined, key_reused,
    not_found, scope_error, server_graph_limit, unavailable, window_full,
};
use crate::service::{GraphState, Service};

pub(crate) mod discovery;
pub(crate) mod replace;
mod share;
pub(crate) use replace::replace;
pub(crate) use share::{Share, resolve as resolve_share};

/// Default number of backups in a `GET /v1/backups` page.
const DEFAULT_LIMIT: usize = 100;
/// Largest `limit` of `GET /v1/backups`.
const MAX_LIMIT: usize = 1000;
/// The version written into every manifest.
const WRITER_VERSION: &str = env!("CARGO_PKG_VERSION");

/// The operation label of the backup metrics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Operation {
    /// `POST /v1/graphs/{graph_id}/backups`.
    Backup,
    /// `POST /v1/backups/{backup_id}/restore`.
    Restore,
    /// `POST /v1/graphs/{graph_id}/replace`.
    Replace,
}

impl Operation {
    const ALL: [Self; 3] = [Self::Backup, Self::Restore, Self::Replace];

    fn label(self) -> &'static str {
        match self {
            Self::Backup => "backup",
            Self::Restore => "restore",
            Self::Replace => "replace",
        }
    }
}

/// The outcome label of the backup metrics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// Done: the backup is published, or the graph is restored or replaced.
    Success,
    /// Refused before anything was published: a corrupt, incomplete or
    /// incompatible backup, a taken identifier, a quota.
    Refused,
    /// Failed on I/O or an internal error; nothing was published.
    Failure,
}

impl Outcome {
    const ALL: [Self; 3] = [Self::Success, Self::Refused, Self::Failure];

    fn label(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::Refused => "refused",
            Self::Failure => "failure",
        }
    }
}

type Labels = [(&'static str, &'static str); 2];
type OperationLabel = [(&'static str, &'static str); 1];

/// The backup metric families: every series is created up front, so the
/// label sets are bounded (3 operations × 3 outcomes) and carry no graph,
/// tenant or backup identifier.
#[derive(Debug, Default)]
struct BackupMetrics {
    operations: Family<Labels, Counter>,
    bytes: Family<OperationLabel, Counter>,
    records: Family<OperationLabel, Counter>,
    seconds: Family<OperationLabel, Counter<f64>>,
    last_success: Gauge<f64, std::sync::atomic::AtomicU64>,
}

impl BackupMetrics {
    fn new() -> Self {
        let metrics = Self::default();
        for operation in Operation::ALL {
            for outcome in Outcome::ALL {
                let _ = metrics.operations.get_or_create(&[
                    ("operation", operation.label()),
                    ("outcome", outcome.label()),
                ]);
            }
            let label = [("operation", operation.label())];
            let _ = metrics.bytes.get_or_create(&label);
            let _ = metrics.records.get_or_create(&label);
            let _ = metrics.seconds.get_or_create(&label);
        }
        metrics
    }
}

/// The backup directory and the per-graph job marks, shared by the backup
/// routes.
#[derive(Debug)]
pub(crate) struct Backups {
    /// `KNOTREL_BACKUP_DIR`, resolved; `None` disables the routes.
    share: Option<Share>,
    /// Graphs with a backup, replace or import running.
    jobs: Mutex<HashSet<GraphId>>,
    /// Whether cluster-scope discovery is enabled ([`discovery`]): only
    /// with internal mutual TLS (ADR 0046).
    discovery: bool,
    metrics: BackupMetrics,
}

impl Backups {
    pub(crate) fn new(config: &ServerConfig) -> Self {
        Self {
            share: config.backup_share().cloned(),
            jobs: Mutex::new(HashSet::new()),
            discovery: config
                .cluster()
                .is_some_and(crate::ClusterSettings::backup_discovery),
            metrics: BackupMetrics::new(),
        }
    }

    /// Registers the backup metric families, present only with a backup
    /// directory.
    pub(crate) fn register(&self, registry: &mut Registry) {
        if self.share.is_none() {
            return;
        }
        let metrics = &self.metrics;
        registry.register(
            "knotrel_backup_operations",
            "Backup, restore and replace requests that reached the backup directory, by operation and outcome: success once the backup's manifest or the restored graph is published, refused when the backup or the request was refused before anything was published (corrupt, incomplete or incompatible backup, identifier taken, quota), failure on an I/O or internal error (nothing published); present only with KNOTREL_BACKUP_DIR",
            metrics.operations.clone(),
        );
        registry.register(
            "knotrel_backup_bytes",
            "Bytes written by successful backups, and bytes read from backup sets (verification and copy) by successful restores and replaces; present only with KNOTREL_BACKUP_DIR",
            metrics.bytes.clone(),
        );
        registry.register(
            "knotrel_backup_records",
            "Log records copied by successful backups, and replayed by successful restores and replaces; present only with KNOTREL_BACKUP_DIR",
            metrics.records.clone(),
        );
        registry.register(
            "knotrel_backup_duration_seconds",
            "Total wall time of successful operations, by operation (divide by the success count for a mean); present only with KNOTREL_BACKUP_DIR",
            metrics.seconds.clone(),
        );
        registry.register(
            "knotrel_backup_last_success_timestamp_seconds",
            "Wall-clock time (Unix seconds) at which the last backup was published, 0 before the first since the server started; present only with KNOTREL_BACKUP_DIR",
            metrics.last_success.clone(),
        );
    }

    /// Counts one operation.
    pub(crate) fn observe(
        &self,
        operation: Operation,
        outcome: Outcome,
        bytes: u64,
        records: u64,
        started: Instant,
    ) {
        let metrics = &self.metrics;
        metrics
            .operations
            .get_or_create(&[
                ("operation", operation.label()),
                ("outcome", outcome.label()),
            ])
            .inc();
        if outcome != Outcome::Success {
            return;
        }
        let label = [("operation", operation.label())];
        metrics.bytes.get_or_create(&label).inc_by(bytes);
        metrics.records.get_or_create(&label).inc_by(records);
        metrics
            .seconds
            .get_or_create(&label)
            .inc_by(started.elapsed().as_secs_f64());
        if operation == Operation::Backup {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0.0, |elapsed| elapsed.as_secs_f64());
            metrics.last_success.set(now);
        }
    }

    /// The backup directory, or the 409 `backups_disabled` response.
    pub(crate) fn share(&self) -> Result<&Share, Response> {
        self.share.as_ref().ok_or_else(|| {
            error_response(
                StatusCode::CONFLICT,
                ErrorCode::BackupsDisabled,
                "backups are disabled: KNOTREL_BACKUP_DIR is not set".into(),
            )
        })
    }

    /// Marks a backup, replace or import of `id` as running, or answers 409
    /// `backup_in_progress`. The mark is cleared when the guard drops.
    pub(crate) fn begin(self: &Arc<Self>, id: &GraphId) -> Result<JobMark, Response> {
        if self.jobs.lock().insert(id.clone()) {
            Ok(JobMark {
                backups: Arc::clone(self),
                id: id.clone(),
            })
        } else {
            Err(error_response(
                StatusCode::CONFLICT,
                ErrorCode::BackupInProgress,
                "a backup, replace or import of this graph is already running".into(),
            ))
        }
    }
}

/// The running mark of one backup, replace or import; dropping it clears it,
/// however the job ends.
#[derive(Debug)]
pub(crate) struct JobMark {
    backups: Arc<Backups>,
    id: GraphId,
}

impl Drop for JobMark {
    fn drop(&mut self) {
        self.backups.jobs.lock().remove(&self.id);
    }
}

/// The wire form of a backup. Also read back from another node's
/// internal listing ([`discovery`]).
#[derive(Serialize, Deserialize)]
pub(crate) struct BackupResource {
    object: String,
    backup_id: String,
    graph_id: String,
    tenant: Option<String>,
    kind: String,
    engine: String,
    checkpoint_position: String,
    end_position: String,
    completed_at: String,
    writer_version: String,
    files: usize,
    size_bytes: u64,
    /// The cluster node that holds the backup, in a cluster listing only
    /// (`GET /v1/backups?scope=cluster`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    node: Option<String>,
    /// Every cluster node that holds this same backup, in a cluster listing
    /// only: more than one when nodes share a backup directory or the set
    /// was copied (ADR 0054).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    nodes: Option<Vec<String>>,
}

impl BackupResource {
    pub(crate) fn new(manifest: &BackupManifest) -> Self {
        Self {
            object: "backup".into(),
            backup_id: manifest.backup_id.clone(),
            graph_id: manifest.record.graph_id.clone(),
            tenant: manifest.record.tenant_id.clone(),
            kind: kind_name(manifest.kind).into(),
            engine: manifest.record.engine.clone(),
            checkpoint_position: manifest.checkpoint_position.to_string(),
            end_position: manifest.end_position.to_string(),
            completed_at: crate::graphs::rfc3339(manifest.completed_at_ms / 1000),
            writer_version: manifest.writer_version.clone(),
            files: manifest.files.len(),
            size_bytes: manifest.files.iter().map(|file| file.length).sum(),
            node: None,
            nodes: None,
        }
    }
}

fn kind_name(kind: BackupKind) -> &'static str {
    match kind {
        BackupKind::Durable => "durable",
        _ => "external_snapshot",
    }
}

/// `POST /v1/graphs/{graph_id}/backups` response: the backup and what the
/// copy did.
#[derive(Serialize)]
struct BackupCreated {
    #[serde(flatten)]
    backup: BackupResource,
    records: u64,
    duration_ms: u64,
}

/// `POST /v1/graphs/{graph_id}/backups` body: everything optional.
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct CreateBody {
    backup_id: Option<String>,
}

/// `POST /v1/backups/{backup_id}/restore` body: everything optional.
#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct RestoreBody {
    #[serde(default)]
    keep_graph_id: bool,
}

/// Parses an optional JSON object body: empty means the default.
fn optional_body<T: Default + for<'de> Deserialize<'de>>(body: &Bytes) -> Result<T, Response> {
    if body.iter().all(u8::is_ascii_whitespace) {
        return Ok(T::default());
    }
    serde_json::from_slice(body).map_err(|error| invalid(format!("invalid request body: {error}")))
}

/// A refused or failed request: its response and metric outcome.
pub(crate) type Refusal = (Response, Outcome);

/// The outcome of a request refused before anything was published.
fn refused(response: Response) -> Refusal {
    (response, Outcome::Refused)
}

/// 503 `unavailable` for an I/O or internal failure, logged; nothing was
/// published.
fn failed(reason: impl std::fmt::Display) -> Refusal {
    tracing::error!(%reason, "backup operation failed; nothing was published");
    (unavailable("the backup operation failed"), Outcome::Failure)
}

/// The response to a refused or failed backup, restore or replace, and its
/// metric outcome.
pub(crate) fn backup_error(error: &BackupError) -> Refusal {
    let (status, code) = match error {
        BackupError::Incomplete => (StatusCode::CONFLICT, ErrorCode::BackupIncomplete),
        BackupError::CorruptManifest(_)
        | BackupError::MissingFile { .. }
        | BackupError::LengthMismatch { .. }
        | BackupError::DigestMismatch { .. }
        | BackupError::CorruptContent { .. }
        | BackupError::Store(StoreError::Corrupt(_)) => {
            (StatusCode::UNPROCESSABLE_ENTITY, ErrorCode::BackupCorrupt)
        }
        BackupError::UnsupportedVersion { .. }
        | BackupError::UnsupportedFileVersion { .. }
        | BackupError::NewerWriter { .. }
        | BackupError::Store(StoreError::UnsupportedVersion { .. }) => {
            (StatusCode::CONFLICT, ErrorCode::BackupUnsupportedVersion)
        }
        BackupError::InvalidManifest(_) | BackupError::Store(StoreError::LimitExceeded { .. }) => {
            (StatusCode::CONFLICT, ErrorCode::BackupUnsupported)
        }
        BackupError::InvalidBackupId => return refused(invalid(error.to_string())),
        BackupError::AlreadyExists => (StatusCode::CONFLICT, ErrorCode::BackupExists),
        BackupError::Io {
            kind: std::io::ErrorKind::TimedOut,
            ..
        } => {
            tracing::error!(%error, "the backup directory did not answer in time");
            return (unavailable(STALLED), Outcome::Failure);
        }
        BackupError::NothingToBackUp => (StatusCode::CONFLICT, ErrorCode::NothingToBackUp),
        // The graph's snapshot store is locked by a snapshot being published.
        BackupError::Store(StoreError::Locked) => {
            let message = "a snapshot of this graph is being taken".into();
            return refused(error_response(
                StatusCode::CONFLICT,
                ErrorCode::SnapshotInProgress,
                message,
            ));
        }
        _ => return failed(error),
    };
    refused(error_response(status, code, error.to_string()))
}

/// The message of a 503 after the backup directory stopped answering.
const STALLED: &str = "the backup directory did not answer in time; a backup being taken may still \
                       have been published: read it by its backup_id before retrying";

/// [`backup_error`] of an owned error, for `map_err`.
fn backup_refusal(error: BackupError) -> Refusal {
    backup_error(&error)
}

/// 404 `backup_not_found`.
fn backup_not_found() -> Response {
    error_response(
        StatusCode::NOT_FOUND,
        ErrorCode::BackupNotFound,
        "backup not found".into(),
    )
}

/// 422 for a query string with other parameters than the route's.
fn scope_only<E>(_: E) -> Response {
    invalid("the only query parameter is tenant, at most once")
}

/// The tenant recorded in a backup's manifest.
fn backup_tenant(record: &BackupGraphRecord) -> Option<TenantId> {
    match &record.tenant_id {
        None => Some(TenantId::local_default()),
        Some(name) => TenantId::new(name.clone()).ok(),
    }
}

/// Reads the manifest of backup `backup_id` of `tenant`. A missing backup,
/// a malformed ID and another tenant's backup are all 404.
fn tenant_manifest(
    storage: &BackupStorage,
    backup_id: &str,
    tenant: &TenantId,
) -> Result<BackupManifest, Response> {
    storage
        .find(backup_id, &|manifest| {
            backup_tenant(&manifest.record).as_ref() == Some(tenant)
        })
        .map_err(|error| backup_error(&error).0)?
        .ok_or_else(backup_not_found)
}

/// The kind of backup a catalogued graph's record allows, if any.
fn backup_kind_of(record: &BackupGraphRecord) -> Option<BackupKind> {
    match (record.authority.as_str(), record.persistence.as_str()) {
        ("knotrel", "wal") => Some(BackupKind::Durable),
        ("external", "snapshot") => Some(BackupKind::ExternalSnapshot),
        _ => None,
    }
}

/// 409 `backup_unsupported` for a graph that cannot be backed up.
fn not_backed_up() -> Response {
    unsupported(
        "only catalogued durable (knotrel/wal) and external/snapshot graphs can be backed up"
            .into(),
    )
}

/// 503 for a graph that is loading or has failed.
fn graph_unavailable<E>(_: E) -> Response {
    unavailable("the graph is unavailable")
}

/// A backup request, checked: everything [`take_backup`] needs.
struct PreparedBackup {
    handle: knotrel_runtime::GraphHandle<GraphState>,
    kind: BackupKind,
    storage: BackupStorage,
    request: BackupRequest,
    /// Durable graphs: the log and checkpoint stores.
    stores: Option<DurableStores>,
    /// `external/snapshot` graphs: the snapshot directory.
    snapshots: PathBuf,
    /// Held until the backup ends: its turn on the backup directory.
    _turn: tokio::sync::OwnedSemaphorePermit,
    /// Held until the backup ends.
    _mark: JobMark,
    /// Pins the graph loaded until the backup ends (ADR 0020).
    _job: knotrel_runtime::Job<GraphState>,
}

/// The stores of a durable graph.
type DurableStores = (
    Arc<dyn knotrel_storage::wal::LogStore>,
    Arc<dyn knotrel_storage::checkpoint::CheckpointStore + Send + Sync>,
);

/// `POST /v1/graphs/{graph_id}/backups`.
pub(crate) async fn create(
    State(service): State<Service>,
    Extension(graphs): Extension<Arc<Graphs>>,
    Extension(backups): Extension<Arc<Backups>>,
    grant: Option<Extension<Grant>>,
    UrlPath(id): UrlPath<String>,
    query: Result<Query<ScopeQuery>, axum::extract::rejection::QueryRejection>,
    body: Bytes,
) -> Response {
    let prepared = match prepare_backup(
        &service,
        &graphs,
        &backups,
        grant.as_deref(),
        &id,
        query,
        &body,
    )
    .await
    {
        Ok(prepared) => prepared,
        Err(response) => return response,
    };
    // In a task of its own: a request that times out does not end the copy,
    // which must keep its graph loaded and its mark until it does.
    joined(tokio::spawn(finish_backup(service, backups, prepared)).await)
}

/// Takes the prepared backup and answers its request.
async fn finish_backup(
    service: Service,
    backups: Arc<Backups>,
    prepared: PreparedBackup,
) -> Response {
    let started = Instant::now();
    match run_backup(&service, &prepared).await {
        Ok(report) => {
            backups.observe(
                Operation::Backup,
                Outcome::Success,
                report.bytes_written,
                report.records,
                started,
            );
            backup_created(&prepared, &report, started)
        }
        Err((response, outcome)) => {
            backups.observe(Operation::Backup, outcome, 0, 0, started);
            response
        }
    }
}

/// Checks a backup request before the backup directory is used.
async fn prepare_backup(
    service: &Service,
    graphs: &Graphs,
    backups: &Arc<Backups>,
    grant: Option<&Grant>,
    id: &str,
    query: Result<Query<ScopeQuery>, axum::extract::rejection::QueryRejection>,
    body: &Bytes,
) -> Result<PreparedBackup, Response> {
    let Query(query) = query.map_err(scope_only)?;
    let tenant =
        graph_scope(grant, query.tenant.as_deref(), Action::GraphAdmin).map_err(scope_error)?;
    let handle = crate::cluster::owned_graph(service, &tenant, id)
        .await
        .map_err(|response| *response)?;
    let share = backups.share()?;
    let body: CreateBody = optional_body(body)?;
    let id = handle.id().clone();
    let backup_id = body
        .backup_id
        .unwrap_or_else(|| format!("{}-{}", id.as_str(), crate::service::now_to_millis()));
    check_backup_id(&backup_id).map_err(|_| invalid(BACKUP_ID_RULE))?;
    let data_dir = graphs.data_dir.as_ref().ok_or_else(not_backed_up)?;
    let record = data_dir
        .catalog()
        .snapshot()
        .graph(id.as_str())
        .map(BackupGraphRecord::from)
        .ok_or_else(not_backed_up)?;
    let kind = backup_kind_of(&record).ok_or_else(not_backed_up)?;
    let turn = share.job().await;
    let job = handle
        .admit(knotrel_runtime::Lane::Shared)
        .map_err(graph_unavailable)?
        .start()
        .await;
    service
        .make_resident(&job)
        .map_err(crate::api::service_error)?;
    let stores = handle
        .read_now(GraphState::durable_stores)
        .map_err(graph_unavailable)?;
    let mark = backups.begin(&id)?;
    Ok(PreparedBackup {
        snapshots: data_dir.catalog().layout().graph(&id).snapshots,
        handle,
        kind,
        storage: share.storage.clone(),
        request: BackupRequest {
            backup_id,
            writer_version: WRITER_VERSION.into(),
            record,
        },
        stores,
        _turn: turn,
        _mark: mark,
        _job: job,
    })
}

/// The rule of a backup identifier, for its 422.
const BACKUP_ID_RULE: &str = "backup_id must be one safe path component of 1 to 128 bytes";

/// Takes the backup; a durable graph without a checkpoint gets one first:
/// its log starts at position zero and the backup needs a checkpoint image.
async fn run_backup(
    service: &Service,
    prepared: &PreparedBackup,
) -> Result<knotrel_storage::backup::BackupReport, Refusal> {
    let attempt = || {
        let kind = prepared.kind;
        let storage = prepared.storage.clone();
        let request = prepared.request.clone();
        let stores = prepared.stores.clone();
        let snapshots = prepared.snapshots.clone();
        move || take_backup(kind, &storage, &request, stores.as_ref(), &snapshots)
    };
    match joined(tokio::task::spawn_blocking(attempt()).await) {
        Err(BackupError::NothingToBackUp) if prepared.kind == BackupKind::Durable => {
            let target = crate::service::Target::Graph(Arc::new(crate::service::ScopedGraph::new(
                prepared.handle.clone(),
                crate::ServerMode::Standalone,
            )));
            service
                .checkpoint(&target)
                .await
                .map_err(service_refusal)?
                .map_err(checkpoint_refusal)?;
            joined(tokio::task::spawn_blocking(attempt()).await).map_err(backup_refusal)
        }
        taken => taken.map_err(backup_refusal),
    }
}

/// A checkpoint before a backup that was not admitted.
fn service_refusal(error: crate::service::ServiceError) -> Refusal {
    (crate::api::service_error(error), Outcome::Failure)
}

/// A checkpoint before a backup that was refused or failed.
fn checkpoint_refusal(refusal: crate::snapshot::SnapshotRefusal) -> Refusal {
    tracing::warn!(?refusal, "the checkpoint before a backup was refused");
    let outcome = match refusal {
        crate::snapshot::SnapshotRefusal::Failed(_) => Outcome::Failure,
        _ => Outcome::Refused,
    };
    (crate::api::snapshot_response(Ok(Err(refusal))), outcome)
}

/// The 201 of a published backup, logged.
fn backup_created(
    prepared: &PreparedBackup,
    report: &knotrel_storage::backup::BackupReport,
    started: Instant,
) -> Response {
    tracing::info!(
        event = "graph_backup_created",
        graph_id = prepared.handle.id().as_str(),
        backup_id = %report.manifest.backup_id,
        kind = kind_name(prepared.kind),
        checkpoint_position = report.manifest.checkpoint_position,
        end_position = report.manifest.end_position,
        size_bytes = report.bytes_written,
        records = report.records,
        "backup published"
    );
    let created = BackupCreated {
        backup: BackupResource::new(&report.manifest),
        records: report.records,
        duration_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
    };
    let mut response = (StatusCode::CREATED, Json(created)).into_response();
    let location = format!("/v1/backups/{}", report.manifest.backup_id);
    response.headers_mut().insert(
        header::LOCATION,
        HeaderValue::from_str(&location).expect("backup identifiers are valid header text"),
    );
    response
}

/// Takes one backup attempt. Blocking.
///
/// The snapshot store's lock serializes the copy of a snapshot graph with
/// the graph's own snapshots: a snapshot being published answers 409
/// `snapshot_in_progress` ([`backup_error`]).
fn take_backup(
    kind: BackupKind,
    storage: &BackupStorage,
    request: &BackupRequest,
    stores: Option<&DurableStores>,
    snapshots: &Path,
) -> Result<knotrel_storage::backup::BackupReport, BackupError> {
    if kind == BackupKind::Durable {
        let (log, checkpoints) = stores.expect("a durable graph's state has its log");
        return storage.take_durable(request, checkpoints.as_ref(), log.as_ref());
    }
    let store =
        LocalStore::open(snapshots, LocalStoreOptions::default()).map_err(BackupError::Store)?;
    storage.take_snapshot(request, &store)
}

/// `GET /v1/backups` query.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ListQuery {
    tenant: Option<String>,
    graph_id: Option<String>,
    limit: Option<String>,
    /// `node` (default) or `cluster` ([`discovery`]).
    scope: Option<String>,
}

#[derive(Serialize)]
struct BackupList {
    backups: Vec<BackupResource>,
    truncated: bool,
}

/// `GET /v1/backups`: the tenant's complete backups, newest first, read
/// from the manifests in the backup directory. Incomplete and invalid sets
/// are skipped. `O(sets)` manifest reads per request. With `scope=cluster`
/// (cluster mode), the backups on every node ([`discovery`]).
pub(crate) async fn list(
    State(service): State<Service>,
    Extension(backups): Extension<Arc<Backups>>,
    grant: Option<Extension<Grant>>,
    query: Result<Query<ListQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    list_backups(&service, &backups, grant.as_deref(), query)
        .await
        .unwrap_or_else(std::convert::identity)
}

/// The `limit` of a backup listing: [`DEFAULT_LIMIT`] when absent, `None`
/// outside 1..=[`MAX_LIMIT`].
fn parse_limit(limit: Option<&str>) -> Option<usize> {
    match limit.map(str::parse::<usize>) {
        None => Some(DEFAULT_LIMIT),
        Some(Ok(limit)) if (1..=MAX_LIMIT).contains(&limit) => Some(limit),
        Some(_) => None,
    }
}

/// [`list`]. The tenant scope and the role are checked before anything is
/// read, in either scope.
async fn list_backups(
    service: &Service,
    backups: &Backups,
    grant: Option<&Grant>,
    query: Result<Query<ListQuery>, axum::extract::rejection::QueryRejection>,
) -> Result<Response, Response> {
    let Query(query) = query.map_err(list_query_invalid)?;
    let tenant =
        graph_scope(grant, query.tenant.as_deref(), Action::GraphAdmin).map_err(scope_error)?;
    let limit = parse_limit(query.limit.as_deref())
        .ok_or_else(|| invalid(format!("limit must be between 1 and {MAX_LIMIT}")))?;
    match query.scope.as_deref() {
        None | Some("node") => {}
        Some("cluster") => {
            return discovery::cluster_list(service, backups, tenant, query.graph_id, limit).await;
        }
        Some(_) => return Err(invalid("scope must be node or cluster")),
    }
    let share = backups.share()?;
    let graph = query.graph_id;
    let (found, truncated) = share
        .read(move |storage| newest(storage, &tenant, graph.as_deref(), limit))
        .await
        .map_err(listing_failed)?;
    Ok(no_store(Json(BackupList {
        backups: found
            .iter()
            .map(|found| BackupResource::new(&found.manifest))
            .collect(),
        truncated,
    })))
}

/// 422 for a `GET /v1/backups` query with other parameters.
fn list_query_invalid<E>(_: E) -> Response {
    invalid("the query parameters are tenant, graph_id, limit and scope, each at most once")
}

/// 503 when the backup directory cannot be listed, logged.
fn listing_failed(error: BackupError) -> Response {
    tracing::error!(%error, "cannot list the backup directory");
    unavailable("cannot list the backup directory")
}

/// `body` with `Cache-Control: no-store`.
fn no_store(body: impl IntoResponse) -> Response {
    let mut response = body.into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// The newest `limit` complete backups of `tenant` in `storage` (optionally
/// of one graph), by completion time, then backup ID, both descending, and
/// whether there were more. Blocking.
fn newest(
    storage: &BackupStorage,
    tenant: &TenantId,
    graph: Option<&str>,
    limit: usize,
) -> Result<(Vec<FoundBackup>, bool), BackupError> {
    let mut found = storage.list(&|manifest| {
        backup_tenant(&manifest.record).as_ref() == Some(tenant)
            && graph.is_none_or(|graph| manifest.record.graph_id == graph)
    })?;
    found.sort_by(|a, b| {
        let key = |found: &FoundBackup| found.manifest.completed_at_ms;
        (key(b), &b.manifest.backup_id).cmp(&(key(a), &a.manifest.backup_id))
    });
    let truncated = found.len() > limit;
    found.truncate(limit);
    Ok((found, truncated))
}

/// `GET /v1/backups/{backup_id}`.
pub(crate) async fn get(
    Extension(backups): Extension<Arc<Backups>>,
    grant: Option<Extension<Grant>>,
    UrlPath(backup_id): UrlPath<String>,
    query: Result<Query<ScopeQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    get_backup(&backups, grant.as_deref(), backup_id, query)
        .await
        .unwrap_or_else(std::convert::identity)
}

/// [`get`].
async fn get_backup(
    backups: &Backups,
    grant: Option<&Grant>,
    backup_id: String,
    query: Result<Query<ScopeQuery>, axum::extract::rejection::QueryRejection>,
) -> Result<Response, Response> {
    let Query(query) = query.map_err(scope_only)?;
    let tenant =
        graph_scope(grant, query.tenant.as_deref(), Action::GraphAdmin).map_err(scope_error)?;
    let manifest = backups
        .share()?
        .read(move |storage| tenant_manifest(storage, &backup_id, &tenant))
        .await?;
    Ok(no_store(Json(BackupResource::new(&manifest))))
}

/// What a restore or replace did, in its response (ADR 0021, decision 8).
#[derive(Serialize)]
pub(crate) struct RestoreSummary {
    backup_id: String,
    end_position: String,
    records_replayed: u64,
    bytes_read: u64,
    duration_ms: u64,
}

impl RestoreSummary {
    pub(crate) fn new(report: &RestoreReport, started: Instant) -> Self {
        Self {
            backup_id: report.manifest.backup_id.clone(),
            end_position: report.end_position.to_string(),
            records_replayed: report.records,
            bytes_read: report.bytes_read,
            duration_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        }
    }
}

/// A graph resource with the report of the restore or replace that made it.
#[derive(Serialize)]
pub(crate) struct RestoredResource {
    #[serde(flatten)]
    pub(crate) graph: GraphResource,
    pub(crate) restore: RestoreSummary,
}

/// The restore's request digest for creation idempotency (ADR 0022): a
/// canonical encoding of the backup and the identity choice, in its own
/// domain so it never equals a creation's.
fn restore_digest(backup_id: &str, keep_graph_id: bool) -> [u8; 32] {
    let mut out = b"knotrel.restore.v1".to_vec();
    out.extend_from_slice(&(backup_id.len() as u64).to_le_bytes());
    out.extend_from_slice(backup_id.as_bytes());
    out.push(u8::from(keep_graph_id));
    knotrel_storage::sha256(&out)
}

/// 409 `graph_id_taken`.
pub(crate) fn graph_id_taken() -> Response {
    error_response(
        StatusCode::CONFLICT,
        ErrorCode::GraphIdTaken,
        "the catalog already holds the backup's graph identifier".into(),
    )
}

/// `POST /v1/backups/{backup_id}/restore`.
#[allow(
    clippy::too_many_arguments,
    reason = "axum extractors, one per request part"
)]
pub(crate) async fn restore(
    State(service): State<Service>,
    Extension(graphs): Extension<Arc<Graphs>>,
    Extension(backups): Extension<Arc<Backups>>,
    grant: Option<Extension<Grant>>,
    UrlPath(backup_id): UrlPath<String>,
    query: Result<Query<ScopeQuery>, axum::extract::rejection::QueryRejection>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let request = match prepare_restore(
        &backups,
        grant.as_deref(),
        backup_id,
        query,
        &headers,
        &body,
    ) {
        Ok(request) => request,
        Err(response) => return response,
    };
    let started = Instant::now();
    // In a task of its own: a request that times out must not leave the
    // graph restored and never entered in the cluster catalog.
    let restored = joined(tokio::spawn(restore_graph(service, graphs, request)).await);
    match restored {
        Ok((response, report)) => {
            let (bytes, records) = (report.bytes_read, report.records);
            backups.observe(
                Operation::Restore,
                Outcome::Success,
                bytes,
                records,
                started,
            );
            response
        }
        Err((response, outcome)) => {
            backups.observe(Operation::Restore, outcome, 0, 0, started);
            response
        }
    }
}

/// Restores the graph on this node and, in cluster mode, enters it in the
/// cluster catalog as this node's ([`crate::graphs::enter_catalog`]).
async fn restore_graph(
    service: Service,
    graphs: Arc<Graphs>,
    request: RestoreRequest,
) -> Result<(Response, RestoreReport), Refusal> {
    let turn = request.share.job().await;
    let (request, restored) = {
        let (service, graphs) = (service.clone(), Arc::clone(&graphs));
        joined(
            tokio::task::spawn_blocking(move || {
                let restored = restore_blocking(&service, &graphs, &request);
                (request, restored)
            })
            .await,
        )
    };
    drop(turn);
    let restored = restored?;
    if let Some(cluster) = service.cluster() {
        let entering = crate::graphs::Entering {
            tenant: request.tenant,
            id: restored.id,
            residency: restored.residency,
            key: request.key,
            digest: request.digest,
            bytes: restored.bytes,
        };
        crate::graphs::enter_catalog(&service, &graphs, cluster, entering)
            .await
            .map_err(|response| {
                let outcome = if response.status().is_server_error() {
                    Outcome::Failure
                } else {
                    Outcome::Refused
                };
                (response, outcome)
            })?;
    }
    Ok((restored.response, restored.report))
}

/// A graph restored on this node.
struct Restored {
    response: Response,
    report: RestoreReport,
    id: GraphId,
    residency: Residency,
    /// The memory reserved for the graph while it was restored.
    bytes: u64,
}

/// A restore request, resolved.
struct RestoreRequest {
    tenant: TenantId,
    key: Option<String>,
    digest: [u8; 32],
    keep_graph_id: bool,
    backup_id: String,
    share: Share,
}

/// Checks a restore request before the backup directory is used. A backup
/// directory implies a data directory (`ServerConfig::with_backup_dir`).
fn prepare_restore(
    backups: &Backups,
    grant: Option<&Grant>,
    backup_id: String,
    query: Result<Query<ScopeQuery>, axum::extract::rejection::QueryRejection>,
    headers: &HeaderMap,
    body: &Bytes,
) -> Result<RestoreRequest, Response> {
    let Query(query) = query.map_err(scope_only)?;
    let tenant =
        graph_scope(grant, query.tenant.as_deref(), Action::GraphAdmin).map_err(scope_error)?;
    let share = backups.share()?.clone();
    let body: RestoreBody = optional_body(body)?;
    let key = crate::graphs::idempotency_key(headers).map_err(invalid)?;
    Ok(RestoreRequest {
        tenant,
        key,
        digest: restore_digest(&backup_id, body.keep_graph_id),
        keep_graph_id: body.keep_graph_id,
        backup_id,
        share,
    })
}

/// The kind of a backup's graph, from its record.
fn backup_kind(record: &BackupGraphRecord) -> Option<GraphKind> {
    let authority = Authority::parse(&record.authority)?;
    let persistence = Persistence::parse(&record.persistence)?;
    GraphKind::new(authority, persistence).ok()
}

/// 409 `backup_unsupported` with `message`.
fn unsupported(message: String) -> Response {
    error_response(StatusCode::CONFLICT, ErrorCode::BackupUnsupported, message)
}

/// What a restore creates, from a backup's record: everything decided
/// before anything is written.
#[derive(Debug)]
pub(crate) struct RestorePlan {
    pub(crate) id: GraphId,
    pub(crate) kind: GraphKind,
    pub(crate) residency: Residency,
    pub(crate) record: GraphRecord,
}

impl RestorePlan {
    /// The plan of restoring `record`: its kind (catalogued only), its
    /// residency, a record created now with its engine and descriptive
    /// fields, and the backup's own identifier with `keep_graph_id` or a
    /// new one.
    pub(crate) fn new(record: &BackupGraphRecord, keep_graph_id: bool) -> Result<Self, Refusal> {
        let unrestorable = |reason: String| refused(unsupported(reason));
        let kind = backup_kind(record)
            .filter(|kind| kind.is_catalogued())
            .ok_or_else(|| unrestorable("the backup's graph kind cannot be restored".into()))?;
        let residency = residency_of(record);
        let patch = RecordPatch {
            name: record.name.clone().map(Some),
            description: record.description.clone().map(Some),
            environment: record.environment.clone().map(Some),
            metadata: record
                .metadata
                .iter()
                .map(|(key, value)| (key.clone(), Some(value.clone())))
                .collect::<BTreeMap<_, _>>(),
            clear_metadata: false,
        };
        let created = GraphRecord::new(crate::graphs::unix_now())
            .with_engine(record.engine.clone())
            .and_then(|created| created.with_patch(&patch))
            .map_err(|error| unrestorable(format!("the backup's record: {error}")))?;
        let id = if keep_graph_id {
            graph_id(&record.graph_id)
                .ok_or_else(|| unrestorable("the backup's graph identifier is reserved".into()))?
        } else {
            GraphId::generate().map_err(id_failure)?
        };
        Ok(Self {
            id,
            kind,
            residency,
            record: created,
        })
    }
}

/// A restore refused for memory before anything was written.
fn memory_refusal(refusal: crate::residency::MemoryRefusal) -> Refusal {
    refused(refusal.response())
}

/// The residency recorded for a backup's or catalogued graph's record.
fn residency_of(record: &BackupGraphRecord) -> Residency {
    match record.residency.as_str() {
        "bounded" => Residency::Bounded,
        _ => Residency::Resident,
    }
}

/// The image limits of a graph's settings.
fn image_limits(settings: crate::snapshot::GraphSettings) -> ImageLimits {
    ImageLimits {
        max_nodes: settings.limits.max_nodes.map(|limit| limit as u64),
        max_edges: settings.limits.max_edges.map(|limit| limit as u64),
    }
}

/// No identifier could be generated.
fn id_failure(error: knotrel_runtime::IdError) -> Refusal {
    (creation_failure(CreateError::Id(error)), Outcome::Failure)
}

/// A refused registration of the restored graph in the runtime.
fn registration_refusal(error: CreateError) -> Refusal {
    match error {
        CreateError::IdTaken => refused(graph_id_taken()),
        CreateError::TenantQuota => refused(creation_failure(error)),
        error => (creation_failure(error), Outcome::Failure),
    }
}

/// 409 `backup_unsupported`: the backup's graph cannot be opened with this
/// server's settings (for example topology lifecycle on an engine without it).
fn not_restorable_here(reason: String) -> Refusal {
    refused(unsupported(format!(
        "the backup cannot be restored here: {reason}"
    )))
}

/// 422 `backup_corrupt`: the materialized graph did not recover, its records
/// do not replay to their logged outcomes or its image is unusable.
fn not_replayable(reason: String) -> Refusal {
    tracing::warn!(reason, "restore refused: the backup does not replay");
    refused(error_response(
        StatusCode::UNPROCESSABLE_ENTITY,
        ErrorCode::BackupCorrupt,
        format!("the backup does not replay: {reason}"),
    ))
}

/// 422 `backup_corrupt`: the restored snapshot was published but does not
/// load.
fn unusable_snapshot() -> Refusal {
    not_replayable("the restored snapshot is not usable".into())
}

/// A refused or failed catalog publication of a restored graph.
fn publication_refusal(
    service: &Service,
    txn: &knotrel_runtime::CatalogTxn<'_>,
    tenant: &TenantId,
    creation: Option<CreationKey<'_>>,
    error: knotrel_runtime::CatalogWriteError,
) -> Refusal {
    use knotrel_runtime::CatalogWriteError;
    let decision = creation.map(|creation| txn.decide_creation(tenant, creation));
    match (error, decision) {
        (CatalogWriteError::Full { .. }, _) => refused(server_graph_limit()),
        // A concurrent request decided the key since the first check.
        (_, Some(decision)) if decision != CreationDecision::New => {
            refused(decision_response(service, tenant, decision))
        }
        (error, _) => failed(error),
    }
}

/// Restores a backup into a new catalogued graph (module documentation).
/// Blocking. In cluster mode the graph still has to enter the catalog.
fn restore_blocking(
    service: &Service,
    graphs: &Graphs,
    request: &RestoreRequest,
) -> Result<Restored, Refusal> {
    let started = Instant::now();
    let data_dir = graphs
        .data_dir
        .as_ref()
        .expect("a backup directory needs a data directory");
    let catalog = data_dir.catalog();
    let storage = &request.share.storage;
    let manifest =
        tenant_manifest(storage, &request.backup_id, &request.tenant).map_err(refused)?;
    let set = Set::Shared(storage, &manifest.backup_id);
    // In cluster mode the key is the cluster catalog's, decided when the
    // graph enters it.
    let local_key = match service.cluster() {
        Some(_) => None,
        None => request.key.as_deref(),
    };
    let creation = local_key.map(|key| CreationKey {
        key,
        request_digest: &request.digest,
    });
    // A retry is answered before any work; the key is decided again by the
    // catalog's publication.
    if let Some(creation) = creation {
        let decision = catalog
            .transaction()
            .decide_creation(&request.tenant, creation);
        if decision != CreationDecision::New {
            return Err(refused(decision_response(
                service,
                &request.tenant,
                decision,
            )));
        }
    }
    let plan = RestorePlan::new(&manifest.record, request.keep_graph_id)?;
    let mut graph = CataloguedGraph::new(
        catalog.layout(),
        plan.id.clone(),
        request.tenant.clone(),
        plan.kind,
        plan.residency,
        plan.record,
    )
    .expect("a catalogued kind");
    if let Some(cluster) = service.cluster() {
        graph = graph.with_ownership(cluster.first_stamp());
    }
    let settings =
        crate::persistence::settings(&graphs.config, &graph).map_err(not_restorable_here)?;
    // Memory first (ADR 0020): the backup's stored bytes, held until the
    // graph is installed, where its real size is accounted.
    let stored = manifest.files.iter().map(|file| file.length).sum();
    let bytes = crate::residency::restore_estimate(stored);
    let reservation =
        crate::residency::reserve(service, &request.tenant, None, bytes).map_err(memory_refusal)?;
    // Registered next: the tenant's quota, a catalogued graph with this
    // identifier and a concurrent restore of it are refused before anything
    // is written.
    let loading = service
        .runtime()
        .register_catalogued(&graph, graphs.limits)
        .map_err(registration_refusal)?;
    let (report, state) = build(set, &manifest, &graph, settings, &graphs.config, plan.kind)
        .inspect_err(|_| discard(&graph))?;
    let mut txn = catalog.transaction();
    let published = txn.publish_creation(&graph, creation, |_| Ok(()));
    published.map_err(|error| {
        discard(&graph);
        publication_refusal(service, &txn, &request.tenant, creation, error)
    })?;
    let handle = loading
        .finish(state)
        .expect("a catalogued graph is deleted only under the catalog transaction");
    drop(reservation);
    let residency = graph.residency;
    // A `bounded` graph can be unloaded later; its loader must know it.
    if graph.residency == Residency::Bounded
        && let Some(loader) = &service.loader
    {
        loader.track(graph);
    }
    drop(txn);
    let record = handle.record();
    tracing::info!(
        event = "graph_restored",
        graph_id = plan.id.as_str(),
        source_graph_id = %manifest.record.graph_id,
        backup_id = %request.backup_id,
        end_position = report.end_position,
        records = report.records,
        bytes_read = report.bytes_read,
        duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        "graph restored from a backup"
    );
    let body = RestoredResource {
        graph: GraphResource::new(
            &plan.id,
            &request.tenant,
            handle.status(),
            record.clone(),
            crate::graphs::Residence::of(&handle),
        ),
        restore: RestoreSummary::new(&report, started),
    };
    let mut response = (StatusCode::CREATED, Json(body)).into_response();
    let headers = response.headers_mut();
    headers.insert(header::ETAG, crate::graphs::etag(record.revision()));
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(
        header::LOCATION,
        HeaderValue::from_str(&format!("/v1/graphs/{}", plan.id.as_str()))
            .expect("graph identifiers are valid header text"),
    );
    Ok(Restored {
        response,
        report,
        id: plan.id,
        residency,
        bytes,
    })
}

/// Removes the files of a restore that was not published. Nothing is
/// catalogued, so startup removes whatever this leaves.
pub(crate) fn discard(graph: &CataloguedGraph) {
    let _ = std::fs::remove_dir_all(&graph.dirs.dir);
}

/// The response to a creation decision other than `New`: the replayed
/// graph (201), 404 for a deleted one, or the key's refusal.
fn decision_response(service: &Service, tenant: &TenantId, decision: CreationDecision) -> Response {
    match decision {
        CreationDecision::Replay { graph_id } => GraphId::parse(&graph_id)
            .ok()
            .and_then(|id| service.runtime().get(tenant, &id).ok())
            .map_or_else(not_found, |handle| {
                let record = handle.record();
                let mut response = (
                    StatusCode::CREATED,
                    Json(GraphResource::new(
                        handle.id(),
                        tenant,
                        handle.status(),
                        record.clone(),
                        crate::graphs::Residence::of(&handle),
                    )),
                )
                    .into_response();
                let headers = response.headers_mut();
                headers.insert(header::ETAG, crate::graphs::etag(record.revision()));
                headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
                response
            }),
        CreationDecision::Reused { .. } => key_reused(),
        CreationDecision::WindowFull => window_full(),
        _ => not_found(),
    }
}

/// Writes the restored graph's files and builds its state. Blocking.
fn build(
    set: Set<'_>,
    manifest: &BackupManifest,
    graph: &CataloguedGraph,
    settings: crate::snapshot::GraphSettings,
    config: &ServerConfig,
    kind: GraphKind,
) -> Result<(RestoreReport, GraphState), Refusal> {
    graph.dirs.create().map_err(failed)?;
    let report = materialize(set, manifest, graph, &image_limits(settings), 0)?;
    let state = open_restored(graph, settings, config, kind)?;
    Ok((report, state))
}

/// Where a backup set is read from.
#[derive(Clone, Copy)]
enum Set<'a> {
    /// The backup directory, by backup ID.
    Shared(&'a BackupStorage, &'a str),
    /// A copy on this node's own disk (a durable one).
    Local(&'a Path),
}

/// Materializes `manifest`'s backup set `set` into `graph`'s directories,
/// a durable backup's positions shifted by `shift` (ADR 0021, decision 6).
/// Blocking.
fn materialize(
    set: Set<'_>,
    manifest: &BackupManifest,
    graph: &CataloguedGraph,
    limits: &ImageLimits,
    shift: u64,
) -> Result<RestoreReport, Refusal> {
    let target = RestoreTarget {
        graph_id: graph.id.as_str(),
        tenant_id: graph.tenant.name(),
        position_shift: shift,
        generation: None,
    };
    if manifest.kind == BackupKind::Durable {
        let base = checkpoint_base(manifest, shift).ok_or_else(replace::position_overflow)?;
        let options = LocalLogOptions::default();
        let log = LocalLogStore::create(&graph.dirs.wal, graph.id.as_str(), base, options)
            .map_err(failed)?;
        let checkpoints =
            crate::durable::checkpoint_store(&graph.dirs.snapshots).map_err(failed)?;
        return match set {
            Set::Shared(storage, id) => {
                storage.materialize_durable(id, limits, &target, &checkpoints, &log)
            }
            Set::Local(dir) => materialize_durable_backup(dir, limits, &target, &checkpoints, &log),
        }
        .map_err(backup_refusal);
    }
    let store =
        LocalStore::open(&graph.dirs.snapshots, LocalStoreOptions::default()).map_err(failed)?;
    let Set::Shared(storage, id) = set else {
        return Err(failed(
            "a snapshot backup is read from the backup directory",
        ));
    };
    storage
        .materialize_snapshot(id, limits, &target, &store)
        .map_err(backup_refusal)
}

/// Builds the state of a materialized graph through the ordinary recovery
/// path. Blocking.
pub(crate) fn open_restored(
    graph: &CataloguedGraph,
    settings: crate::snapshot::GraphSettings,
    config: &ServerConfig,
    kind: GraphKind,
) -> Result<GraphState, Refusal> {
    if kind.persistence() == Persistence::Wal {
        return crate::durable::open(graph, &settings, config).map_err(not_replayable);
    }
    let id = graph.id.as_str();
    let dir = crate::snapshot::SnapshotDir::open_graph(
        graph.dirs.snapshots.clone(),
        id,
        graph.tenant.name(),
    )
    .map_err(failed)?;
    let restored = dir
        .load(settings)
        .map_err(not_replayable)?
        .ok_or_else(unusable_snapshot)?;
    GraphState::restored(restored, config.dedup_window_size(), id).map_err(not_replayable)
}

#[cfg(test)]
#[path = "backup/cluster_restore_tests.rs"]
mod cluster_restore_tests;

#[cfg(test)]
#[path = "backup/outage_tests.rs"]
mod outage_tests;

#[cfg(test)]
#[path = "backup/nfs_tests.rs"]
mod nfs_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use knotrel_storage::{CorruptKind, Limit};

    fn status_and_code(refusal: &Refusal) -> (StatusCode, Outcome) {
        (refusal.0.status(), refusal.1)
    }

    #[test]
    fn backup_errors_map_to_their_status_and_outcome() {
        let path = || "segments/1".to_owned();
        let cases = [
            (
                BackupError::Incomplete,
                StatusCode::CONFLICT,
                Outcome::Refused,
            ),
            (
                BackupError::CorruptManifest("x".into()),
                StatusCode::UNPROCESSABLE_ENTITY,
                Outcome::Refused,
            ),
            (
                BackupError::MissingFile { path: path() },
                StatusCode::UNPROCESSABLE_ENTITY,
                Outcome::Refused,
            ),
            (
                BackupError::LengthMismatch {
                    path: path(),
                    expected: 2,
                    found: 1,
                },
                StatusCode::UNPROCESSABLE_ENTITY,
                Outcome::Refused,
            ),
            (
                BackupError::DigestMismatch { path: path() },
                StatusCode::UNPROCESSABLE_ENTITY,
                Outcome::Refused,
            ),
            (
                BackupError::CorruptContent {
                    path: path(),
                    reason: "x".into(),
                },
                StatusCode::UNPROCESSABLE_ENTITY,
                Outcome::Refused,
            ),
            (
                BackupError::Store(StoreError::Corrupt(CorruptKind::BadMagic)),
                StatusCode::UNPROCESSABLE_ENTITY,
                Outcome::Refused,
            ),
            (
                BackupError::UnsupportedVersion {
                    found: 9,
                    supported: 1,
                },
                StatusCode::CONFLICT,
                Outcome::Refused,
            ),
            (
                BackupError::Store(StoreError::UnsupportedVersion { found: 9 }),
                StatusCode::CONFLICT,
                Outcome::Refused,
            ),
            (
                BackupError::UnsupportedFileVersion {
                    path: path(),
                    found: 9,
                    readable: "version 1".into(),
                },
                StatusCode::CONFLICT,
                Outcome::Refused,
            ),
            (
                BackupError::NewerWriter {
                    writer: "99.0.0".into(),
                },
                StatusCode::CONFLICT,
                Outcome::Refused,
            ),
            (
                BackupError::InvalidManifest("x".into()),
                StatusCode::CONFLICT,
                Outcome::Refused,
            ),
            (
                BackupError::Store(StoreError::LimitExceeded {
                    what: Limit::Nodes,
                    limit: 1,
                    found: 2,
                }),
                StatusCode::CONFLICT,
                Outcome::Refused,
            ),
            (
                BackupError::InvalidBackupId,
                StatusCode::UNPROCESSABLE_ENTITY,
                Outcome::Refused,
            ),
            (
                BackupError::AlreadyExists,
                StatusCode::CONFLICT,
                Outcome::Refused,
            ),
            (
                BackupError::NothingToBackUp,
                StatusCode::CONFLICT,
                Outcome::Refused,
            ),
            (
                BackupError::Store(StoreError::Locked),
                StatusCode::CONFLICT,
                Outcome::Refused,
            ),
            (
                BackupError::Store(StoreError::NotFound),
                StatusCode::SERVICE_UNAVAILABLE,
                Outcome::Failure,
            ),
        ];
        for (error, status, outcome) in cases {
            assert_eq!(
                status_and_code(&backup_refusal(error.clone())),
                (status, outcome),
                "{error:?}"
            );
        }
    }

    #[test]
    fn one_backup_runs_per_graph() {
        let backups = Arc::new(Backups::new(&ServerConfig::default()));
        let id = GraphId::generate().unwrap();
        let mark = backups.begin(&id).unwrap();
        assert_eq!(
            backups.begin(&id).unwrap_err().status(),
            StatusCode::CONFLICT
        );
        drop(mark);
        assert!(backups.begin(&id).is_ok());
        assert_eq!(backups.share().unwrap_err().status(), StatusCode::CONFLICT);
    }

    #[test]
    fn helper_refusals_have_their_status_and_outcome() {
        let checks = [
            (
                failed("disk"),
                StatusCode::SERVICE_UNAVAILABLE,
                Outcome::Failure,
            ),
            (
                id_failure(knotrel_runtime::IdError::Entropy),
                StatusCode::SERVICE_UNAVAILABLE,
                Outcome::Failure,
            ),
            (
                registration_refusal(CreateError::IdTaken),
                StatusCode::CONFLICT,
                Outcome::Refused,
            ),
            (
                registration_refusal(CreateError::TenantQuota),
                StatusCode::CONFLICT,
                Outcome::Refused,
            ),
            (
                registration_refusal(CreateError::NoLoader),
                StatusCode::SERVICE_UNAVAILABLE,
                Outcome::Failure,
            ),
            (
                not_replayable("x".into()),
                StatusCode::UNPROCESSABLE_ENTITY,
                Outcome::Refused,
            ),
            (
                not_restorable_here("x".into()),
                StatusCode::CONFLICT,
                Outcome::Refused,
            ),
            (
                checkpoint_refusal(crate::snapshot::SnapshotRefusal::InProgress),
                StatusCode::CONFLICT,
                Outcome::Refused,
            ),
            (
                checkpoint_refusal(crate::snapshot::SnapshotRefusal::Failed("x".into())),
                StatusCode::SERVICE_UNAVAILABLE,
                Outcome::Failure,
            ),
            (
                service_refusal(crate::service::ServiceError::Unavailable),
                StatusCode::SERVICE_UNAVAILABLE,
                Outcome::Failure,
            ),
        ];
        for (refusal, status, outcome) in checks {
            assert_eq!(status_and_code(&refusal), (status, outcome));
        }
        for response in [scope_only(()), list_query_invalid(())] {
            assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        }
        assert_eq!(
            graph_unavailable(()).status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            listing_failed(BackupError::AlreadyExists).status(),
            StatusCode::SERVICE_UNAVAILABLE
        );
    }

    #[test]
    fn publication_refusals_follow_the_key_decided_meanwhile() {
        use knotrel_runtime::{CatalogOptions, CatalogWriteError, GraphCatalog};
        let root = std::env::temp_dir().join(format!(
            "knotrel-server-publication-refusal-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let (catalog, _) = GraphCatalog::open(&root, CatalogOptions::default()).unwrap();
        let service = Service::new(
            knotrel_core::ConnectivityGraph::default(),
            1,
            crate::Lifecycle::new(),
        );
        let tenant = TenantId::local_default();
        let digest = [1; 32];
        let key = CreationKey {
            key: "k",
            request_digest: &digest,
        };
        let graph = CataloguedGraph::new(
            catalog.layout(),
            GraphId::generate().unwrap(),
            tenant.clone(),
            GraphKind::new(Authority::External, Persistence::Snapshot).unwrap(),
            Residency::Resident,
            GraphRecord::new(0).with_engine("compact-bfs").unwrap(),
        )
        .unwrap();
        catalog
            .transaction()
            .publish_creation(&graph, Some(key), |_| Ok(()))
            .unwrap();
        let txn = catalog.transaction();
        let io = || CatalogWriteError::Io {
            op: "publish",
            kind: std::io::ErrorKind::Other,
        };
        // Decided meanwhile, for a graph this runtime does not hold: 404.
        let (response, outcome) = publication_refusal(&service, &txn, &tenant, Some(key), io());
        assert_eq!(
            (response.status(), outcome),
            (StatusCode::NOT_FOUND, Outcome::Refused)
        );
        let fresh = CreationKey {
            key: "other",
            request_digest: &digest,
        };
        let (response, outcome) = publication_refusal(&service, &txn, &tenant, Some(fresh), io());
        assert_eq!(
            (response.status(), outcome),
            (StatusCode::SERVICE_UNAVAILABLE, Outcome::Failure)
        );
        let full = CatalogWriteError::Full { limit: 1 };
        let (response, _) = publication_refusal(&service, &txn, &tenant, None, full);
        assert_eq!(response.status(), StatusCode::CONFLICT);
        let window = decision_response(&service, &tenant, CreationDecision::WindowFull);
        assert_eq!(window.status(), StatusCode::CONFLICT);
        assert_eq!(
            unusable_snapshot().0.status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
        drop(txn);
        drop(catalog);
        std::fs::remove_dir_all(&root).unwrap();
    }

    fn record(authority: &str, persistence: &str) -> BackupGraphRecord {
        BackupGraphRecord {
            graph_id: "g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90".into(),
            engine: "compact-bfs".into(),
            authority: authority.into(),
            persistence: persistence.into(),
            residency: "bounded".into(),
            name: Some("orders".into()),
            metadata: BTreeMap::from([("team".into(), "payments".into())]),
            ..BackupGraphRecord::default()
        }
    }

    #[test]
    fn a_restore_plan_follows_the_backup_record() {
        let plan = RestorePlan::new(&record("knotrel", "wal"), true).unwrap();
        assert_eq!(plan.id.as_str(), "g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90");
        assert_eq!(plan.residency, Residency::Bounded);
        assert_eq!(
            plan.record.metadata().get("team").map(String::as_str),
            Some("payments")
        );
        let fresh = RestorePlan::new(&record("external", "snapshot"), false).unwrap();
        assert_ne!(fresh.id, plan.id);
        assert_eq!(backup_kind_of(&record("direct", "none")), None);
        let refusals = [
            RestorePlan::new(&record("direct", "none"), false),
            RestorePlan::new(&record("knotrel", "unknown"), false),
            RestorePlan::new(
                &BackupGraphRecord {
                    metadata: BTreeMap::from([("knotrel.reserved".into(), "x".into())]),
                    ..record("knotrel", "wal")
                },
                false,
            ),
            RestorePlan::new(
                &BackupGraphRecord {
                    graph_id: "default".into(),
                    ..record("knotrel", "wal")
                },
                true,
            ),
        ];
        for refusal in refusals {
            let (response, outcome) = refusal.unwrap_err();
            assert_eq!(
                (response.status(), outcome),
                (StatusCode::CONFLICT, Outcome::Refused)
            );
        }
        let foreign = BackupGraphRecord {
            tenant_id: Some(String::new()),
            ..record("knotrel", "wal")
        };
        assert_eq!(backup_tenant(&foreign), None);
    }
}
