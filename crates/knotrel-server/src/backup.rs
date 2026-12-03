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
    GraphStatus, Persistence, RecordPatch, Residency, TenantId,
};
use knotrel_storage::backup::{
    BackupError, BackupGraphRecord, BackupKind, BackupManifest, BackupRequest, RestoreReport,
    RestoreTarget, check_backup_id, checkpoint_base, materialize_durable_backup,
    materialize_snapshot_backup, read_manifest, take_durable_backup, take_snapshot_backup,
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
    dir: Option<PathBuf>,
    /// Graphs with a backup or replace running.
    jobs: Mutex<HashSet<GraphId>>,
    metrics: BackupMetrics,
}

impl Backups {
    pub(crate) fn new(config: &ServerConfig) -> Self {
        Self {
            dir: config.backup_dir().map(Path::to_path_buf),
            jobs: Mutex::new(HashSet::new()),
            metrics: BackupMetrics::new(),
        }
    }

    /// Registers the backup metric families, present only with a backup
    /// directory.
    pub(crate) fn register(&self, registry: &mut Registry) {
        if self.dir.is_none() {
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
    pub(crate) fn dir(&self) -> Result<&Path, Response> {
        self.dir.as_deref().ok_or_else(|| {
            error_response(
                StatusCode::CONFLICT,
                ErrorCode::BackupsDisabled,
                "backups are disabled: KNOTREL_BACKUP_DIR is not set".into(),
            )
        })
    }

    /// Marks a backup or replace of `id` as running, or answers 409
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
                "a backup or replace of this graph is already running".into(),
            ))
        }
    }
}

/// The running mark of one backup or replace; dropping it clears the mark,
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

/// The wire form of a backup.
#[derive(Serialize)]
pub(crate) struct BackupResource {
    object: &'static str,
    backup_id: String,
    graph_id: String,
    tenant: Option<String>,
    kind: &'static str,
    engine: String,
    checkpoint_position: String,
    end_position: String,
    completed_at: String,
    writer_version: String,
    files: usize,
    size_bytes: u64,
}

impl BackupResource {
    pub(crate) fn new(manifest: &BackupManifest) -> Self {
        Self {
            object: "backup",
            backup_id: manifest.backup_id.clone(),
            graph_id: manifest.record.graph_id.clone(),
            tenant: manifest.record.tenant_id.clone(),
            kind: kind_name(manifest.kind),
            engine: manifest.record.engine.clone(),
            checkpoint_position: manifest.checkpoint_position.to_string(),
            end_position: manifest.end_position.to_string(),
            completed_at: crate::graphs::rfc3339(manifest.completed_at_ms / 1000),
            writer_version: manifest.writer_version.clone(),
            files: manifest.files.len(),
            size_bytes: manifest.files.iter().map(|file| file.length).sum(),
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

/// The response to a refused or failed backup, restore or replace, and its
/// metric outcome.
pub(crate) fn backup_error(error: &BackupError) -> (Response, Outcome) {
    let (status, code, outcome) = match error {
        BackupError::Incomplete => (
            StatusCode::CONFLICT,
            ErrorCode::BackupIncomplete,
            Outcome::Refused,
        ),
        BackupError::CorruptManifest(_)
        | BackupError::MissingFile { .. }
        | BackupError::LengthMismatch { .. }
        | BackupError::DigestMismatch { .. }
        | BackupError::CorruptContent { .. }
        | BackupError::Store(StoreError::Corrupt(_)) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorCode::BackupCorrupt,
            Outcome::Refused,
        ),
        BackupError::UnsupportedVersion { .. }
        | BackupError::Store(StoreError::UnsupportedVersion { .. }) => (
            StatusCode::CONFLICT,
            ErrorCode::BackupUnsupportedVersion,
            Outcome::Refused,
        ),
        BackupError::InvalidManifest(_) | BackupError::Store(StoreError::LimitExceeded { .. }) => (
            StatusCode::CONFLICT,
            ErrorCode::BackupUnsupported,
            Outcome::Refused,
        ),
        BackupError::InvalidBackupId => {
            return (invalid(error.to_string()), Outcome::Refused);
        }
        BackupError::AlreadyExists => (
            StatusCode::CONFLICT,
            ErrorCode::BackupExists,
            Outcome::Refused,
        ),
        BackupError::NothingToBackUp => (
            StatusCode::CONFLICT,
            ErrorCode::NothingToBackUp,
            Outcome::Refused,
        ),
        _ => {
            tracing::error!(%error, "backup operation failed; nothing was published");
            return (unavailable("the backup operation failed"), Outcome::Failure);
        }
    };
    (error_response(status, code, error.to_string()), outcome)
}

/// 404 `backup_not_found`.
fn backup_not_found() -> Response {
    error_response(
        StatusCode::NOT_FOUND,
        ErrorCode::BackupNotFound,
        "backup not found".into(),
    )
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
    root: &Path,
    backup_id: &str,
    tenant: &TenantId,
) -> Result<(PathBuf, BackupManifest), Response> {
    if check_backup_id(backup_id).is_err() {
        return Err(backup_not_found());
    }
    let dir = root.join(backup_id);
    if !dir.is_dir() {
        return Err(backup_not_found());
    }
    let manifest = read_manifest(&dir).map_err(|error| backup_error(&error).0)?;
    if backup_tenant(&manifest.record).as_ref() != Some(tenant) {
        return Err(backup_not_found());
    }
    Ok((dir, manifest))
}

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
    let Some(handle) = graph_id(&id).and_then(|id| service.runtime().get(&tenant, &id).ok()) else {
        return not_found();
    };
    let root = match backups.dir() {
        Ok(root) => root.to_path_buf(),
        Err(response) => return response,
    };
    let body: CreateBody = match optional_body(&body) {
        Ok(body) => body,
        Err(response) => return response,
    };
    let id = handle.id().clone();
    let backup_id = body
        .backup_id
        .unwrap_or_else(|| format!("{}-{}", id.as_str(), crate::service::now_to_millis()));
    if check_backup_id(&backup_id).is_err() {
        return invalid("backup_id must be one safe path component of 1 to 128 bytes");
    }
    let record = graphs.data_dir.as_ref().and_then(|data_dir| {
        data_dir
            .catalog()
            .snapshot()
            .graph(id.as_str())
            .map(BackupGraphRecord::from)
    });
    let kind = match record
        .as_ref()
        .map(|r| (r.authority.as_str(), r.persistence.as_str()))
    {
        Some(("knotrel", "wal")) => BackupKind::Durable,
        Some(("external", "snapshot")) => BackupKind::ExternalSnapshot,
        _ => {
            return error_response(
                StatusCode::CONFLICT,
                ErrorCode::BackupUnsupported,
                "only catalogued durable (knotrel/wal) and external/snapshot graphs can be backed up"
                    .into(),
            );
        }
    };
    let record = record.expect("a supported kind has a record");
    if handle.status() == GraphStatus::Loading {
        return graph_loading();
    }
    let _mark = match backups.begin(&id) {
        Ok(mark) => mark,
        Err(response) => return response,
    };
    let started = Instant::now();
    let request = BackupRequest {
        backup_id,
        writer_version: WRITER_VERSION.into(),
        record,
    };
    let snapshots = graphs
        .data_dir
        .as_ref()
        .map(|data_dir| data_dir.catalog().layout().graph(&id).snapshots);
    let attempt = {
        let handle = handle.clone();
        let root = root.clone();
        let request = request.clone();
        let snapshots = snapshots.clone();
        move || take_backup(&handle, kind, &root, &request, snapshots.as_deref())
    };
    let mut taken = joined(tokio::task::spawn_blocking(attempt.clone()).await);
    if matches!(taken, Err(Taken::Backup(BackupError::NothingToBackUp)))
        && kind == BackupKind::Durable
    {
        // A durable graph without a checkpoint gets one first: its log
        // starts at position zero and the backup needs a checkpoint image.
        let target = crate::service::Target::Graph(Arc::new(crate::service::ScopedGraph::new(
            handle.clone(),
            crate::ServerMode::Standalone,
        )));
        match service.checkpoint(&target).await {
            Ok(Ok(_)) => taken = joined(tokio::task::spawn_blocking(attempt).await),
            Ok(Err(refusal)) => {
                tracing::warn!(?refusal, "checkpoint before a backup was refused");
                return crate::api::snapshot_response(Ok(Err(refusal)));
            }
            Err(error) => return crate::api::service_error(error),
        }
    }
    match taken {
        Ok(report) => {
            backups.observe(
                Operation::Backup,
                Outcome::Success,
                report.bytes_written,
                report.records,
                started,
            );
            tracing::info!(
                event = "graph_backup_created",
                graph_id = id.as_str(),
                backup_id = %report.manifest.backup_id,
                kind = kind_name(kind),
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
            if let Ok(location) =
                HeaderValue::from_str(&format!("/v1/backups/{}", report.manifest.backup_id))
            {
                response.headers_mut().insert(header::LOCATION, location);
            }
            response
        }
        Err(Taken::Backup(error)) => {
            let (response, outcome) = backup_error(&error);
            backups.observe(Operation::Backup, outcome, 0, 0, started);
            response
        }
        Err(Taken::Response(response, outcome)) => {
            backups.observe(Operation::Backup, outcome, 0, 0, started);
            response
        }
    }
}

/// Why a backup was not taken.
enum Taken {
    Backup(BackupError),
    Response(Response, Outcome),
}

/// 503 `loading`: the graph is still being restored.
fn graph_loading() -> Response {
    error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorCode::Loading,
        "the graph is loading".into(),
    )
}

/// Takes one backup attempt. Blocking.
fn take_backup(
    handle: &knotrel_runtime::GraphHandle<GraphState>,
    kind: BackupKind,
    root: &Path,
    request: &BackupRequest,
    snapshots: Option<&Path>,
) -> Result<knotrel_storage::backup::BackupReport, Taken> {
    match kind {
        BackupKind::Durable => {
            let stores = handle.read_now(GraphState::durable_stores).map_err(|_| {
                Taken::Response(unavailable("the graph is unavailable"), Outcome::Failure)
            })?;
            let Some((log, checkpoints)) = stores else {
                return Err(Taken::Response(
                    unavailable("the graph has no log"),
                    Outcome::Failure,
                ));
            };
            take_durable_backup(root, request, checkpoints.as_ref(), log.as_ref())
                .map_err(Taken::Backup)
        }
        _ => {
            let path = snapshots.expect("a snapshot graph is catalogued");
            // The store's lock serializes this copy with the graph's own
            // snapshots: a snapshot being published answers busy.
            let store = match LocalStore::open(path, LocalStoreOptions::default()) {
                Ok(store) => store,
                Err(StoreError::Locked) => {
                    return Err(Taken::Response(
                        error_response(
                            StatusCode::CONFLICT,
                            ErrorCode::SnapshotInProgress,
                            "a snapshot of this graph is being taken".into(),
                        ),
                        Outcome::Refused,
                    ));
                }
                Err(error) => return Err(Taken::Backup(BackupError::Store(error))),
            };
            take_snapshot_backup(root, request, &store).map_err(Taken::Backup)
        }
    }
}

/// `GET /v1/backups` query.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ListQuery {
    tenant: Option<String>,
    graph_id: Option<String>,
    limit: Option<String>,
}

#[derive(Serialize)]
struct BackupList {
    backups: Vec<BackupResource>,
    truncated: bool,
}

/// `GET /v1/backups`: the tenant's complete backups, newest first, read
/// from the manifests in the backup directory. Incomplete and invalid sets
/// are skipped. `O(sets)` manifest reads per request.
pub(crate) async fn list(
    Extension(backups): Extension<Arc<Backups>>,
    grant: Option<Extension<Grant>>,
    query: Result<Query<ListQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    let Ok(Query(query)) = query else {
        return invalid("the query parameters are tenant, graph_id and limit, each at most once");
    };
    let tenant = match graph_scope(
        grant.as_deref(),
        query.tenant.as_deref(),
        Action::GraphAdmin,
    ) {
        Ok(tenant) => tenant,
        Err(error) => return scope_error(error),
    };
    let limit = match query.limit.as_deref().map(str::parse::<usize>) {
        None => DEFAULT_LIMIT,
        Some(Ok(limit)) if (1..=MAX_LIMIT).contains(&limit) => limit,
        Some(_) => return invalid(format!("limit must be between 1 and {MAX_LIMIT}")),
    };
    let root = match backups.dir() {
        Ok(root) => root.to_path_buf(),
        Err(response) => return response,
    };
    let graph = query.graph_id;
    let listed = joined(
        tokio::task::spawn_blocking(move || list_manifests(&root, &tenant, graph.as_deref())).await,
    );
    let mut manifests = match listed {
        Ok(manifests) => manifests,
        Err(error) => {
            tracing::error!(%error, "cannot list the backup directory");
            return unavailable("cannot list the backup directory");
        }
    };
    manifests
        .sort_by(|a, b| (b.completed_at_ms, &b.backup_id).cmp(&(a.completed_at_ms, &a.backup_id)));
    let truncated = manifests.len() > limit;
    manifests.truncate(limit);
    let mut response = Json(BackupList {
        backups: manifests.iter().map(BackupResource::new).collect(),
        truncated,
    })
    .into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// The manifests of `tenant`'s complete backups in `root`, optionally of
/// one graph. Blocking.
fn list_manifests(
    root: &Path,
    tenant: &TenantId,
    graph: Option<&str>,
) -> std::io::Result<Vec<BackupManifest>> {
    let mut manifests = Vec::new();
    for entry in std::fs::read_dir(root)? {
        let entry = entry?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let Ok(manifest) = read_manifest(&entry.path()) else {
            continue;
        };
        let mine = backup_tenant(&manifest.record).as_ref() == Some(tenant);
        if mine && graph.is_none_or(|graph| manifest.record.graph_id == graph) {
            manifests.push(manifest);
        }
    }
    Ok(manifests)
}

/// `GET /v1/backups/{backup_id}`.
pub(crate) async fn get(
    Extension(backups): Extension<Arc<Backups>>,
    grant: Option<Extension<Grant>>,
    UrlPath(backup_id): UrlPath<String>,
    query: Result<Query<ScopeQuery>, axum::extract::rejection::QueryRejection>,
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
    let root = match backups.dir() {
        Ok(root) => root.to_path_buf(),
        Err(response) => return response,
    };
    let read = joined(
        tokio::task::spawn_blocking(move || tenant_manifest(&root, &backup_id, &tenant)).await,
    );
    match read {
        Ok((_, manifest)) => {
            let mut response = Json(BackupResource::new(&manifest)).into_response();
            response
                .headers_mut()
                .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
            response
        }
        Err(response) => response,
    }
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
fn graph_id_taken() -> Response {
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
    let root = match backups.dir() {
        Ok(root) => root.to_path_buf(),
        Err(response) => return response,
    };
    if graphs.data_dir.is_none() {
        return error_response(
            StatusCode::CONFLICT,
            ErrorCode::PersistenceUnavailable,
            "a restore needs KNOTREL_DATA_DIR".into(),
        );
    }
    let body: RestoreBody = match optional_body(&body) {
        Ok(body) => body,
        Err(response) => return response,
    };
    let key = match crate::graphs::idempotency_key(&headers) {
        Ok(key) => key,
        Err(message) => return invalid(message),
    };
    let started = Instant::now();
    let request = RestoreRequest {
        tenant,
        key,
        digest: restore_digest(&backup_id, body.keep_graph_id),
        keep_graph_id: body.keep_graph_id,
        backup_id,
        root,
    };
    let backups_task = Arc::clone(&backups);
    let (response, outcome, report) = joined(
        tokio::task::spawn_blocking(move || restore_blocking(&service, &graphs, request)).await,
    );
    let (bytes, records) = report
        .as_ref()
        .map_or((0, 0), |report| (report.bytes_read, report.records));
    backups_task.observe(Operation::Restore, outcome, bytes, records, started);
    response
}

/// A restore request, resolved.
struct RestoreRequest {
    tenant: TenantId,
    key: Option<String>,
    digest: [u8; 32],
    keep_graph_id: bool,
    backup_id: String,
    root: PathBuf,
}

/// The kind of a backup's graph, from its record.
fn backup_kind(record: &BackupGraphRecord) -> Option<GraphKind> {
    let authority = Authority::parse(&record.authority)?;
    let persistence = Persistence::parse(&record.persistence)?;
    GraphKind::new(authority, persistence).ok()
}

/// The record of a restored graph: the backup's engine and descriptive
/// fields, created now.
fn restored_record(record: &BackupGraphRecord) -> Result<GraphRecord, String> {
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
    GraphRecord::new(crate::graphs::unix_now())
        .with_engine(record.engine.clone())
        .and_then(|record| record.with_patch(&patch))
        .map_err(|error| error.to_string())
}

/// 409 `backup_unsupported` with `message`.
fn unsupported(message: String) -> Response {
    error_response(StatusCode::CONFLICT, ErrorCode::BackupUnsupported, message)
}

/// Restores a backup into a new catalogued graph (module documentation).
/// Blocking. Returns the response, the metric outcome and, on success, the
/// materialization report.
fn restore_blocking(
    service: &Service,
    graphs: &Graphs,
    request: RestoreRequest,
) -> (Response, Outcome, Option<RestoreReport>) {
    let started = Instant::now();
    let refused = |response| (response, Outcome::Refused, None);
    let data_dir = graphs.data_dir.as_ref().expect("checked by the handler");
    let catalog = data_dir.catalog();
    let (dir, manifest) = match tenant_manifest(&request.root, &request.backup_id, &request.tenant)
    {
        Ok(found) => found,
        Err(response) => return refused(response),
    };
    let creation = request.key.as_deref().map(|key| CreationKey {
        key,
        request_digest: &request.digest,
    });
    // A retry is answered before any work; the decision is taken again
    // under the catalog's transaction before the publication.
    if let Some(creation) = creation
        && let Some(response) = decided(service, catalog, &request.tenant, creation)
    {
        return refused(response);
    }
    let Some(kind) = backup_kind(&manifest.record).filter(|kind| kind.is_catalogued()) else {
        return refused(unsupported(
            "the backup's graph kind cannot be restored".into(),
        ));
    };
    let residency = match manifest.record.residency.as_str() {
        "bounded" => Residency::Bounded,
        _ => Residency::Resident,
    };
    let record = match restored_record(&manifest.record) {
        Ok(record) => record,
        Err(reason) => return refused(unsupported(format!("the backup's record: {reason}"))),
    };
    let id = if request.keep_graph_id {
        match GraphId::parse(&manifest.record.graph_id) {
            Ok(id) if !id.is_default() => id,
            _ => {
                return refused(unsupported(
                    "the backup's graph identifier is reserved".into(),
                ));
            }
        }
    } else {
        match GraphId::generate() {
            Ok(id) => id,
            Err(error) => {
                return (
                    creation_failure(CreateError::Id(error)),
                    Outcome::Failure,
                    None,
                );
            }
        }
    };
    if request.keep_graph_id && catalog.transaction().graph(&id).is_some() {
        return refused(graph_id_taken());
    }
    let graph = CataloguedGraph::new(
        catalog.layout(),
        id.clone(),
        request.tenant.clone(),
        kind,
        residency,
        record,
    )
    .expect("a catalogued kind");
    let settings = match crate::persistence::settings(&graphs.config, &graph) {
        Ok(settings) => settings,
        Err(reason) => {
            return refused(unsupported(format!(
                "the backup cannot be restored here: {reason}"
            )));
        }
    };
    // Registered first: the tenant's quota and a concurrent restore of the
    // same identifier are refused before anything is written.
    let loading = match service.runtime().register_catalogued(&graph, graphs.limits) {
        Ok(loading) => loading,
        Err(CreateError::IdTaken) => return refused(graph_id_taken()),
        Err(CreateError::TenantQuota) => {
            return refused(creation_failure(CreateError::TenantQuota));
        }
        Err(error) => return (creation_failure(error), Outcome::Failure, None),
    };
    let limits = ImageLimits {
        max_nodes: settings.limits.max_nodes.map(|limit| limit as u64),
        max_edges: settings.limits.max_edges.map(|limit| limit as u64),
    };
    let built = graph
        .dirs
        .create()
        .map_err(|error| Built::Failed(format!("cannot create the graph's directories: {error}")))
        .and_then(|()| materialize(&dir, &manifest, &graph, &limits))
        .and_then(|report| {
            open_restored(&graph, settings, &graphs.config, kind).map(|state| (report, state))
        });
    let (report, state) = match built {
        Ok(built) => built,
        Err(built) => {
            // Nothing is catalogued: remove the partial restore. Startup
            // removes it if this fails.
            let _ = std::fs::remove_dir_all(&graph.dirs.dir);
            drop(loading);
            return match built {
                Built::Backup(error) => {
                    let (response, outcome) = backup_error(&error);
                    (response, outcome, None)
                }
                Built::Replay(reason) => {
                    tracing::warn!(reason, backup_id = %request.backup_id, "restore refused: the backup does not replay");
                    refused(error_response(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        ErrorCode::BackupCorrupt,
                        format!("the backup does not replay: {reason}"),
                    ))
                }
                Built::Failed(reason) => {
                    tracing::error!(reason, backup_id = %request.backup_id, "restore failed; nothing was published");
                    (unavailable("the restore failed"), Outcome::Failure, None)
                }
            };
        }
    };
    let mut txn = catalog.transaction();
    if request.keep_graph_id && txn.graph(&id).is_some() {
        drop(txn);
        let _ = std::fs::remove_dir_all(&graph.dirs.dir);
        return refused(graph_id_taken());
    }
    if let Some(creation) = creation {
        let decision = txn.decide_creation(&request.tenant, creation);
        if decision != CreationDecision::New {
            drop(txn);
            let _ = std::fs::remove_dir_all(&graph.dirs.dir);
            return refused(decision_response(service, &request.tenant, decision));
        }
    }
    if !txn.has_room() {
        drop(txn);
        let _ = std::fs::remove_dir_all(&graph.dirs.dir);
        return refused(server_graph_limit());
    }
    if let Err(error) = txn.publish_creation(&graph, creation, |_| Ok(())) {
        tracing::error!(%error, "restore failed: the catalog was not published");
        return (unavailable("the restore failed"), Outcome::Failure, None);
    }
    let handle = loading
        .finish(state)
        .expect("a catalogued graph is deleted only under the catalog transaction");
    drop(txn);
    let record = handle.record();
    tracing::info!(
        event = "graph_restored",
        graph_id = id.as_str(),
        source_graph_id = %manifest.record.graph_id,
        backup_id = %request.backup_id,
        end_position = report.end_position,
        records = report.records,
        bytes_read = report.bytes_read,
        duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        "graph restored from a backup"
    );
    let body = RestoredResource {
        graph: GraphResource::new(&id, &request.tenant, handle.status(), record.clone()),
        restore: RestoreSummary::new(&report, started),
    };
    let mut response = (StatusCode::CREATED, Json(body)).into_response();
    let headers = response.headers_mut();
    headers.insert(header::ETAG, crate::graphs::etag(record.revision()));
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(
        header::LOCATION,
        HeaderValue::from_str(&format!("/v1/graphs/{}", id.as_str()))
            .expect("graph identifiers are valid header text"),
    );
    (response, Outcome::Success, Some(report))
}

/// The answer to a creation key that is not new, or `None` when it is.
fn decided(
    service: &Service,
    catalog: &knotrel_runtime::GraphCatalog,
    tenant: &TenantId,
    creation: CreationKey<'_>,
) -> Option<Response> {
    let decision = catalog.transaction().decide_creation(tenant, creation);
    (decision != CreationDecision::New).then(|| decision_response(service, tenant, decision))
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

/// Why a restore's files or state could not be built.
enum Built {
    /// The backup was refused (verification) or could not be copied.
    Backup(BackupError),
    /// The materialized graph did not recover: its records do not replay to
    /// their logged outcomes, or its image is incompatible.
    Replay(String),
    /// An I/O or internal failure.
    Failed(String),
}

/// Materializes `manifest`'s backup set `dir` into `graph`'s directories.
/// Blocking.
fn materialize(
    dir: &Path,
    manifest: &BackupManifest,
    graph: &CataloguedGraph,
    limits: &ImageLimits,
) -> Result<RestoreReport, Built> {
    let target = RestoreTarget {
        graph_id: graph.id.as_str(),
        tenant_id: graph.tenant.name(),
        position_shift: 0,
        generation: None,
    };
    match manifest.kind {
        BackupKind::Durable => {
            let base = checkpoint_base(manifest, 0).expect("a zero shift never overflows");
            let log = LocalLogStore::create(
                &graph.dirs.wal,
                graph.id.as_str(),
                base,
                LocalLogOptions::default(),
            )
            .map_err(|error| Built::Failed(format!("cannot create the log: {error}")))?;
            let checkpoints =
                crate::durable::checkpoint_store(&graph.dirs.snapshots).map_err(Built::Failed)?;
            materialize_durable_backup(dir, limits, &target, &checkpoints, &log)
                .map_err(Built::Backup)
        }
        _ => {
            let store = LocalStore::open(&graph.dirs.snapshots, LocalStoreOptions::default())
                .map_err(|error| Built::Failed(format!("cannot open the snapshots: {error}")))?;
            materialize_snapshot_backup(dir, limits, &target, &store).map_err(Built::Backup)
        }
    }
}

/// Builds the state of a materialized graph through the ordinary recovery
/// path. Blocking.
fn open_restored(
    graph: &CataloguedGraph,
    settings: crate::snapshot::GraphSettings,
    config: &ServerConfig,
    kind: GraphKind,
) -> Result<GraphState, Built> {
    if kind.persistence() == Persistence::Wal {
        return crate::durable::open(graph, &settings, config).map_err(Built::Replay);
    }
    let id = graph.id.as_str();
    let dir = crate::snapshot::SnapshotDir::open_graph(
        graph.dirs.snapshots.clone(),
        id,
        graph.tenant.name(),
    )
    .map_err(|error| Built::Failed(format!("cannot open the snapshots: {error}")))?;
    match dir.load(settings).map_err(Built::Replay)? {
        Some(restored) => {
            GraphState::restored(restored, config.dedup_window_size(), id).map_err(Built::Replay)
        }
        None => Err(Built::Replay("the restored snapshot is not usable".into())),
    }
}
