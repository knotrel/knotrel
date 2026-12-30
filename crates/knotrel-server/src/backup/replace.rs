//! `POST /v1/graphs/{graph_id}/replace`: replaces a catalogued graph's
//! content with a backup of the same graph, in place (ADR 0021, decision 6).
//!
//! The backup must be of the graph being replaced (same `GraphId` and
//! tenant) and of its kind: a durable backup for a `knotrel/wal` graph, an
//! `external/snapshot` backup for an `external/snapshot` graph. The graph's
//! record (name, metadata, engine) is kept; only its data is replaced.
//!
//! **Durable graphs.**
//!
//! 1. The backup is read, its tenant and graph checked, verified completely
//!    and staged in `graphs/<graph_id>.replace/` at positions shifted past
//!    the graph's current one, then opened through recovery to check that
//!    its records replay. The graph keeps serving meanwhile.
//! 2. One exclusive job on the graph publishes it: writes admitted before
//!    it complete first. If writes landed since the staging, the lock is let
//!    go, the backup copied to this node's disk, and the job repeated: it is
//!    staged again at the new position from that copy, under the lock, so
//!    the backup directory is never read under it. The graph's log and
//!    checkpoint stores are closed, the staged files are swapped in
//!    ([`knotrel_runtime::DataLayout::swap_replacement`], the publication
//!    point) and the graph is recovered from them. Later requests see the
//!    restored graph, at a state version after every one a client has seen.
//! 3. A refusal or failure before the swap leaves the graph usable and
//!    unchanged. A failed swap renames the files back and the graph is
//!    recovered from them; if that fails too, the graph is failed and
//!    startup finishes the rollback.
//!
//! **`external/snapshot` graphs** follow the same staging and swap, and
//! start a new generation that is never ready before the feeder's barrier
//! ([`snapshot`]).

use super::*;

use knotrel_runtime::{GraphCatalog, GraphHandle};

mod snapshot;

/// `POST /v1/graphs/{graph_id}/replace` body.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplaceBody {
    backup_id: String,
}

/// The backup a replace restores, with the graph's settings.
struct Source<'a> {
    /// The backup set.
    set: Set<'a>,
    storage: &'a BackupStorage,
    /// Its manifest, read when the request was checked.
    manifest: &'a BackupManifest,
    /// The replaced graph's settings (engine, limits).
    settings: crate::snapshot::GraphSettings,
}

impl Source<'_> {
    /// The bytes of the backup's files: the restored graph's estimate
    /// ([`crate::residency::restore_estimate`]).
    fn stored_bytes(&self) -> u64 {
        self.manifest.files.iter().map(|file| file.length).sum()
    }
}

/// A replace request, checked.
struct ReplaceRequest {
    handle: GraphHandle<GraphState>,
    tenant: TenantId,
    backup_id: String,
    storage: BackupStorage,
    /// Its turn on the backup directory.
    _turn: tokio::sync::OwnedSemaphorePermit,
    /// Held until the replace ends: no backup or other replace of the
    /// graph runs meanwhile, so nothing else holds its stores.
    _mark: JobMark,
    /// In cluster mode, held until the replace ends: a move's cutover waits
    /// for it (ADR 0028).
    _write: Option<crate::migration::source::WriteTicket>,
}

/// `POST /v1/graphs/{graph_id}/replace`.
pub(crate) async fn replace(
    State(service): State<Service>,
    Extension(graphs): Extension<Arc<Graphs>>,
    Extension(backups): Extension<Arc<Backups>>,
    grant: Option<Extension<Grant>>,
    UrlPath(id): UrlPath<String>,
    query: Result<Query<ScopeQuery>, axum::extract::rejection::QueryRejection>,
    body: Bytes,
) -> Response {
    let request = match prepare(&service, &backups, grant.as_deref(), &id, query, &body).await {
        Ok(request) => request,
        Err(response) => return response,
    };
    let started = Instant::now();
    let replaced = joined(
        tokio::task::spawn_blocking(move || replace_blocking(&service, &graphs, &request, started))
            .await,
    );
    match replaced {
        Ok((response, report)) => {
            let (bytes, records) = (report.bytes_read, report.records);
            backups.observe(
                Operation::Replace,
                Outcome::Success,
                bytes,
                records,
                started,
            );
            response
        }
        Err((response, outcome)) => {
            backups.observe(Operation::Replace, outcome, 0, 0, started);
            response
        }
    }
}

/// Checks a replace request before the backup directory is used. In
/// cluster mode only the graph's owner replaces it
/// ([`crate::cluster::owned_graph`]), and not while a move of the graph is
/// open ([`crate::migration::source::admit_replace`]).
async fn prepare(
    service: &Service,
    backups: &Arc<Backups>,
    grant: Option<&Grant>,
    id: &str,
    query: Result<Query<ScopeQuery>, axum::extract::rejection::QueryRejection>,
    body: &Bytes,
) -> Result<ReplaceRequest, Response> {
    let Query(query) = query.map_err(scope_only)?;
    let tenant =
        graph_scope(grant, query.tenant.as_deref(), Action::GraphAdmin).map_err(scope_error)?;
    let handle = crate::cluster::owned_graph(service, &tenant, id)
        .await
        .map_err(|response| *response)?;
    // Refused first while the graph moves, then admitted again after the
    // wait for a turn: a move's cutover does not wait for that.
    drop(admit(service, &handle).await?);
    let share = backups.share()?;
    let body: ReplaceBody = serde_json::from_slice(body).map_err(body_invalid)?;
    let turn = share.job().await;
    let write = admit(service, &handle).await?;
    let mark = backups.begin(handle.id())?;
    Ok(ReplaceRequest {
        handle,
        tenant,
        backup_id: body.backup_id,
        storage: share.storage.clone(),
        _turn: turn,
        _mark: mark,
        _write: write,
    })
}

/// In cluster mode, the ticket that a move's cutover of the graph waits for,
/// or the refusal while a move is open.
async fn admit(
    service: &Service,
    handle: &GraphHandle<GraphState>,
) -> Result<Option<crate::migration::source::WriteTicket>, Response> {
    match service.cluster() {
        Some(cluster) => crate::migration::source::admit_replace(cluster, handle.id())
            .await
            .map(Some)
            .map_err(|response| *response),
        None => Ok(None),
    }
}

/// 422 for a body that is not `{"backup_id": "..."}`.
fn body_invalid(error: serde_json::Error) -> Response {
    invalid(format!(
        "the body must be {{\"backup_id\": \"...\"}}: {error}"
    ))
}

/// 503 `unavailable`: the graph admits no more work now (its lanes are
/// full, its tenant's quota is reached or it is being deleted).
fn admission_refused(_: knotrel_runtime::AdmitError) -> Refusal {
    refused(unavailable("the graph cannot take a replace now; retry"))
}

/// 409 `backup_unsupported`: only catalogued durable and `external/snapshot`
/// graphs are replaced, each from a backup of its own kind.
fn not_replaceable() -> Refusal {
    refused(unsupported(
        "only catalogued graphs are replaced, a durable (knotrel/wal) graph from a durable \
         backup and an external/snapshot graph from an external/snapshot backup"
            .into(),
    ))
}

/// 409 `snapshot_in_progress`: a checkpoint holds the graph's stores.
fn checkpoint_running() -> Refusal {
    refused(error_response(
        StatusCode::CONFLICT,
        ErrorCode::SnapshotInProgress,
        "a checkpoint of this graph is being published; retry the replace".into(),
    ))
}

/// The catalogued description of a graph, with its current record, if its
/// persistence is that of `backup`.
pub(crate) fn current_graph(
    catalog: &GraphCatalog,
    handle: &GraphHandle<GraphState>,
    tenant: &TenantId,
    backup: BackupKind,
) -> Result<CataloguedGraph, Refusal> {
    let record = catalog
        .snapshot()
        .graph(handle.id().as_str())
        .map(BackupGraphRecord::from)
        .ok_or_else(not_replaceable)?;
    let kind = backup_kind(&record)
        .filter(|kind| {
            matches!(
                (kind.persistence(), backup),
                (Persistence::Wal, BackupKind::Durable)
                    | (Persistence::Snapshot, BackupKind::ExternalSnapshot)
            )
        })
        .ok_or_else(not_replaceable)?;
    Ok(CataloguedGraph::new(
        catalog.layout(),
        handle.id().clone(),
        tenant.clone(),
        kind,
        residency_of(&record),
        handle.record().clone(),
    )
    .expect("a catalogued kind"))
}

/// Replaces the graph (module documentation). Blocking.
fn replace_blocking(
    service: &Service,
    graphs: &Graphs,
    request: &ReplaceRequest,
    started: Instant,
) -> Result<(Response, RestoreReport), Refusal> {
    let data_dir = graphs
        .data_dir
        .as_ref()
        .expect("a backup directory needs a data directory");
    let catalog = data_dir.catalog();
    let id = request.handle.id();
    let storage = &request.storage;
    let manifest =
        tenant_manifest(storage, &request.backup_id, &request.tenant).map_err(refused)?;
    let graph = current_graph(catalog, &request.handle, &request.tenant, manifest.kind)?;
    if manifest.record.graph_id != id.as_str() {
        return Err(refused(unsupported(format!(
            "backup {} is of graph {}, not of {}: a replace keeps the graph's identifier",
            manifest.backup_id,
            manifest.record.graph_id,
            id.as_str()
        ))));
    }
    let settings =
        crate::persistence::settings(&graphs.config, &graph).map_err(not_restorable_here)?;
    let mut staging = graph.clone();
    staging.dirs = catalog.layout().replace_staging(id);
    let source = Source {
        set: Set::Shared(storage, &manifest.backup_id),
        storage,
        manifest: &manifest,
        settings,
    };
    let published = if graph.kind.persistence() == Persistence::Snapshot {
        snapshot::publish(service, request, &source, &staging, catalog.layout())
    } else {
        publish_durable(service, graphs, request, &source, &graph, &staging)
    };
    // Moved into place by a published replace; a leftover otherwise.
    discard(&staging);
    let report = published?;
    let record = request.handle.record();
    tracing::info!(
        event = "graph_replaced",
        graph_id = id.as_str(),
        backup_id = %request.backup_id,
        end_position = report.end_position,
        records = report.records,
        bytes_read = report.bytes_read,
        duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        "graph replaced from a backup"
    );
    let body = RestoredResource {
        graph: GraphResource::new(
            id,
            &request.tenant,
            request.handle.status(),
            record.clone(),
            crate::graphs::Residence::of(&request.handle),
        ),
        restore: RestoreSummary::new(&report, started),
    };
    let mut response = (StatusCode::OK, Json(body)).into_response();
    let headers = response.headers_mut();
    headers.insert(header::ETAG, crate::graphs::etag(record.revision()));
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    Ok((response, report))
}

/// Publishes a staged durable replace (module documentation, steps 2 and
/// 3). Blocking.
fn publish_durable(
    service: &Service,
    graphs: &Graphs,
    request: &ReplaceRequest,
    source: &Source<'_>,
    graph: &CataloguedGraph,
    staging: &CataloguedGraph,
) -> Result<RestoreReport, Refusal> {
    let data_dir = graphs
        .data_dir
        .as_ref()
        .expect("a backup directory needs a data directory");
    let catalog = data_dir.catalog();
    let id = request.handle.id();
    let settings = source.settings;
    let stage = |set, position| {
        stage(
            set,
            source.manifest,
            staging,
            settings,
            &graphs.config,
            position,
        )
    };
    // The job's pin keeps the graph loaded until the swap settles; a bare
    // handle does not (ADR 0020, decision 7).
    let admitted = request
        .handle
        .admit(knotrel_runtime::Lane::Shared)
        .map_err(admission_refused)?;
    let job = tokio::runtime::Handle::current().block_on(admitted.start());
    service
        .make_resident(&job)
        .map_err(crate::api::service_error)
        .map_err(refused)?;
    let position = request
        .handle
        .read_now(GraphState::durable_position)
        .map_err(graph_unavailable)
        .map_err(refused)?
        .expect("a catalogued knotrel/wal graph has a log");
    let staged = stage(source.set, position)?;
    // The restored graph's full size, held until the swap settles: the
    // previous content stays counted meanwhile (ADR 0020, decision 5).
    let estimate = crate::residency::restore_estimate(source.stored_bytes());
    let reservation = crate::residency::reserve(service, &request.tenant, Some(id), estimate)
        .map_err(memory_refusal)?;
    let copy = staging.dirs.dir.join(LOCAL_SET);
    let local = copy.join(&source.manifest.backup_id);
    let publish = |copied: bool| {
        request.handle.write_now(|state| {
            // Since the request was admitted.
            if state.is_replicated() {
                return Err(refused(crate::cluster::replicated()));
            }
            let current = state
                .durable_position()
                .expect("a catalogued knotrel/wal graph has a log");
            // Writes admitted before this job completed since the staging.
            let report = match (current == position, copied) {
                (true, _) => staged.clone(),
                (false, true) => stage(Set::Local(&local), current)?,
                (false, false) => return Ok(None),
            };
            remove_tree(&copy).map_err(failed)?;
            state
                .close_durable()
                .then_some(())
                .ok_or_else(checkpoint_running)?;
            // Afterwards the graph's files are complete either way: the
            // restored ones, or the previous ones renamed back.
            let swapped = catalog.layout().swap_replacement(id);
            let reopened = crate::durable::open(graph, &settings, &graphs.config);
            *state = reopened.map_err(|reason| unrecoverable(&request.handle, &reason))?;
            swapped.map(|()| Some(report)).map_err(failed)
        })
    };
    #[cfg(test)]
    staged_hook::run(id);
    let mut published = publish(false);
    if matches!(published, Ok(Ok(None))) {
        // The backup directory is never read under the lock: it may be slow
        // or hang. The set is copied to this node's disk, off the lock, and
        // staged again from there, under it.
        source
            .storage
            .copy_to(&source.manifest.backup_id, &copy)
            .map_err(backup_refusal)?;
        #[cfg(test)]
        staged_hook::run(id);
        published = publish(true);
    }
    let report = published.map_err(graph_unavailable).map_err(refused)?;
    drop(reservation);
    drop(job);
    report.map(|report| report.expect("the second attempt has a local copy to stage"))
}

/// The local copy of a backup set, in the staging directory of the replace
/// that made it: whatever removes that directory removes it.
const LOCAL_SET: &str = "set";

/// Removes directory `dir` if it exists.
fn remove_tree(dir: &Path) -> std::io::Result<()> {
    match std::fs::remove_dir_all(dir) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

/// Lets a test act on a graph between the staging of its replace and the
/// exclusive lock.
#[cfg(test)]
pub(crate) mod staged_hook {
    use std::sync::Mutex;

    use knotrel_runtime::GraphId;

    type Hook = Box<dyn FnMut() + Send>;

    static HOOKS: Mutex<Vec<(String, Hook)>> = Mutex::new(Vec::new());

    /// Runs `hook` before every lock taken by a replace of graph `id`.
    pub(crate) fn set(id: &str, hook: Hook) {
        HOOKS.lock().unwrap().push((id.to_owned(), hook));
    }

    pub(super) fn run(id: &GraphId) {
        let found = {
            let mut hooks = HOOKS.lock().unwrap();
            let index = hooks.iter().position(|(graph, _)| graph == id.as_str());
            index.map(|index| hooks.remove(index))
        };
        if let Some((graph, mut hook)) = found {
            hook();
            HOOKS.lock().unwrap().push((graph, hook));
        }
    }
}

/// Fails a graph whose files did not recover after its stores were closed
/// for a replace: it is never served again, and startup recovers it (and
/// finishes the rollback of an interrupted swap).
fn unrecoverable(handle: &GraphHandle<GraphState>, reason: &str) -> Refusal {
    handle.fail();
    failed(format!(
        "graph {} did not recover after a replace and is failed until restart: {reason}",
        handle.id().as_str()
    ))
}

/// Stages durable backup `set` for a replace of a graph at `position`:
/// every position is shifted past it, so the restored graph's checkpoint
/// and state version follow every one a client has seen. The staged graph
/// is opened through recovery and closed again. Blocking.
fn stage(
    set: Set<'_>,
    manifest: &BackupManifest,
    staging: &CataloguedGraph,
    settings: crate::snapshot::GraphSettings,
    config: &ServerConfig,
    position: u64,
) -> Result<RestoreReport, Refusal> {
    match set {
        Set::Shared(..) => discard(staging),
        // The copy is in the staging directory: only the graph's files go.
        Set::Local(_) => remove_tree(&staging.dirs.wal)
            .and_then(|()| remove_tree(&staging.dirs.snapshots))
            .map_err(failed)?,
    }
    staging.dirs.create().map_err(failed)?;
    let shift = position.checked_add(1).ok_or_else(position_overflow)?;
    let report = materialize(set, manifest, staging, &image_limits(settings), shift)?;
    drop(open_restored(staging, settings, config, staging.kind)?);
    Ok(report)
}

/// 409 `backup_unsupported`: the shifted positions would overflow.
pub(super) fn position_overflow() -> Refusal {
    refused(unsupported(
        "the graph's position leaves no room for the backup's positions".into(),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn refusals_answer_their_codes() {
        assert_eq!(checkpoint_running().0.status(), StatusCode::CONFLICT);
        assert_eq!(position_overflow().0.status(), StatusCode::CONFLICT);
        assert_eq!(not_replaceable().1, Outcome::Refused);
        let busy = admission_refused(knotrel_runtime::AdmitError::Deleting);
        assert_eq!(busy.0.status(), StatusCode::SERVICE_UNAVAILABLE);
        let error = serde_json::from_slice::<ReplaceBody>(b"{}").unwrap_err();
        assert_eq!(
            body_invalid(error).status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
    }

    #[test]
    fn a_graph_left_without_a_state_is_failed() {
        let service = Service::new(
            knotrel_core::ConnectivityGraph::default(),
            1,
            crate::Lifecycle::new(),
        );
        let handle = service
            .runtime()
            .get(&TenantId::local_default(), &GraphId::default_graph())
            .unwrap();
        let refusal = unrecoverable(&handle, "the files do not recover");
        assert_eq!(refusal.1, Outcome::Failure);
        assert!(handle.read_now(|_| ()).is_err());
    }
}
