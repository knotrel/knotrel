//! The internal listener: the source side of a migration transfer over HTTP
//! ([ADR 0029] decisions 1 and 2), and the backup listing of cluster-wide
//! backup discovery ([`crate::backup::discovery`], ADR 0046), refused
//! until internal mutual TLS is active.
//!
//! In cluster mode the server binds `KNOTREL_CLUSTER_INTERNAL_LISTEN` and
//! serves only these routes there, never a client route:
//!
//! | Method and path | Answer |
//! |---|---|
//! | `POST /internal/v1/transfers/{graph_id}` | opens the transfer: `{"checkpoint_position": "<decimal>"}` |
//! | `GET /internal/v1/transfers/{graph_id}/checkpoint` | the pinned checkpoint, `application/octet-stream` |
//! | `GET /internal/v1/transfers/{graph_id}/records?after=<n>[&up_to=<n>][&max_bytes=<n>]` | one record chunk, `application/octet-stream` |
//! | `POST /internal/v1/transfers/{graph_id}/cutover` | the write cutover: `{"cutover_position": "<decimal>"}` |
//! | `GET /internal/v1/transfers/{graph_id}/image` | the image of snapshot P of a `source_managed` graph, `application/octet-stream` |
//! | `GET /internal/v1/backups?tenant=&graph_id=&limit=` | this node's backups of one tenant, metadata only ([`crate::backup::discovery`]) |
//!
//! A durable graph moves as its checkpoint and log records: the first three
//! routes, then the cutover. A `source_managed` graph persisted as snapshots
//! moves as one image ([`super::image`]): the cutover takes the snapshot
//! and answers its identifier as P, then the image route serves it.
//!
//! Every transfer request carries the migration's epoch, destination and transfer
//! token in the [`EPOCH_HEADER`], [`DESTINATION_HEADER`] and
//! [`TOKEN_HEADER`] headers. Opening checks them against the control plane
//! before anything else is read; later requests must repeat them exactly
//! (see [`Exports`]). A refusal is an error object, as on the client API:
//! `{"error": {"code": "...", "message": "..."}}`.
//!
//! The routes, headers and refusals are specified in
//! `docs/openapi-internal.yaml`, apart from the client API.
//!
//! With `KNOTREL_CLUSTER_INTERNAL_TLS=off` (the default) the listener does
//! not authenticate its peers: only cluster nodes may reach it, over a
//! channel that authenticates and encrypts (conditions of a supported
//! deployment, ADR 0029 decision 3).
//!
//! With `mutual` ([ADR 0034]) it accepts only TLS 1.3 connections with a
//! client certificate that verifies against the internal CA
//! ([`crate::internal::server`]), and every transfer request, before
//! anything else is read, must come from the node it names as the
//! destination: the client certificate must identify that node among the
//! live registrations ([ADR 0033] decision 3). Otherwise it answers 403
//! `transfer_refused` and writes an `internal_peer_refused` audit event.
//! The epoch, destination and token checks stay: the token becomes a
//! second factor.
//!
//! [ADR 0029]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md
//! [ADR 0033]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0033-node-identity-and-certificate-binding.md
//! [ADR 0034]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0034-internal-listener-mutual-tls.md

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::rejection::QueryRejection;
use axum::extract::{Extension, Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use knotrel_cluster::{
    ClusterNodeId, ControlPlane, ControlPlaneError, Epoch, GraphId, MigrationRecord,
    MigrationState, SourceStatus, TransferRequest, Versioned,
};
use knotrel_runtime::{GraphHandle, Lane, ResidencyState};
use knotrel_storage::wal::CommitPosition;
use serde::Deserialize;

use super::image::Kind;
use super::source::{Final, Snapshotter};
use super::transfer::{ExportError, ExportHandle, Exports};
use crate::cluster::telemetry::TlsSide;
use crate::internal::server::serve as serve_tls;
use crate::internal::{InternalTls, PeerChain, identity};
use crate::service::{GraphState, ScopedGraph, Service, Target};

/// A durable graph's log and checkpoint stores.
type DurableStores = (
    Arc<dyn knotrel_storage::wal::LogStore>,
    Arc<dyn knotrel_storage::checkpoint::CheckpointStore + Send + Sync>,
);

/// The header with the migration's epoch, a decimal integer.
pub(crate) const EPOCH_HEADER: &str = "x-knotrel-transfer-epoch";
/// The header with the destination node's identifier.
pub(crate) const DESTINATION_HEADER: &str = "x-knotrel-transfer-destination";
/// The header with the migration's transfer token (hexadecimal).
pub(crate) const TOKEN_HEADER: &str = "x-knotrel-transfer-token";

/// The route that opens a transfer.
pub(crate) const OPEN_ROUTE: &str = "/internal/v1/transfers/{graph_id}";
/// The route of the pinned checkpoint.
pub(crate) const CHECKPOINT_ROUTE: &str = "/internal/v1/transfers/{graph_id}/checkpoint";
/// The route of the record chunks.
pub(crate) const RECORDS_ROUTE: &str = "/internal/v1/transfers/{graph_id}/records";
/// The route of the source's write cutover.
pub(crate) const CUTOVER_ROUTE: &str = "/internal/v1/transfers/{graph_id}/cutover";

/// The route of a `source_managed` graph's image.
pub(crate) const IMAGE_ROUTE: &str = "/internal/v1/transfers/{graph_id}/image";

/// How long the listener waits before binding again after a failure.
const BIND_RETRY: Duration = Duration::from_secs(5);

/// The listener's shared state.
#[derive(Clone)]
struct Internal {
    service: Service,
    exports: Arc<Exports>,
    /// The data directory, where a `source_managed` graph keeps the
    /// snapshots it moves as.
    data_dir: Option<Arc<crate::persistence::Persistence>>,
    /// Internal mutual TLS: every request's client certificate must
    /// identify the node it needs. `None` with `off`.
    tls: Option<Arc<InternalTls>>,
}

/// The routes of the internal listener, for a node with data directory
/// `data_dir` and backup directory `backup_dir`. The backup listing
/// refuses every request unless `backup_discovery` (ADR 0046). The node's
/// internal mutual TLS, if any, comes from `service`'s cluster node.
pub(crate) fn router(
    service: Service,
    exports: Arc<Exports>,
    data_dir: Option<Arc<crate::persistence::Persistence>>,
    backup_dir: Option<std::path::PathBuf>,
    backup_discovery: bool,
) -> Router {
    let tls = service
        .cluster()
        .and_then(|cluster| cluster.internal_tls().cloned());
    let listing = crate::backup::discovery::internal_routes(
        backup_dir,
        backup_discovery,
        tls.clone(),
        service.cluster().cloned(),
    );
    Router::new()
        .route(OPEN_ROUTE, post(open))
        .route(CHECKPOINT_ROUTE, get(checkpoint))
        .route(RECORDS_ROUTE, get(records))
        .route(CUTOVER_ROUTE, post(cutover))
        .route(IMAGE_ROUTE, get(image))
        .with_state(Internal {
            service,
            exports,
            data_dir,
            tls,
        })
        .merge(listing)
}

/// Binds the internal listener and serves [`router`] on it, in cluster mode
/// when the node runs background tasks inside a Tokio runtime: over plain
/// HTTP, or over mutual TLS only ([`crate::internal::server`]). A failed
/// bind is logged and retried every five seconds: moves from or to this
/// node fail meanwhile, and nothing else is affected.
pub(crate) fn start(service: &Service, exports: Arc<Exports>, config: &crate::ServerConfig) {
    let (Some(cluster), Some(settings)) = (service.cluster(), config.cluster()) else {
        return;
    };
    if !cluster.runs_background() {
        return;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let address = settings.internal_listen();
    let app = router(
        service.clone(),
        exports,
        config.persistence().cloned(),
        config.backup_dir().map(std::path::Path::to_path_buf),
        settings.backup_discovery(),
    );
    // Serves until the runtime stops: accept errors are retried inside.
    if let Some(tls) = cluster.internal_tls().cloned() {
        handle.spawn(async move { serve_tls(bind(address).await, app, tls).await });
    } else {
        handle.spawn(async move { axum::serve(bind(address).await, app).await });
    }
}

/// Binds `address`, retrying every five seconds after a failure.
async fn bind(address: std::net::SocketAddr) -> tokio::net::TcpListener {
    loop {
        match tokio::net::TcpListener::bind(address).await {
            Ok(listener) => {
                tracing::info!(%address, "internal listener for migrations");
                return listener;
            }
            Err(error) => {
                tracing::error!(%address, %error, "cannot bind the internal listener; retrying");
                tokio::time::sleep(BIND_RETRY).await;
            }
        }
    }
}

/// A refusal of the internal listener.
#[derive(Debug)]
struct Refusal {
    status: StatusCode,
    code: &'static str,
    message: String,
}

impl Refusal {
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
        }
    }
}

impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        let body = serde_json::json!({"error": {"code": self.code, "message": self.message}});
        (self.status, axum::Json(body)).into_response()
    }
}

impl From<ControlPlaneError> for Refusal {
    fn from(error: ControlPlaneError) -> Self {
        ExportError::ControlPlane(error).into()
    }
}

impl From<ExportError> for Refusal {
    fn from(error: ExportError) -> Self {
        let (status, code) = match &error {
            ExportError::Refused => (StatusCode::FORBIDDEN, "transfer_refused"),
            ExportError::NoCheckpoint => (StatusCode::CONFLICT, "no_checkpoint"),
            ExportError::Gap { .. } => (StatusCode::CONFLICT, "transfer_gap"),
            ExportError::ControlPlane(_) | ExportError::Storage(_) | ExportError::Stopped => {
                (StatusCode::SERVICE_UNAVAILABLE, "transfer_unavailable")
            }
        };
        Self::new(status, code, error.to_string())
    }
}

/// 400 `invalid_transfer_request`.
fn invalid(message: &str) -> Refusal {
    Refusal::new(StatusCode::BAD_REQUEST, "invalid_transfer_request", message)
}

/// The transfer request a request presents: its path's graph and its
/// headers.
fn presented(graph_id: &str, headers: &HeaderMap) -> Result<TransferRequest, Refusal> {
    let invalid = |what: &str| invalid(&format!("missing or invalid {what}"));
    let text = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
    let graph = GraphId::new(graph_id).map_err(|_| invalid("graph identifier"))?;
    let epoch = text(EPOCH_HEADER)
        .and_then(|value| value.parse::<u64>().ok())
        .map(Epoch::new)
        .ok_or_else(|| invalid(EPOCH_HEADER))?;
    let destination = text(DESTINATION_HEADER)
        .and_then(|value| ClusterNodeId::new(value).ok())
        .ok_or_else(|| invalid(DESTINATION_HEADER))?;
    let token = text(TOKEN_HEADER)
        .filter(|value| !value.is_empty())
        .ok_or_else(|| invalid(TOKEN_HEADER))?
        .to_owned();
    Ok(TransferRequest {
        graph,
        epoch,
        destination,
        token,
    })
}

/// Checks, with internal mutual TLS, that the client certificate of the
/// request (`peer`) identifies `node`, the destination the request names,
/// before anything about `graph` is read (ADR 0034 decision 3). Without
/// internal TLS there is nothing to check.
///
/// A refusal is 403 `transfer_refused`, counted and written as an
/// `internal_peer_refused` audit event; registrations that cannot be read
/// are 503 `transfer_unavailable`. Costs one read of the registrations and
/// one name check per registered node.
async fn identified(
    internal: &Internal,
    cluster: &crate::cluster::ClusterNode,
    peer: Option<&PeerChain>,
    node: &ClusterNodeId,
    graph: &GraphId,
) -> Result<(), Refusal> {
    let Some(tls) = &internal.tls else {
        return Ok(());
    };
    let registrations = cluster.plane().nodes_with_creation().await?;
    let registered = identity::registered(registrations);
    let chain = peer.map_or(&[][..], |peer| &peer.0[..]);
    let Err(reason) = identity::verify_client(&tls.current(), chain, node, &registered) else {
        return Ok(());
    };
    tls.telemetry()
        .internal_tls_refusal(TlsSide::Listener, reason);
    let message = format!("the client certificate does not identify node {node}: {reason}");
    crate::cluster::audit::Event::new(crate::cluster::audit::Kind::InternalPeerRefused, cluster)
        .graph(graph)
        .refused(&message);
    Err(Refusal::new(
        StatusCode::FORBIDDEN,
        "transfer_refused",
        message,
    ))
}

/// The cluster node, or 404 `not_found` without cluster mode.
fn cluster_of(internal: &Internal) -> Result<&crate::cluster::ClusterNode, Refusal> {
    internal
        .service
        .cluster()
        .ok_or_else(|| Refusal::new(StatusCode::NOT_FOUND, "not_found", "cluster mode is off"))
}

/// Checks `request` against the control plane: the open move it names.
async fn verified(
    cluster: &crate::cluster::ClusterNode,
    request: &TransferRequest,
) -> Result<Versioned<MigrationRecord>, Refusal> {
    match cluster.plane().verify_transfer(request.clone()).await {
        Ok(record) => Ok(record),
        Err(ControlPlaneError::Conflict(_)) => Err(ExportError::Refused.into()),
        Err(error) => Err(error.into()),
    }
}

/// 409 `graph_not_served`.
fn not_served() -> Refusal {
    Refusal::new(
        StatusCode::CONFLICT,
        "graph_not_served",
        "this node does not serve the graph",
    )
}

/// The graph of a verified `request` that this node serves, with its kind
/// of move: `None` for a graph that does not move.
async fn owned(
    internal: &Internal,
    cluster: &crate::cluster::ClusterNode,
    request: &TransferRequest,
) -> Result<(GraphHandle<GraphState>, Option<Kind>), Refusal> {
    let entry = cluster
        .entry(request.graph.clone())
        .await?
        .ok_or_else(not_served)?;
    let tenant = crate::cluster::runtime_tenant(&entry.value.tenant);
    let handle = crate::graphs::graph_id(request.graph.as_str())
        .and_then(|id| internal.service.runtime().get(&tenant, &id).ok())
        .filter(|handle| cluster.serves(handle.id()))
        .ok_or_else(not_served)?;
    let kind = crate::cluster::decode_record(&entry.value.record)
        .and_then(|record| super::image::kind(&record.record));
    Ok((handle, kind))
}

/// Loads the graph of `handle` if it was evicted. It then stays in memory
/// for as long as `handle` lives: an eviction never unloads a graph that has
/// a handle. The handle alone is not enough for a graph that was unloaded,
/// or was being unloaded, when it was taken.
async fn loaded(service: &Service, handle: &GraphHandle<GraphState>) -> Result<(), Refusal> {
    if handle.residency_state() == ResidencyState::Resident {
        return Ok(());
    }
    let refused = |reason: String| {
        Refusal::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "transfer_unavailable",
            format!("the graph cannot be loaded now: {reason}; retry"),
        )
    };
    let admitted = handle.admit(Lane::Shared);
    let job = admitted.map_err(|error| refused(error.to_string()))?;
    let job = job.start().await;
    let service = service.clone();
    tokio::task::spawn_blocking(move || service.make_resident(&job))
        .await
        .map_err(|error| refused(error.to_string()))?
        // The service or its loader logged the cause.
        .map_err(|_| refused("no memory for it, or its files cannot be read".into()))
}

/// The durable graph of a verified `request` that this node serves, with
/// its log and checkpoint stores. It stays in memory while the returned
/// handle lives ([`loaded`]).
async fn served(
    internal: &Internal,
    cluster: &crate::cluster::ClusterNode,
    request: &TransferRequest,
) -> Result<(GraphHandle<GraphState>, DurableStores), Refusal> {
    let (handle, _) = owned(internal, cluster, request).await?;
    loaded(&internal.service, &handle).await?;
    // A graph that cannot be read (it failed or is being removed) is not
    // served either.
    let stores = handle
        .read_now(GraphState::durable_stores)
        .ok()
        .ok_or_else(not_served)?
        .ok_or_else(|| {
            Refusal::new(
                StatusCode::CONFLICT,
                "graph_not_durable",
                "only a durable graph's log is transferred",
            )
        })?;
    Ok((handle, stores))
}

/// `POST /internal/v1/transfers/{graph_id}`: checks the request against the
/// control plane, then exports the graph this node serves. A graph without
/// a checkpoint gets one first.
async fn open(
    State(internal): State<Internal>,
    peer: Option<Extension<PeerChain>>,
    Path(graph_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, Refusal> {
    let request = presented(&graph_id, &headers)?;
    let cluster = cluster_of(&internal)?;
    identified(
        &internal,
        cluster,
        peer.as_deref(),
        &request.destination,
        &request.graph,
    )
    .await?;
    let plane = Arc::clone(cluster.plane());
    // Nothing about the graph is read before the request is verified.
    verified(cluster, &request).await?;
    let (handle, stores) = served(&internal, cluster, &request).await?;
    let export = |(log, checkpoints)| {
        internal.exports.open(
            plane.as_ref(),
            request.clone(),
            handle.id().as_str(),
            log,
            checkpoints,
        )
    };
    let (position, export) = match export(stores.clone()).await {
        Err(ExportError::NoCheckpoint) => {
            let target = Target::Graph(Arc::new(ScopedGraph::new(
                handle.clone(),
                crate::ServerMode::Standalone,
            )));
            // If the checkpoint fails, the second open reports it again.
            let _ = internal.service.checkpoint(&target).await;
            export(stores).await?
        }
        other => other?,
    };
    tokio::spawn(expire(
        plane,
        Arc::clone(&internal.exports),
        export,
        request,
        handle,
    ));
    let body = serde_json::json!({"checkpoint_position": position.get().to_string()});
    Ok(axum::Json(body).into_response())
}

/// Closes `export`, opened for `request`, as soon as its move has ended, so
/// a move aborted while copying (by the destination, by the source, after a
/// restart of either, or because the destination left the cluster) does
/// not keep holding the log. Ends once the export is closed or replaced.
///
/// Until then the task holds the graph's handle, so the graph is not
/// evicted: the export keeps the log open, and an evicted graph could not
/// open it to load again.
///
/// The task watches the migration records in the control plane and checks
/// the request again ([`ControlPlane::verify_transfer`]) on every change to
/// the record of the export's graph: the check reads only that record and
/// its token, which change with it. It also checks every
/// [`Exports::check_every`], the safety net for a watch that broke; a
/// broken watch is opened again after that check, so a control plane that
/// keeps failing costs one check per interval.
///
/// # Cost
///
/// One watch of the migration records per open export, at most one per
/// graph; a change to another graph's record is skipped without a read,
/// and each change to this graph's record, or each interval, costs one
/// control plane read.
async fn expire(
    plane: Arc<dyn ControlPlane>,
    exports: Arc<Exports>,
    export: ExportHandle,
    request: TransferRequest,
    _resident: GraphHandle<GraphState>,
) {
    let mut changes = None;
    let mut rewatch = true;
    loop {
        if changes.is_none() && rewatch {
            // Opened before the check, so no change after it is missed.
            changes = watch(plane.as_ref()).await;
        }
        if let Err(ControlPlaneError::Conflict(_)) = plane.verify_transfer(request.clone()).await {
            exports.close_export(&export);
            return;
        }
        let changed = {
            let next = async {
                match changes.as_mut() {
                    Some(watcher) => changed(watcher.as_mut(), &request.graph).await,
                    None => std::future::pending().await,
                }
            };
            tokio::select! {
                delivered = next => Some(delivered),
                () = tokio::time::sleep(exports.check_every()) => None,
                () = export.dropped() => return,
            }
        };
        match changed {
            Some(true) => {}
            // The watch broke: check now, watch again after the next interval.
            Some(false) => (changes, rewatch) = (None, false),
            None => rewatch = true,
        }
    }
}

/// A watch of the migration records from the control plane's current
/// revision, or `None` if the control plane cannot open one now.
async fn watch(plane: &dyn ControlPlane) -> Option<Box<dyn knotrel_cluster::Watcher>> {
    let revision = plane.current_revision().await.ok()?;
    plane
        .watch(knotrel_cluster::WatchScope::Migrations, revision)
        .await
        .ok()
}

/// Waits for the next change of `graph`'s migration record on `watcher`,
/// skipping the other graphs'; `false` once the watch broke.
async fn changed(watcher: &mut dyn knotrel_cluster::Watcher, graph: &GraphId) -> bool {
    loop {
        match watcher.next().await {
            Ok(event) if event.change.graph() == Some(graph) => return true,
            Ok(_) => {}
            Err(_) => return false,
        }
    }
}

/// `POST /internal/v1/transfers/{graph_id}/cutover`: the write cutover of
/// the verified move, on its source ([`super::source::cut_over`]). Answers
/// the final position P once it is recorded: a durable graph's log
/// position, or the identifier of the snapshot a `source_managed` graph
/// moves as. A graph that cannot move is refused before its writes stop,
/// with 409 `graph_not_movable`.
async fn cutover(
    State(internal): State<Internal>,
    peer: Option<Extension<PeerChain>>,
    Path(graph_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, Refusal> {
    let request = presented(&graph_id, &headers)?;
    let cluster = cluster_of(&internal)?;
    identified(
        &internal,
        cluster,
        peer.as_deref(),
        &request.destination,
        &request.graph,
    )
    .await?;
    let record = verified(cluster, &request).await?;
    let (handle, kind) = owned(&internal, cluster, &request).await?;
    let last = match kind {
        Some(Kind::Image) => {
            if let Some(reason) = super::image::unmovable(&handle) {
                return Err(not_movable(reason));
            }
            Final::Snapshot(Snapshotter::new(
                internal.service.clone(),
                handle.clone(),
                snapshots(&internal, &handle),
            ))
        }
        Some(Kind::Log) => Final::Log(served(&internal, cluster, &request).await?.0),
        None => {
            return Err(not_movable(
                "only durable and external/snapshot graphs move",
            ));
        }
    };
    let tenant = handle.tenant().clone();
    let status =
        super::source::cut_over(&internal.service, &internal.exports, record, tenant, last).await;
    match status {
        SourceStatus::Cutover { position } => {
            let body = serde_json::json!({"cutover_position": position.0.to_string()});
            Ok(axum::Json(body).into_response())
        }
        SourceStatus::Draining | SourceStatus::Uncertain => Err(Refusal::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "transfer_unavailable",
            "the cutover position is not recorded yet; retry",
        )),
        SourceStatus::Resumed
        | SourceStatus::HandedOver
        | SourceStatus::Released
        | SourceStatus::Lost => Err(Refusal::new(
            StatusCode::CONFLICT,
            "move_ended",
            "the move was aborted or committed, or this node no longer owns the graph",
        )),
    }
}

/// 409 `graph_not_movable`, for `reason`.
fn not_movable(reason: &str) -> Refusal {
    Refusal::new(StatusCode::CONFLICT, "graph_not_movable", reason)
}

/// The snapshot directory of the graph of `handle`.
fn snapshots(internal: &Internal, handle: &GraphHandle<GraphState>) -> std::path::PathBuf {
    let data_dir = internal
        .data_dir
        .as_ref()
        .expect("cluster mode requires a data directory");
    data_dir.catalog().layout().graph(handle.id()).snapshots
}

/// `GET /internal/v1/transfers/{graph_id}/image`: the image of snapshot P of
/// the verified move of a `source_managed` graph ([`super::image`]). The
/// move must be in cutover, with P recorded; 409 `move_ended` otherwise.
async fn image(
    State(internal): State<Internal>,
    peer: Option<Extension<PeerChain>>,
    Path(graph_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, Refusal> {
    let request = presented(&graph_id, &headers)?;
    let cluster = cluster_of(&internal)?;
    identified(
        &internal,
        cluster,
        peer.as_deref(),
        &request.destination,
        &request.graph,
    )
    .await?;
    let record = verified(cluster, &request).await?;
    let MigrationState::Cutover { position } = record.value.state else {
        return Err(Refusal::new(
            StatusCode::CONFLICT,
            "move_ended",
            "the move has no recorded cutover position",
        ));
    };
    let (handle, kind) = owned(&internal, cluster, &request).await?;
    if kind != Some(Kind::Image) {
        return Err(not_movable("only a source_managed graph moves as an image"));
    }
    let bytes = super::image::encoded(&handle, &snapshots(&internal, &handle), position.0)
        .await
        .map_err(|error| {
            Refusal::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "transfer_unavailable",
                error,
            )
        })?;
    Ok(octets(bytes))
}

/// `GET /internal/v1/transfers/{graph_id}/checkpoint`.
async fn checkpoint(
    State(internal): State<Internal>,
    peer: Option<Extension<PeerChain>>,
    Path(graph_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, Refusal> {
    let request = presented(&graph_id, &headers)?;
    if internal.tls.is_some() {
        let cluster = cluster_of(&internal)?;
        identified(
            &internal,
            cluster,
            peer.as_deref(),
            &request.destination,
            &request.graph,
        )
        .await?;
    }
    let bytes = internal.exports.checkpoint(&request).await?;
    Ok(octets(bytes))
}

/// The query of the records route.
#[derive(Deserialize)]
struct RecordsQuery {
    after: u64,
    up_to: Option<u64>,
    max_bytes: Option<u64>,
}

/// `GET /internal/v1/transfers/{graph_id}/records`.
async fn records(
    State(internal): State<Internal>,
    peer: Option<Extension<PeerChain>>,
    Path(graph_id): Path<String>,
    query: Result<Query<RecordsQuery>, QueryRejection>,
    headers: HeaderMap,
) -> Result<Response, Refusal> {
    let request = presented(&graph_id, &headers)?;
    if internal.tls.is_some() {
        let cluster = cluster_of(&internal)?;
        identified(
            &internal,
            cluster,
            peer.as_deref(),
            &request.destination,
            &request.graph,
        )
        .await?;
    }
    let Query(query) = query.map_err(|rejection| invalid(&rejection.body_text()))?;
    let bytes = internal
        .exports
        .records(
            &request,
            CommitPosition::new(query.after),
            query.up_to.map(CommitPosition::new),
            query.max_bytes.unwrap_or(super::transfer::CHUNK_BYTES),
        )
        .await?;
    Ok(octets(bytes))
}

fn octets(bytes: Vec<u8>) -> Response {
    ([(header::CONTENT_TYPE, "application/octet-stream")], bytes).into_response()
}

#[cfg(test)]
#[path = "listener_tests.rs"]
mod tests;
