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
    ClusterNodeId, Conflict, ControlPlane, ControlPlaneError, Epoch, GraphId, MigrationRecord,
    MigrationState, MoveRequestState, NewMigration, Revision, SourceStatus, TransferRequest,
    TransferStep, TransferStepSignature, TransferStepStatement, TransferToken, Versioned,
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
/// The header with the migration record's revision a step expects, a
/// decimal integer (layout 2's source-written steps).
pub(crate) const REVISION_HEADER: &str = "x-knotrel-migration-revision";
/// The header with the identifier of the key that signed a layout-2 step
/// (ADR 0052).
pub(crate) const STEP_KID_HEADER: &str = "x-knotrel-transfer-step-kid";
/// The header with the destination's signature of a layout-2 step, 128
/// hexadecimal characters (ADR 0052).
pub(crate) const STEP_SIGNATURE_HEADER: &str = "x-knotrel-transfer-step-signature";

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

/// The route where, on layout 2, the source opens a migration record for
/// its destination ([`super::via_source`]).
pub(crate) const BEGIN_ROUTE: &str = "/internal/v1/transfers/{graph_id}/begin";
/// The route where, on layout 2, the source commits a migration.
pub(crate) const COMMIT_ROUTE: &str = "/internal/v1/transfers/{graph_id}/commit";
/// The route where, on layout 2, the source aborts a migration.
pub(crate) const ABORT_ROUTE: &str = "/internal/v1/transfers/{graph_id}/abort";
/// The route where, on layout 2, the source clears an ended migration.
pub(crate) const CLEAR_ROUTE: &str = "/internal/v1/transfers/{graph_id}/clear";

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
    /// The `begin` steps this node, as a layout-2 source, accepted
    /// ([`Begun`]).
    begun: Arc<parking_lot::Mutex<Begun>>,
}

/// The `begin` steps a layout-2 source accepted, per graph: the revision of
/// the move request they answered and, for each token, whether its write
/// is still in flight (ADR 0052). A `begin` is recorded **before** its
/// control-plane write, with the check, under one lock ([`BeginClaim`]):
///
/// - a repeat whose token's record is open is answered with that record
///   before this check;
/// - a repeat while the first write is in flight answers 503
///   `migration_outcome_unknown`, and the destination reads the record;
/// - a repeat once the write returned, failed with an unknown outcome or
///   was dropped with its handler (a connection closed during the write,
///   after etcd may have applied it) is refused with 409
///   `migration_aborted`: the move it opened, if any, ended, and a captured
///   request replayed after an abort, even one whose outcome the
///   destination did not learn, opens nothing;
/// - only a write that definitely wrote nothing removes the entry.
///
/// Only the latest request of each graph is kept (a later request has
/// another revision, and the signature binds `begin` to its request), with
/// at most [`MAX_BEGUN`] tokens: O(graphs moved from this node) space, O(1)
/// work per step. The state lives in memory: a restarted source aborts every
/// copying move it finds ([`super::recovery`]), and only that restart
/// forgets it.
#[derive(Default)]
struct Begun(std::collections::HashMap<GraphId, (Revision, Vec<BegunToken>)>);

/// A token digest whose `begin` [`Begun`] recorded, and where its write is.
type BegunToken = ([u8; 32], Write);

/// Where a recorded `begin`'s control-plane write is.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Write {
    /// Not returned yet.
    InFlight,
    /// Returned, failed with an unknown outcome, or dropped with its
    /// handler: it may have opened the record.
    Done,
}

/// The most tokens [`Begun`] keeps for one move request. A destination
/// begins a request once, and again only after an outcome it could not
/// read; the oldest token is forgotten first.
const MAX_BEGUN: usize = 16;

impl Begun {
    /// Where the `begin` of `token` for the request at `request` of `graph`
    /// is, if recorded.
    fn state(&self, graph: &GraphId, request: Revision, token: &[u8; 32]) -> Option<Write> {
        let (at, tokens) = self.0.get(graph)?;
        if *at != request {
            return None;
        }
        tokens.iter().find(|(t, _)| t == token).map(|(_, w)| *w)
    }

    /// Records the `begin` of `token` for the request at `request` of
    /// `graph` as `write`. A later request replaces the graph's entry; an
    /// earlier one (a `begin` of an older request settled or dropped late)
    /// is ignored, since request revisions only grow and the later entry
    /// must stay.
    fn set(&mut self, graph: &GraphId, request: Revision, token: [u8; 32], write: Write) {
        let entry = self.0.entry(graph.clone()).or_insert((request, Vec::new()));
        if request < entry.0 {
            return;
        }
        if entry.0 != request {
            *entry = (request, Vec::new());
        }
        if let Some(found) = entry.1.iter_mut().find(|(t, _)| *t == token) {
            found.1 = write;
        } else {
            if entry.1.len() == MAX_BEGUN {
                entry.1.remove(0);
            }
            entry.1.push((token, write));
        }
    }

    /// Forgets the `begin` of `token` for the request at `request` of
    /// `graph`.
    fn remove(&mut self, graph: &GraphId, request: Revision, token: &[u8; 32]) {
        if let Some((at, tokens)) = self.0.get_mut(graph)
            && *at == request
        {
            tokens.retain(|(t, _)| t != token);
        }
    }
}

/// A `begin` recorded in [`Begun`] before its control-plane write. Settle
/// it with [`Self::done`] or [`Self::nothing_written`]; dropped unsettled
/// (the handler dropped), it counts as done once [`Self::writing`] was
/// called, and is forgotten before.
struct BeginClaim {
    begun: Arc<parking_lot::Mutex<Begun>>,
    graph: GraphId,
    request: Revision,
    token: [u8; 32],
    settled: bool,
    writing: bool,
}

impl BeginClaim {
    /// Records the `begin` of `token` for the request at `request` of
    /// `graph`, unless one was recorded already: 503
    /// `migration_outcome_unknown` while its write is in flight, 409
    /// `migration_aborted` once it is done. The check and the record are
    /// made under one lock, so of two concurrent `begin`s one is refused.
    fn take(
        begun: &Arc<parking_lot::Mutex<Begun>>,
        graph: &GraphId,
        request: Revision,
        token: [u8; 32],
    ) -> Result<Self, Refusal> {
        let mut state = begun.lock();
        match state.state(graph, request, &token) {
            Some(Write::InFlight) => Err(Refusal::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "migration_outcome_unknown",
                "the same begin is being written: read the record",
            )),
            Some(Write::Done) => Err(Refusal::conflict(&Conflict::MigrationAborted)),
            None => {
                state.set(graph, request, token, Write::InFlight);
                Ok(Self {
                    begun: Arc::clone(begun),
                    graph: graph.clone(),
                    request,
                    token,
                    settled: false,
                    writing: false,
                })
            }
        }
    }

    /// The write is about to be sent: from now on a drop counts as done.
    fn writing(&mut self) {
        self.writing = true;
    }

    /// The write returned, or its outcome is unknown: it may have opened
    /// the record.
    fn done(mut self) {
        self.settled = true;
        self.begun
            .lock()
            .set(&self.graph, self.request, self.token, Write::Done);
    }

    /// Nothing was written: a later `begin` of this token may try again.
    fn nothing_written(mut self) {
        self.settled = true;
        self.begun
            .lock()
            .remove(&self.graph, self.request, &self.token);
    }
}

impl Drop for BeginClaim {
    fn drop(&mut self) {
        if self.settled {
            return;
        }
        let mut begun = self.begun.lock();
        if self.writing {
            begun.set(&self.graph, self.request, self.token, Write::Done);
        } else {
            begun.remove(&self.graph, self.request, &self.token);
        }
    }
}

/// The routes of the internal listener, for a node with data directory
/// `data_dir` and backup directory `backup_share`. The backup listing
/// refuses every request unless `backup_discovery` (ADR 0046). The node's
/// internal mutual TLS, if any, comes from `service`'s cluster node.
pub(crate) fn router(
    service: Service,
    exports: Arc<Exports>,
    data_dir: Option<Arc<crate::persistence::Persistence>>,
    backup_share: Option<crate::backup::Share>,
    backup_discovery: bool,
) -> Router {
    let tls = service
        .cluster()
        .and_then(|cluster| cluster.internal_tls().cloned());
    let listing = crate::backup::discovery::internal_routes(
        backup_share,
        backup_discovery,
        tls.clone(),
        service.cluster().cloned(),
    );
    let replicas = crate::replication::serve::internal_routes(service.clone());
    Router::new()
        .route(OPEN_ROUTE, post(open))
        .route(CHECKPOINT_ROUTE, get(checkpoint))
        .route(RECORDS_ROUTE, get(records))
        .route(CUTOVER_ROUTE, post(cutover))
        .route(IMAGE_ROUTE, get(image))
        .route(BEGIN_ROUTE, post(begin_step))
        .route(COMMIT_ROUTE, post(commit_step))
        .route(ABORT_ROUTE, post(abort_step))
        .route(CLEAR_ROUTE, post(clear_step))
        .with_state(Internal {
            service,
            exports,
            data_dir,
            tls,
            begun: Arc::default(),
        })
        .merge(listing)
        .merge(replicas)
}

/// Binds the internal listener and serves [`router`] on it, in cluster mode
/// when the node runs background tasks inside a Tokio runtime: over plain
/// HTTP, or over mutual TLS only ([`crate::internal::server`]). A failed
/// bind is logged and retried every five seconds. Meanwhile moves from or to
/// this node fail, the replicas of its graphs cannot follow it,
/// `GET /ready/cluster` reports it, and no replica here can be promoted.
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
        config.backup_share().cloned(),
        settings.backup_discovery(),
    );
    cluster.listens_internally(false);
    let node = cluster.downgrade();
    let bound = async move {
        let listener = bind(address).await;
        if let Some(node) = node.upgrade() {
            node.listens_internally(true);
        }
        listener
    };
    // Serves until the runtime stops: accept errors are retried inside.
    if let Some(tls) = cluster.internal_tls().cloned() {
        handle.spawn(async move { serve_tls(bound.await, app, tls).await });
    } else {
        handle.spawn(async move { axum::serve(bound.await, app).await });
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
    /// The conflict's name and detail, for 409 `migration_conflict`
    /// ([`super::via_source::conflict_name`]).
    conflict: Option<(&'static str, Option<String>)>,
}

impl Refusal {
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
            conflict: None,
        }
    }

    /// 409 `migration_conflict` for `conflict`, which changed nothing.
    fn conflict(conflict: &Conflict) -> Self {
        Self {
            conflict: Some(super::via_source::conflict_name(conflict)),
            ..Self::new(
                StatusCode::CONFLICT,
                "migration_conflict",
                conflict.to_string(),
            )
        }
    }
}

impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        let mut error = serde_json::json!({"code": self.code, "message": self.message});
        if let Some((name, detail)) = self.conflict {
            error["conflict"] = name.into();
            if let Some(detail) = detail {
                error["detail"] = detail.into();
            }
        }
        (self.status, axum::Json(serde_json::json!({"error": error}))).into_response()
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

// ----- Layout 2: the steps the source writes for its destination ---------

/// The cluster node, if it runs control-plane layout 2, where a migration
/// record is written by its source; on layout 1 the destination writes it,
/// and the steps are refused with 403 `transfer_refused`.
fn coordinating(internal: &Internal) -> Result<&crate::cluster::ClusterNode, Refusal> {
    let cluster = cluster_of(internal)?;
    if !cluster.layout2() {
        return Err(Refusal::new(
            StatusCode::FORBIDDEN,
            "transfer_refused",
            "on control-plane layout 1 the destination writes the migration record",
        ));
    }
    Ok(cluster)
}

/// The request of step `step`: the presented transfer request, on a
/// layout-2 node, once the client certificate identifies its destination
/// (with `mutual`) and, in both modes, the destination's signature of the
/// step verifies ([`signed`]), with the statement it signs. The graph is
/// not read and nothing is written for the step before.
async fn step_request<'a>(
    internal: &'a Internal,
    peer: Option<&PeerChain>,
    step: TransferStep,
    graph_id: &str,
    headers: &HeaderMap,
) -> Result<
    (
        &'a crate::cluster::ClusterNode,
        TransferRequest,
        TransferStepStatement,
    ),
    Refusal,
> {
    let request = presented(graph_id, headers)?;
    let cluster = coordinating(internal)?;
    identified(
        internal,
        cluster,
        peer,
        &request.destination,
        &request.graph,
    )
    .await?;
    let statement = signed(cluster, step, &request, headers).await?;
    Ok((cluster, request, statement))
}

/// The revision of the pending move request a `begin` of `request`
/// answers: one this node recorded, as the graph's owner, that names the
/// request's destination. A `begin` signs it (ADR 0052), so a captured
/// `begin` never answers a later request of the same move. Without one,
/// 409 `move_request_not_found`; the graph is not read.
async fn pending_request(
    cluster: &crate::cluster::ClusterNode,
    request: &TransferRequest,
) -> Result<Revision, Refusal> {
    let me = cluster.node_id();
    let requested = cluster.plane().move_request(request.graph.clone()).await?;
    match requested {
        Some(requested)
            if requested.value.state == MoveRequestState::Pending
                && requested.value.source == *me
                && requested.value.destination == request.destination
                && request.destination != *me =>
        {
            Ok(requested.revision)
        }
        _ => Err(Refusal::conflict(&Conflict::MoveRequestNotFound)),
    }
}

/// Checks the destination's signature of step `step` of `request`
/// ([ADR 0052](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0052-signed-transfer-steps-on-layout-2.md))
/// and returns the statement it signs: this node builds it
/// itself, from the request, its own identifier as the source and the
/// revision the step names (for `begin`, that of the pending move request
/// it reads, [`pending_request`]; otherwise the revision the step
/// expects), and the control plane checks it against the destination's
/// active key record, read from the store at its current revision.
///
/// A malformed token answers 400 `invalid_transfer_request`. A missing or
/// malformed signature, or one the plane refuses, answers 403
/// `transfer_refused`; a store that cannot be read answers 503
/// `transfer_unavailable`. Either way the step reads and writes nothing.
async fn signed(
    cluster: &crate::cluster::ClusterNode,
    step: TransferStep,
    request: &TransferRequest,
    headers: &HeaderMap,
) -> Result<TransferStepStatement, Refusal> {
    let refused = || Refusal::from(ExportError::Refused);
    let text = |name: &str| headers.get(name).and_then(|value| value.to_str().ok());
    let token = TransferToken::from_hex(&request.token)
        .map_err(|_| invalid(&format!("missing or invalid {TOKEN_HEADER}")))?;
    let (Some(kid), Some(signature)) = (text(STEP_KID_HEADER), text(STEP_SIGNATURE_HEADER)) else {
        return Err(refused());
    };
    let signature = TransferStepSignature::from_hex(kid, signature).map_err(|_| refused())?;
    let expected = match (step, headers.get(REVISION_HEADER)) {
        (TransferStep::Begin, _) => Some(pending_request(cluster, request).await?),
        (_, None) => None,
        (_, Some(_)) => Some(expected_revision(headers)?),
    };
    let statement = TransferStepStatement::new(
        step,
        request.graph.clone(),
        request.epoch,
        cluster.node_id().clone(),
        request.destination.clone(),
        &token,
        expected,
    );
    match cluster
        .plane()
        .verify_transfer_step(statement.clone(), signature)
        .await
    {
        Ok(()) => Ok(statement),
        Err(ControlPlaneError::Conflict(_) | ControlPlaneError::Invalid(_)) => {
            tracing::warn!(
                graph_id = request.graph.as_str(),
                destination = request.destination.as_str(),
                step = step.as_str(),
                "a layout-2 step was refused: its signature does not verify against the destination's active key"
            );
            Err(refused())
        }
        Err(other) => Err(other.into()),
    }
}

/// The record revision a step expects ([`REVISION_HEADER`]).
fn expected_revision(headers: &HeaderMap) -> Result<Revision, Refusal> {
    headers
        .get(REVISION_HEADER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .map(Revision::new)
        .ok_or_else(|| invalid(&format!("missing or invalid {REVISION_HEADER}")))
}

/// The refusal of a step the control plane refused.
fn step_error(error: ControlPlaneError) -> Refusal {
    match error {
        ControlPlaneError::Conflict(conflict) => Refusal::conflict(&conflict),
        ControlPlaneError::OutcomeUnknown(detail) => Refusal::new(
            StatusCode::SERVICE_UNAVAILABLE,
            "migration_outcome_unknown",
            format!("the outcome of the step is unknown: {detail}"),
        ),
        other => other.into(),
    }
}

/// The answer of a step that wrote `record`: its revision.
fn written(record: &Versioned<MigrationRecord>) -> Response {
    let body = serde_json::json!({"revision": record.revision.get().to_string()});
    axum::Json(body).into_response()
}

/// The refusal of a commit or an abort whose request does not match an
/// open migration: the move's outcome if its record ended (a step repeated
/// after a lost answer), 409 `migration_not_found` if no record of this
/// move remains, and 403 `transfer_refused` for a wrong token.
async fn not_open(cluster: &crate::cluster::ClusterNode, request: &TransferRequest) -> Refusal {
    let record = match cluster.plane().migration(request.graph.clone()).await {
        Ok(record) => record,
        Err(error) => return error.into(),
    };
    let Some(record) = record.filter(|record| {
        record.value.source == *cluster.node_id()
            && record.value.destination == request.destination
            && record.value.epoch == request.epoch
    }) else {
        return Refusal::conflict(&Conflict::MigrationNotFound);
    };
    match record.value.state {
        MigrationState::Committed { .. } => Refusal::conflict(&Conflict::MigrationCommitted),
        MigrationState::Aborted => Refusal::conflict(&Conflict::MigrationAborted),
        MigrationState::Copying | MigrationState::Cutover { .. } => ExportError::Refused.into(),
    }
}

/// Checks a commit's or an abort's request against the open migration.
async fn open_step(
    cluster: &crate::cluster::ClusterNode,
    request: &TransferRequest,
) -> Result<(), Refusal> {
    match cluster.plane().verify_transfer(request.clone()).await {
        Ok(_) => Ok(()),
        Err(ControlPlaneError::Conflict(_)) => Err(not_open(cluster, request).await),
        Err(error) => Err(error.into()),
    }
}

/// `POST /internal/v1/transfers/{graph_id}/begin`, on layout 2: the source
/// opens the migration record of the graph to the presented destination,
/// with the presented token, at the presented epoch. Only for a pending
/// move request this node recorded, as the graph's owner, that names this
/// destination: a node cannot make itself a move's destination. The
/// destination's signature names that request ([`pending_request`]).
/// Answers the record's revision; repeated with the same token after a lost
/// answer, it answers the open record that token opened, and once that
/// move ended it is refused with `migration_aborted` ([`Begun`]).
async fn begin_step(
    State(internal): State<Internal>,
    peer: Option<Extension<PeerChain>>,
    Path(graph_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, Refusal> {
    let (cluster, request, statement) = step_request(
        &internal,
        peer.as_deref(),
        TransferStep::Begin,
        &graph_id,
        &headers,
    )
    .await?;
    let me = cluster.node_id();
    let token = TransferToken::from_hex(&request.token)
        .map_err(|_| invalid(&format!("missing or invalid {TOKEN_HEADER}")))?;
    let plane = cluster.plane();
    // A begin repeated after a lost answer: the record this token opened.
    // Another token never matches an open record, which stays.
    if let Ok(record) = plane.verify_transfer(request.clone()).await
        && record.value.source == *me
    {
        return Ok(written(&record));
    }
    // The signed request; `step_request` read it pending.
    let at = statement
        .expected_revision
        .expect("a begin's statement names its move request");
    // Recorded before the write: a begin of this request and token
    // recorded before, whose record is not open, opens nothing ([`Begun`]).
    let mut claim =
        match BeginClaim::take(&internal.begun, &request.graph, at, statement.token_digest) {
            Ok(claim) => claim,
            Err(refusal) => {
                // The same begin's write returned since the check above:
                // its record, if still open, is the answer.
                if let Ok(record) = plane.verify_transfer(request.clone()).await
                    && record.value.source == *me
                {
                    return Ok(written(&record));
                }
                tracing::warn!(
                    graph_id = request.graph.as_str(),
                    destination = request.destination.as_str(),
                    "a begin repeated after the same begin was written was refused"
                );
                return Err(refusal);
            }
        };
    let checked = begin_checks(cluster, &request, at).await;
    if let Err(refusal) = checked {
        claim.nothing_written();
        return Err(refusal);
    }
    let new = NewMigration {
        graph: request.graph.clone(),
        source: me.clone(),
        destination: request.destination.clone(),
        token,
    };
    claim.writing();
    let begun = plane.begin_migration(new).await;
    #[cfg(test)]
    pause_after_begin(&request.graph).await;
    // Only an error other than an unknown outcome wrote nothing; dropped
    // before this point, the claim counts as done.
    match &begun {
        Ok(_) | Err(ControlPlaneError::OutcomeUnknown(_)) => claim.done(),
        Err(_) => claim.nothing_written(),
    }
    let record = begun.map_err(step_error)?;
    tracing::info!(graph = %request.graph, destination = %request.destination, epoch = request.epoch.get(), "migration record opened for the destination");
    Ok(written(&record))
}

/// The checks of a `begin` of `request` before its write, which read and
/// write nothing of the graph: the request it signed (at `at`) is still the
/// pending one, and this node owns the graph at the request's epoch.
async fn begin_checks(
    cluster: &crate::cluster::ClusterNode,
    request: &TransferRequest,
    at: Revision,
) -> Result<(), Refusal> {
    let me = cluster.node_id();
    let plane = cluster.plane();
    // Still the signed request: a later one has another revision.
    if pending_request(cluster, request).await? != at {
        return Err(Refusal::conflict(&Conflict::MoveRequestNotFound));
    }
    let entry = plane
        .graph(request.graph.clone())
        .await?
        .ok_or_else(|| Refusal::conflict(&Conflict::GraphNotFound))?
        .value;
    if entry.owner != *me {
        return Err(Refusal::conflict(&Conflict::NotOwner {
            owner: entry.owner,
        }));
    }
    if entry.epoch != request.epoch {
        return Err(Refusal::conflict(&Conflict::EpochMismatch {
            current: entry.epoch,
        }));
    }
    Ok(())
}

/// The graphs whose `begin` handler stops for ever once its control-plane
/// write returned (tests only): a test that drops the handler there sees a
/// request whose connection closed during the write, after etcd applied it.
#[cfg(test)]
pub(crate) static PAUSE_AFTER_BEGIN: parking_lot::Mutex<Vec<String>> =
    parking_lot::Mutex::new(Vec::new());

/// Stops for ever if [`PAUSE_AFTER_BEGIN`] names `graph` (tests only).
#[cfg(test)]
async fn pause_after_begin(graph: &GraphId) {
    let armed = PAUSE_AFTER_BEGIN.lock().iter().any(|g| g == graph.as_str());
    if armed {
        std::future::pending::<()>().await;
    }
}

/// `POST /internal/v1/transfers/{graph_id}/commit`, on layout 2: the source
/// commits the verified move, its record in cutover at the revision of
/// [`REVISION_HEADER`], once the destination published its copy at P.
/// Answers the record's revision.
async fn commit_step(
    State(internal): State<Internal>,
    peer: Option<Extension<PeerChain>>,
    Path(graph_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, Refusal> {
    let (cluster, request, _) = step_request(
        &internal,
        peer.as_deref(),
        TransferStep::Commit,
        &graph_id,
        &headers,
    )
    .await?;
    let expected = expected_revision(&headers)?;
    open_step(cluster, &request).await?;
    let record = cluster
        .plane()
        .commit_migration(request.graph.clone(), expected)
        .await
        .map_err(step_error)?;
    Ok(written(&record))
}

/// `POST /internal/v1/transfers/{graph_id}/abort`, on layout 2: the source
/// aborts the verified move, its record at the revision of
/// [`REVISION_HEADER`], then clears the record. Answers the aborted
/// record's revision.
async fn abort_step(
    State(internal): State<Internal>,
    peer: Option<Extension<PeerChain>>,
    Path(graph_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, Refusal> {
    let (cluster, request, _) = step_request(
        &internal,
        peer.as_deref(),
        TransferStep::Abort,
        &graph_id,
        &headers,
    )
    .await?;
    let expected = expected_revision(&headers)?;
    open_step(cluster, &request).await?;
    let record = cluster
        .plane()
        .abort_migration(request.graph.clone(), expected)
        .await
        .map_err(step_error)?;
    let cleared = super::source::clear_ended(cluster, &request.graph).await;
    super::source::warn_failed(
        request.graph.as_str(),
        "clearing the aborted migration record",
        cleared,
    );
    Ok(written(&record))
}

/// `POST /internal/v1/transfers/{graph_id}/clear`, on layout 2: the source
/// clears the record of the presented move once it ended
/// ([`super::source::clear_ended`]); a record still open or another
/// move's is left alone. Answers nothing to read.
async fn clear_step(
    State(internal): State<Internal>,
    peer: Option<Extension<PeerChain>>,
    Path(graph_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, Refusal> {
    let (cluster, request, _) = step_request(
        &internal,
        peer.as_deref(),
        TransferStep::Clear,
        &graph_id,
        &headers,
    )
    .await?;
    let record = cluster.plane().migration(request.graph.clone()).await?;
    let ours = record.is_some_and(|record| {
        record.value.destination == request.destination && record.value.epoch == request.epoch
    });
    if !ours {
        return Err(Refusal::conflict(&Conflict::MigrationNotFound));
    }
    super::source::clear_ended(cluster, &request.graph).await?;
    Ok(axum::Json(serde_json::json!({})).into_response())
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
