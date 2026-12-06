//! The internal listener: the source side of a migration transfer over HTTP
//! ([ADR 0029] decisions 1 and 2).
//!
//! In cluster mode the server binds `KNOTREL_CLUSTER_INTERNAL_LISTEN` and
//! serves only these routes there, never a client route:
//!
//! | Method and path | Answer |
//! |---|---|
//! | `POST /internal/v1/transfers/{graph_id}` | opens the transfer: `{"checkpoint_position": "<decimal>"}` |
//! | `GET /internal/v1/transfers/{graph_id}/checkpoint` | the pinned checkpoint, `application/octet-stream` |
//! | `GET /internal/v1/transfers/{graph_id}/records?after=<n>[&up_to=<n>][&max_bytes=<n>]` | one record chunk, `application/octet-stream` |
//!
//! Every request carries the migration's epoch, destination and transfer
//! token in the [`EPOCH_HEADER`], [`DESTINATION_HEADER`] and
//! [`TOKEN_HEADER`] headers. Opening checks them against the control plane
//! before anything else is read; later requests must repeat them exactly
//! (see [`Exports`]). A refusal is an error object, as on the client API:
//! `{"error": {"code": "...", "message": "..."}}`.
//!
//! The routes, headers and refusals are specified in
//! `docs/openapi-internal.yaml`, apart from the client API.
//!
//! The listener does not authenticate its peers: only cluster nodes may
//! reach it, over a channel that authenticates and encrypts (conditions of
//! a supported deployment, ADR 0029 decision 3).
//!
//! [ADR 0029]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::rejection::QueryRejection;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use knotrel_cluster::{ClusterNodeId, ControlPlaneError, Epoch, GraphId, TransferRequest};
use knotrel_storage::wal::CommitPosition;
use serde::Deserialize;

use super::transfer::{ExportError, Exports};
use crate::service::{GraphState, ScopedGraph, Service, Target};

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

/// How long the listener waits before binding again after a failure.
const BIND_RETRY: Duration = Duration::from_secs(5);

/// The listener's shared state.
#[derive(Clone)]
struct Internal {
    service: Service,
    exports: Arc<Exports>,
}

/// The routes of the internal listener.
pub(crate) fn router(service: Service, exports: Arc<Exports>) -> Router {
    Router::new()
        .route(OPEN_ROUTE, post(open))
        .route(CHECKPOINT_ROUTE, get(checkpoint))
        .route(RECORDS_ROUTE, get(records))
        .with_state(Internal { service, exports })
}

/// Binds the internal listener and serves [`router`] on it, in cluster mode
/// when the node runs background tasks inside a Tokio runtime. A failed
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
    let app = router(service.clone(), exports);
    // Serves until the runtime stops: accept errors are retried inside.
    handle.spawn(async move { axum::serve(bind(address).await, app).await });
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

/// `POST /internal/v1/transfers/{graph_id}`: checks the request against the
/// control plane, then exports the graph this node serves. A graph without
/// a checkpoint gets one first.
async fn open(
    State(internal): State<Internal>,
    Path(graph_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, Refusal> {
    let request = presented(&graph_id, &headers)?;
    let Some(cluster) = internal.service.cluster() else {
        return Err(Refusal::new(
            StatusCode::NOT_FOUND,
            "not_found",
            "cluster mode is off",
        ));
    };
    let plane = Arc::clone(cluster.plane());
    // Nothing about the graph is read before the request is verified.
    match plane.verify_transfer(request.clone()).await {
        Ok(_) => {}
        Err(ControlPlaneError::Conflict(_)) => return Err(ExportError::Refused.into()),
        Err(error) => return Err(error.into()),
    }
    let not_served = || {
        Refusal::new(
            StatusCode::CONFLICT,
            "graph_not_served",
            "this node does not serve the graph",
        )
    };
    let entry = cluster
        .entry(request.graph.clone())
        .await?
        .ok_or_else(not_served)?;
    let tenant = crate::cluster::runtime_tenant(&entry.value.tenant);
    let handle = crate::graphs::graph_id(&graph_id)
        .and_then(|id| internal.service.runtime().get(&tenant, &id).ok())
        .filter(|handle| cluster.serves(handle.id()))
        .ok_or_else(not_served)?;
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
    let export = |(log, checkpoints)| {
        internal.exports.open(
            plane.as_ref(),
            request.clone(),
            handle.id().as_str(),
            log,
            checkpoints,
        )
    };
    let position = match export(stores.clone()).await {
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
    let body = serde_json::json!({"checkpoint_position": position.get().to_string()});
    Ok(axum::Json(body).into_response())
}

/// `GET /internal/v1/transfers/{graph_id}/checkpoint`.
async fn checkpoint(
    State(internal): State<Internal>,
    Path(graph_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, Refusal> {
    let request = presented(&graph_id, &headers)?;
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
    Path(graph_id): Path<String>,
    query: Result<Query<RecordsQuery>, QueryRejection>,
    headers: HeaderMap,
) -> Result<Response, Refusal> {
    let request = presented(&graph_id, &headers)?;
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
