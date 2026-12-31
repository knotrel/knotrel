//! The cluster administration routes under `/v1/cluster/` (cluster mode,
//! experimental, new in 1.5; [ADR 0024]).
//!
//! They show the cluster as the control plane records it: the registered
//! nodes with the capacity each advertises for placement, and every
//! tenant's graphs with their owner, ownership epoch, claim and planned
//! move. An operator requests a move there: the request is recorded in the
//! control plane, with room reserved on the destination, and the
//! destination carries it out ([`crate::migration::requests`]); no node
//! forwards anything to another ([ADR 0027] decision 1). A drain is
//! recorded the same way: the drained node takes no new graph and requests
//! the moves of its graphs itself ([`crate::migration::drain`]). Any node answers
//! them, from the cluster catalog, and they are registered only in cluster
//! mode: without it these paths stay unknown, as
//! in 1.4. With authentication, each needs the `cluster-admin` role
//! ([`crate::auth::Action::ClusterAdmin`]), checked by the authentication
//! middleware before the handler runs.
//!
//! [ADR 0024]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0024-whole-graph-distribution.md
//! [ADR 0027]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0027-owner-routing-and-no-effect-answers.md

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::extract::{Path, Query};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Extension, Json, Router};
use knotrel_cluster::{
    CatalogEntry, Claim, ClusterNodeId, Conflict, ControlPlaneError, Drain, Epoch, GraphId,
    GraphState, MigrationRecord, MoveRequest, MoveRequestState, NewMoveRequest, ReplicaAck,
    ReplicaSet, ReservationRequest,
};
use knotrel_storage::wal::CommitPosition;
use serde::{Deserialize, Serialize};

use super::ClusterNode;
use super::placement::Capacity;
use crate::api::{ErrorCode, Route, error_response};
use crate::graphs::Graphs;
use crate::replication::serve::Led;
use crate::service::Service;

/// Default page size of `GET /v1/cluster/graphs`.
const DEFAULT_LIMIT: usize = 100;
/// Largest page size of `GET /v1/cluster/graphs`.
const MAX_LIMIT: usize = 1000;
/// Most times one request for a move is sent to the control plane.
const MOVE_ATTEMPTS: usize = 3;

/// The administration routes of `cluster`, to merge into the client router
/// before its layers, so that they share its authentication, timeout and
/// metrics.
pub(crate) fn routes(cluster: ClusterNode, resources: Arc<Graphs>) -> Router<Service> {
    Router::new()
        .route(Route::ClusterNodes.as_str(), get(nodes))
        .route(Route::ClusterGraphs.as_str(), get(graphs))
        .route(Route::ClusterGraph.as_str(), get(graph))
        .route(
            Route::ClusterGraphMove.as_str(),
            post(request_move).delete(withdraw_move),
        )
        .route(
            Route::ClusterNodeDrain.as_str(),
            post(request_drain).delete(end_drain),
        )
        .route(
            Route::ClusterGraphAdopt.as_str(),
            post(super::copies::adopt),
        )
        .route(
            Route::ClusterGraphPromote.as_str(),
            post(crate::replication::promote::promote),
        )
        .route(Route::ClusterCopies.as_str(), get(super::copies::list))
        .route(Route::ClusterCopy.as_str(), delete(super::copies::purge))
        .route(
            Route::ClusterCopyRelease.as_str(),
            post(super::copies::release::release),
        )
        .layer(Extension(cluster))
        .layer(Extension(resources))
}

/// The wire form of a registered node.
#[derive(Debug, Serialize)]
struct NodeView {
    /// The node identifier.
    node: String,
    /// The client URL the node's operator configured.
    url: String,
    /// The capacity the node advertises for placement; `None` for an
    /// advertisement this release does not read.
    capacity: Option<Capacity>,
    /// The replicas that the node keeps of other nodes' graphs; `None` if it
    /// does not say.
    replicas: Option<u64>,
    /// The node's drain; `None` unless it is being drained.
    drain: Option<DrainView>,
}

/// The wire form of a drain.
#[derive(Debug, Serialize)]
struct DrainView {
    /// RFC 3339, whole seconds.
    requested_at: String,
    /// Whether graphs that cannot move are deleted.
    force: bool,
}

impl From<&Drain> for DrainView {
    fn from(drain: &Drain) -> Self {
        Self {
            requested_at: crate::graphs::rfc3339(drain.requested_at_ms / 1000),
            force: drain.force,
        }
    }
}

/// The answer to `POST /v1/cluster/nodes/{node}/drain`.
#[derive(Debug, Serialize)]
struct DrainAnswer {
    node: String,
    #[serde(flatten)]
    drain: DrainView,
}

/// The body of `POST /v1/cluster/nodes/{node}/drain`, which may be empty.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct DrainBody {
    #[serde(default)]
    force: bool,
}

/// `GET /v1/cluster/nodes`.
#[derive(Debug, Serialize)]
struct NodeList {
    nodes: Vec<NodeView>,
}

/// The wire form of a catalog entry.
#[derive(Debug, Serialize)]
struct GraphView {
    id: String,
    /// The tenant's name; `None` for the local default tenant.
    tenant: Option<String>,
    owner: String,
    /// Whether the owner is registered (holds a live lease). An owner that
    /// is not is lost or restarting: its graphs are unavailable until it
    /// returns ([ADR 0031]).
    ///
    /// [ADR 0031]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0031-owner-loss-and-catalog-cleanup.md
    owner_registered: bool,
    /// The ownership epoch, as a decimal string.
    epoch: String,
    /// `loading`, `active` or `deleting`.
    state: &'static str,
    /// Whether the graph can move to another node ([ADR 0024] decision 4).
    ///
    /// [ADR 0024]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0024-whole-graph-distribution.md
    movable: bool,
}

/// `GET /v1/cluster/graphs`.
#[derive(Debug, Serialize)]
struct GraphList {
    graphs: Vec<GraphView>,
    next_after: Option<String>,
}

/// The wire form of an ownership claim.
#[derive(Debug, Serialize)]
struct ClaimView {
    node: String,
    epoch: String,
}

/// The wire form of a migration record.
#[derive(Debug, Serialize)]
struct MoveView {
    source: String,
    destination: String,
    epoch: String,
    /// `copying`, `cutover`, `committed` or `aborted`.
    state: &'static str,
}

/// The wire form of a move request.
#[derive(Debug, Serialize)]
struct MoveRequestView {
    /// The owner when the move was requested.
    source: String,
    destination: String,
    /// RFC 3339, whole seconds.
    requested_at: String,
    /// `pending` or `failed`.
    state: &'static str,
    /// Why the move failed; `None` unless it did.
    reason: Option<String>,
}

/// `GET /v1/cluster/graphs/{graph_id}`.
#[derive(Debug, Serialize)]
struct GraphDetail {
    #[serde(flatten)]
    graph: GraphView,
    claim: Option<ClaimView>,
    #[serde(rename = "move")]
    migration: Option<MoveView>,
    move_request: Option<MoveRequestView>,
    replication: Option<ReplicationView>,
}

/// The wire form of a graph's replication.
#[derive(Debug, Serialize)]
struct ReplicationView {
    /// `in_sync` or `leader`.
    ack: &'static str,
    min_in_sync: Option<u8>,
    /// The nodes that must confirm a write, the owner included.
    in_sync: Vec<String>,
    /// Whether the owner accepts writes now; `None` on any other node.
    accepts_writes: Option<bool>,
    /// The end of the owner's log, as a decimal string.
    position: Option<String>,
    replicas: Vec<ReplicaView>,
}

/// The wire form of one replica. The owner alone knows more than its name.
#[derive(Debug, Serialize)]
struct ReplicaView {
    node: String,
    in_sync: bool,
    /// Whether another node is taking its place.
    leaving: bool,
    /// The end of its log on disk; `None` before its first confirmation.
    synced: Option<String>,
    /// Up to where it has the graph in memory; `None` while it only stores
    /// the log.
    applied: Option<String>,
    /// Milliseconds since its last confirmation.
    confirmed_ms_ago: Option<u64>,
}

impl ReplicationView {
    fn of(set: &ReplicaSet, led: Option<&Led>) -> Self {
        let status = led.map(Led::status);
        let text = |position: CommitPosition| position.get().to_string();
        let replica = |node: &ClusterNodeId| {
            let known = status.as_ref().and_then(|(status, applied)| {
                Some((status.replicas.get(node)?, applied.get(node).copied()?))
            });
            ReplicaView {
                node: node.as_str().to_owned(),
                in_sync: set.in_sync.contains(node),
                leaving: set.leaving.contains(node),
                synced: known.map(|(known, _)| text(known.synced)),
                applied: known.and_then(|(_, applied)| applied.map(text)),
                confirmed_ms_ago: known
                    .map(|(known, _)| u64::try_from(known.since.as_millis()).unwrap_or(u64::MAX)),
            }
        };
        let (ack, min_in_sync) = match set.ack {
            ReplicaAck::InSync { min_in_sync } => ("in_sync", Some(min_in_sync)),
            ReplicaAck::Leader => ("leader", None),
        };
        Self {
            ack,
            min_in_sync,
            in_sync: (set.in_sync.iter())
                .map(|node| node.as_str().to_owned())
                .collect(),
            accepts_writes: status.as_ref().map(|(status, _)| status.accepts_writes),
            position: status.as_ref().map(|(status, _)| text(status.synced)),
            replicas: set.replicas.iter().map(replica).collect(),
        }
    }
}

/// The body of `POST /v1/cluster/graphs/{graph_id}/move`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct MoveBody {
    destination: String,
}

/// Query parameters of `GET /v1/cluster/graphs`.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ListQuery {
    limit: Option<String>,
    after: Option<String>,
}

/// Whether the graph of `entry` can move to another node ([ADR 0024]
/// decision 4): a durable graph, or a `source_managed` graph persisted as
/// snapshots.
///
/// [ADR 0024]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0024-whole-graph-distribution.md
pub(crate) fn movable(entry: &CatalogEntry) -> bool {
    super::decode_record(&entry.record)
        .and_then(|record| crate::migration::image::kind(&record.record))
        .is_some()
}

impl GraphView {
    fn of(entry: &CatalogEntry, owner_registered: bool) -> Self {
        let movable = movable(entry);
        Self {
            id: entry.graph.as_str().to_owned(),
            tenant: entry.tenant.name().map(str::to_owned),
            owner: entry.owner.as_str().to_owned(),
            owner_registered,
            epoch: entry.epoch.get().to_string(),
            state: state_name(entry.state),
            movable,
        }
    }
}

impl From<Claim> for ClaimView {
    fn from(claim: Claim) -> Self {
        Self {
            node: claim.owner.as_str().to_owned(),
            epoch: claim.epoch.get().to_string(),
        }
    }
}

impl From<MigrationRecord> for MoveView {
    fn from(record: MigrationRecord) -> Self {
        Self {
            source: record.source.as_str().to_owned(),
            destination: record.destination.as_str().to_owned(),
            epoch: record.epoch.get().to_string(),
            state: record.state.name(),
        }
    }
}

impl From<MoveRequest> for MoveRequestView {
    fn from(request: MoveRequest) -> Self {
        let reason = match &request.state {
            MoveRequestState::Failed { reason } => Some(reason.clone()),
            MoveRequestState::Pending => None,
        };
        Self {
            source: request.source.as_str().to_owned(),
            destination: request.destination.as_str().to_owned(),
            requested_at: crate::graphs::rfc3339(request.requested_at_ms / 1000),
            state: request.state.name(),
            reason,
        }
    }
}

fn state_name(state: GraphState) -> &'static str {
    match state {
        GraphState::Loading => "loading",
        GraphState::Active => "active",
        GraphState::Deleting => "deleting",
    }
}

/// A 200 answer with `body`, never cached: it describes the cluster now.
pub(crate) fn fresh(body: impl Serialize) -> Response {
    let mut response = Json(body).into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// 503 `cluster_unavailable`: the catalog could not be read; nothing was
/// changed.
pub(crate) fn unavailable(error: &ControlPlaneError) -> Response {
    tracing::warn!(%error, "the cluster catalog cannot be read");
    error_response(
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorCode::ClusterUnavailable,
        "this node cannot read the cluster catalog now".into(),
    )
}

/// The registered nodes, by identifier.
async fn registered(cluster: &ClusterNode) -> Result<BTreeSet<ClusterNodeId>, ControlPlaneError> {
    Ok(cluster
        .plane()
        .nodes()
        .await?
        .into_iter()
        .map(|registration| registration.value.node)
        .collect())
}

/// `GET /v1/cluster/nodes`: the registered nodes, in identifier order.
async fn nodes(Extension(cluster): Extension<ClusterNode>) -> Response {
    let read = async {
        let registrations = cluster.plane().nodes().await?;
        Ok::<_, ControlPlaneError>((registrations, cluster.plane().drains().await?))
    };
    let (registrations, drains) = match read.await {
        Ok(read) => read,
        Err(error) => return unavailable(&error),
    };
    let drain = |node: &ClusterNodeId| {
        let drain = drains.iter().find(|drain| drain.value.node == *node);
        drain.map(|drain| DrainView::from(&drain.value))
    };
    fresh(NodeList {
        nodes: registrations
            .into_iter()
            .map(|registration| NodeView {
                capacity: Capacity::decode(&registration.value.advertised),
                replicas: super::placement::hosting(&registration.value.advertised)
                    .map(|hosting| hosting.held),
                drain: drain(&registration.value.node),
                node: registration.value.node.as_str().to_owned(),
                url: registration.value.client_url,
            })
            .collect(),
    })
}

/// 404 `cluster_node_not_found`.
fn node_not_found() -> Response {
    error_response(
        StatusCode::NOT_FOUND,
        ErrorCode::ClusterNodeNotFound,
        "no such node is registered".into(),
    )
}

/// The answer to a failed drain request or end: 503 `unavailable` when it
/// may have applied, else 503 `cluster_unavailable`.
fn drain_failure(error: &ControlPlaneError) -> Response {
    if !error.may_have_applied() {
        return unavailable(error);
    }
    tracing::warn!(%error, "a drain's outcome is unknown");
    crate::graphs::unavailable("the outcome is unknown; read the nodes to learn whether it changed")
}

/// `POST /v1/cluster/nodes/{node}/drain`: marks a registered node as being
/// drained, with `force` from the body (`false` without one). The node
/// then takes no new graph and moves its graphs away on its own
/// ([`crate::migration::drain`]). Asked again, it keeps the first request
/// time and takes the new `force`.
async fn request_drain(
    Extension(cluster): Extension<ClusterNode>,
    Path(node): Path<String>,
    body: axum::body::Bytes,
) -> Response {
    let Ok(node) = ClusterNodeId::new(node) else {
        return node_not_found();
    };
    let body = if body.is_empty() {
        Ok(DrainBody::default())
    } else {
        serde_json::from_slice::<DrainBody>(&body)
    };
    let Ok(DrainBody { force }) = body else {
        return crate::graphs::invalid("the body must be empty or a JSON object with force only");
    };
    if cluster.layout2() && node != *cluster.node_id() {
        return super::wrong_node(&node, "request its own drain");
    }
    let drain = Drain {
        node,
        force,
        requested_at_ms: super::placement::wall_clock_ms(),
    };
    let target = drain.node.clone();
    let marked = cluster.plane().mark_drain(drain).await;
    let event = super::audit::Event::new(super::audit::Kind::Drain, &cluster);
    match &marked {
        Ok(drain) => event
            .revision(drain.revision)
            .applied(&format!("drain of node {target} requested")),
        Err(error) => event.failed(error),
    }
    match marked {
        Ok(drain) => {
            let mut response = fresh(DrainAnswer {
                node: drain.value.node.as_str().to_owned(),
                drain: DrainView::from(&drain.value),
            });
            *response.status_mut() = StatusCode::ACCEPTED;
            response
        }
        Err(ControlPlaneError::Conflict(Conflict::NodeNotRegistered)) => node_not_found(),
        Err(error) => drain_failure(&error),
    }
}

/// `DELETE /v1/cluster/nodes/{node}/drain`: ends the node's drain, if any;
/// it takes new graphs again. Moves already requested go on.
async fn end_drain(
    Extension(cluster): Extension<ClusterNode>,
    Path(node): Path<String>,
) -> Response {
    let Ok(node) = ClusterNodeId::new(node) else {
        return node_not_found();
    };
    if cluster.layout2() && node != *cluster.node_id() {
        return super::wrong_node(&node, "end its own drain");
    }
    let event = super::audit::Event::new(super::audit::Kind::DrainEnd, &cluster);
    let target = node.clone();
    match cluster.plane().clear_drain(node).await {
        Ok(()) => {
            event.applied(&format!("drain of node {target} ended"));
            StatusCode::NO_CONTENT.into_response()
        }
        Err(error) => {
            event.failed(&error);
            drain_failure(&error)
        }
    }
}

/// `GET /v1/cluster/graphs`: one page of every tenant's graphs, in
/// identifier order, graphs being deleted included.
async fn graphs(
    Extension(cluster): Extension<ClusterNode>,
    query: Result<Query<ListQuery>, axum::extract::rejection::QueryRejection>,
) -> Response {
    let Ok(Query(query)) = query else {
        return crate::graphs::invalid(
            "query parameters must be limit and after, each at most once",
        );
    };
    let limit = match query.limit.as_deref() {
        None => DEFAULT_LIMIT,
        Some(text) => match text.parse::<usize>() {
            Ok(limit)
                if (1..=MAX_LIMIT).contains(&limit) && text.bytes().all(|b| b.is_ascii_digit()) =>
            {
                limit
            }
            _ => return crate::graphs::invalid("limit must be an integer from 1 to 1000"),
        },
    };
    let after = match query.after.as_deref() {
        None => None,
        Some(text) => match crate::graphs::graph_id(text) {
            Some(id) => Some(super::cluster_graph(&id)),
            None => {
                return error_response(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    ErrorCode::InvalidCursor,
                    "after must be a graph identifier".into(),
                );
            }
        },
    };
    let read = async {
        let page = cluster.plane().all_graphs(after, limit).await?;
        Ok::<_, ControlPlaneError>((page, registered(&cluster).await?))
    };
    let (page, registered) = match read.await {
        Ok(read) => read,
        Err(error) => return unavailable(&error),
    };
    fresh(GraphList {
        graphs: page
            .entries
            .iter()
            .map(|entry| GraphView::of(&entry.value, registered.contains(&entry.value.owner)))
            .collect(),
        next_after: page.next_after.map(|graph| graph.as_str().to_owned()),
    })
}

/// `GET /v1/cluster/graphs/{graph_id}`: one graph's catalog entry, claim,
/// planned move and replicas.
async fn graph(Extension(cluster): Extension<ClusterNode>, Path(id): Path<String>) -> Response {
    let Some(id) = crate::graphs::graph_id(&id) else {
        return crate::graphs::not_found();
    };
    let graph = super::cluster_graph(&id);
    let plane = cluster.plane();
    let read = async {
        let Some(entry) = plane.graph(graph.clone()).await? else {
            return Ok(None);
        };
        let owner_registered = plane.node(entry.value.owner.clone()).await?.is_some();
        let claim = plane.claim_of(graph.clone()).await?;
        let migration = plane.migration(graph.clone()).await?;
        let request = plane.move_request(graph.clone()).await?;
        let led = cluster.leading().get(&graph);
        let replicas = entry.value.replica_set.as_ref();
        Ok::<_, ControlPlaneError>(Some(GraphDetail {
            replication: replicas.map(|set| ReplicationView::of(set, led.as_deref())),
            graph: GraphView::of(&entry.value, owner_registered),
            claim: claim.map(|claim| claim.value.into()),
            migration: migration.map(|record| record.value.into()),
            move_request: request.map(|request| request.value.into()),
        }))
    };
    match read.await {
        Ok(Some(detail)) => fresh(detail),
        Ok(None) => crate::graphs::not_found(),
        Err(error) => unavailable(&error),
    }
}

/// 409 `move_refused`, saying why.
fn refused(message: &str) -> Response {
    error_response(
        StatusCode::CONFLICT,
        ErrorCode::MoveRefused,
        message.to_owned(),
    )
}

/// Why a move is refused that was decided on what is no longer so.
const CHANGED: &str = "the cluster changed meanwhile; read it again and retry";

/// The answer to a failed move request or withdrawal.
fn move_failure(error: &ControlPlaneError) -> Response {
    let refusal = match error {
        ControlPlaneError::Conflict(conflict) => match conflict {
            Conflict::GraphNotFound => return crate::graphs::not_found(),
            Conflict::GraphState { .. } => "the graph is not active",
            Conflict::MigrationOpen => "a move of the graph is under way",
            Conflict::GraphReplicated => {
                "a replicated graph moves only to a node that has a replica of it"
            }
            Conflict::NotInSync => "the replica on the destination is not in sync",
            Conflict::MoveRequested { .. } => "a move of the graph is already requested",
            Conflict::NodeNotRegistered => "the destination is not registered",
            Conflict::NodeDraining => "the destination is being drained",
            Conflict::CapacityExceeded { .. } => "the destination has no room for the graph",
            Conflict::MoveRequestNotFound => "no move of the graph is requested",
            _ => CHANGED,
        },
        ControlPlaneError::Invalid(_) => "the graph is on the destination already",
        error if !error.may_have_applied() => return unavailable(error),
        error => {
            tracing::warn!(%error, "a move request's outcome is unknown");
            return crate::graphs::unavailable(
                "the outcome is unknown; read the graph to learn whether it changed",
            );
        }
    };
    refused(refusal)
}

/// `POST /v1/cluster/graphs/{graph_id}/move`: records a request to move the
/// graph to `destination`, with room for it reserved there (by the
/// destination's advertised capacity); the destination carries it out.
///
/// A node renews its registration whenever the capacity it advertises
/// changes. If the destination does so between the reading and the
/// reservation, the control plane refuses the request and records nothing;
/// it is then sent again on what a new reading shows ([`send_again`]).
async fn request_move(
    Extension(cluster): Extension<ClusterNode>,
    Extension(resources): Extension<Arc<Graphs>>,
    Path(id): Path<String>,
    body: Result<Json<MoveBody>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let began = Instant::now();
    let Some(id) = crate::graphs::graph_id(&id) else {
        return crate::graphs::not_found();
    };
    let Ok(Json(body)) = body else {
        return crate::graphs::invalid("the body must be a JSON object with destination only");
    };
    let Ok(destination) = ClusterNodeId::new(body.destination) else {
        return crate::graphs::invalid("destination must be a node identifier");
    };
    let graph = super::cluster_graph(&id);
    let plane = cluster.plane();
    let mut first_owner = None;
    let mut attempt = 1;
    let requested = loop {
        let (owner, request) = match new_move(&cluster, &graph, &destination).await {
            Ok(new) => new,
            Err(response) => return *response,
        };
        // The request was for the graph as its owner held it then.
        if *first_owner.get_or_insert_with(|| owner.clone()) != owner {
            break Err(ControlPlaneError::Conflict(Conflict::RevisionMismatch {
                current: None,
            }));
        }
        let requested = plane.request_move(request).await;
        if let Err(error) = &requested {
            cluster.telemetry().reservation_refused(error);
            if send_again(error, attempt, began.elapsed(), resources.request_timeout()) {
                tracing::info!(
                    graph_id = id.as_str(),
                    %destination,
                    attempt,
                    "the destination registered again meanwhile; requesting the move again"
                );
                attempt += 1;
                continue;
            }
        }
        break requested;
    };
    let event = super::audit::Event::new(super::audit::Kind::MoveRequest, &cluster).graph(&id);
    match &requested {
        Ok(request) => event.revision(request.revision).applied(&format!(
            "move to node {} requested",
            request.value.destination
        )),
        Err(error) => event.failed(error),
    }
    match requested {
        Ok(request) => {
            let mut response = fresh(MoveRequestView::from(request.value));
            *response.status_mut() = StatusCode::ACCEPTED;
            response
        }
        // Layout 2: the graph's owner alone requests its move.
        Err(ControlPlaneError::Conflict(Conflict::NotOwner { owner })) => {
            super::wrong_node(&owner, "request this graph's move (its owner)")
        }
        Err(error) => move_failure(&error),
    }
}

/// Whether a move request that failed with `error` is sent again, after
/// `attempt` attempts that took `elapsed` of a request's time `limit`.
///
/// Only after a refusal because the destination's registration changed: that
/// one proves that no move was recorded. An unknown outcome never is, since
/// the request may stand. The second half of the time is for the attempt under
/// way: a request that reached its limit would have an unknown outcome.
fn send_again(
    error: &ControlPlaneError,
    attempt: usize,
    elapsed: Duration,
    limit: Duration,
) -> bool {
    matches!(
        error,
        ControlPlaneError::Conflict(Conflict::RevisionMismatch { .. })
    ) && attempt < MOVE_ATTEMPTS
        && elapsed < limit / 2
}

/// The request to move `graph` to `destination` by what the control plane
/// shows now, with the graph's owner and its epoch; or the answer that
/// refuses it.
async fn new_move(
    cluster: &ClusterNode,
    graph: &GraphId,
    destination: &ClusterNodeId,
) -> Result<((ClusterNodeId, Epoch), NewMoveRequest), Box<Response>> {
    let plane = cluster.plane();
    let read = async {
        let entry = plane.graph(graph.clone()).await?;
        let registration = plane.node(destination.clone()).await?;
        let owner = match &entry {
            Some(entry) => plane.node(entry.value.owner.clone()).await?,
            None => None,
        };
        Ok::<_, ControlPlaneError>((entry, registration, owner))
    };
    let (entry, registration, owner) = read.await.map_err(|error| unavailable(&error))?;
    let Some(entry) = entry else {
        return Err(crate::graphs::not_found().into());
    };
    if !movable(&entry.value) {
        return Err(refused("only durable and external/snapshot graphs move").into());
    }
    let Some(registration) = registration else {
        return Err(refused("the destination is not registered").into());
    };
    // A move needs the same internal TLS setting on both nodes (ADR 0034
    // decision 4); an unregistered owner is the destination's to refuse.
    let mixed = owner.and_then(|owner| {
        crate::cluster::mixed_internal_tls(
            (
                &owner.value.node,
                owner.value.internal_url.starts_with("https://"),
            ),
            (
                &registration.value.node,
                registration.value.internal_url.starts_with("https://"),
            ),
        )
    });
    if let Some(reason) = mixed {
        return Err(refused(&reason).into());
    }
    let Some(capacity) = Capacity::decode(&registration.value.advertised) else {
        return Err(refused("the destination advertises no capacity this node reads").into());
    };
    let request = NewMoveRequest {
        graph: graph.clone(),
        destination: destination.clone(),
        // The graph's size is not in the catalog: the destination checks
        // its memory when it installs the graph.
        reservation: ReservationRequest {
            bytes: 0,
            registration: registration.revision,
            room: capacity.room(),
        },
        now_ms: super::placement::wall_clock_ms(),
    };
    Ok(((entry.value.owner, entry.value.epoch), request))
}

/// `DELETE /v1/cluster/graphs/{graph_id}/move`: withdraws the graph's move
/// request, pending or failed. A move its destination has begun is not
/// withdrawn.
async fn withdraw_move(
    Extension(cluster): Extension<ClusterNode>,
    Path(id): Path<String>,
) -> Response {
    let Some(id) = crate::graphs::graph_id(&id) else {
        return crate::graphs::not_found();
    };
    let graph = super::cluster_graph(&id);
    let plane = cluster.plane();
    let read = async {
        let entry = plane.graph(graph.clone()).await?;
        let request = plane.move_request(graph.clone()).await?;
        let migration = plane.migration(graph.clone()).await?;
        Ok::<_, ControlPlaneError>((entry, request, migration))
    };
    let (entry, request, migration) = match read.await {
        Ok(read) => read,
        Err(error) => return unavailable(&error),
    };
    if entry.is_none() {
        return crate::graphs::not_found();
    }
    let Some(request) = request else {
        return refused("no move of the graph is requested");
    };
    let begun = migration.is_some_and(|record| {
        !record.value.state.is_terminal() && record.value.destination == request.value.destination
    });
    if begun && request.value.state == MoveRequestState::Pending {
        return refused("the destination has begun the move; it ends on its own");
    }
    match plane.remove_move(graph, request.revision).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        // Layout 2: the destination alone writes the request's end.
        Err(ControlPlaneError::Conflict(Conflict::NotOwner { owner })) => {
            super::wrong_node(&owner, "withdraw this move (its destination)")
        }
        Err(error) => move_failure(&error),
    }
}

#[cfg(test)]
#[path = "admin_tests.rs"]
mod tests;
