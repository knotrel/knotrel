//! The cluster administration routes under `/v1/cluster/` (cluster mode,
//! experimental, new in 1.5; [ADR 0024]).
//!
//! They show the cluster as the control plane records it: the registered
//! nodes with the capacity each advertises for placement, and every
//! tenant's graphs with their owner, ownership epoch, claim and planned
//! move. Any node answers them, from the cluster catalog, and they are
//! registered only in cluster mode: without it these paths stay unknown, as
//! in 1.4. With authentication, each needs the `cluster-admin` role
//! ([`crate::auth::Action::ClusterAdmin`]), checked by the authentication
//! middleware before the handler runs.
//!
//! [ADR 0024]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0024-whole-graph-distribution.md

use std::collections::BTreeSet;

use axum::extract::{Path, Query};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Extension, Json, Router};
use knotrel_cluster::{
    CatalogEntry, Claim, ClusterNodeId, ControlPlaneError, GraphState, MigrationRecord,
};
use serde::{Deserialize, Serialize};

use super::ClusterNode;
use super::placement::Capacity;
use crate::api::{ErrorCode, Route, error_response};
use crate::service::Service;

/// Default page size of `GET /v1/cluster/graphs`.
const DEFAULT_LIMIT: usize = 100;
/// Largest page size of `GET /v1/cluster/graphs`.
const MAX_LIMIT: usize = 1000;

/// The administration routes of `cluster`, to merge into the client router
/// before its layers, so that they share its authentication, timeout and
/// metrics.
pub(crate) fn routes(cluster: ClusterNode) -> Router<Service> {
    Router::new()
        .route(Route::ClusterNodes.as_str(), get(nodes))
        .route(Route::ClusterGraphs.as_str(), get(graphs))
        .route(Route::ClusterGraph.as_str(), get(graph))
        .layer(Extension(cluster))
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

/// `GET /v1/cluster/graphs/{graph_id}`.
#[derive(Debug, Serialize)]
struct GraphDetail {
    #[serde(flatten)]
    graph: GraphView,
    claim: Option<ClaimView>,
    #[serde(rename = "move")]
    migration: Option<MoveView>,
}

/// Query parameters of `GET /v1/cluster/graphs`.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ListQuery {
    limit: Option<String>,
    after: Option<String>,
}

impl GraphView {
    fn of(entry: &CatalogEntry, owner_registered: bool) -> Self {
        let movable = super::decode_record(&entry.record)
            .and_then(|record| crate::migration::image::kind(&record.record))
            .is_some();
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

fn state_name(state: GraphState) -> &'static str {
    match state {
        GraphState::Loading => "loading",
        GraphState::Active => "active",
        GraphState::Deleting => "deleting",
    }
}

/// A 200 answer with `body`, never cached: it describes the cluster now.
fn fresh(body: impl Serialize) -> Response {
    let mut response = Json(body).into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// 503 `cluster_unavailable`: the catalog could not be read; nothing was
/// changed.
fn unavailable(error: &ControlPlaneError) -> Response {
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
    let registrations = match cluster.plane().nodes().await {
        Ok(registrations) => registrations,
        Err(error) => return unavailable(&error),
    };
    fresh(NodeList {
        nodes: registrations
            .into_iter()
            .map(|registration| NodeView {
                capacity: Capacity::decode(&registration.value.advertised),
                node: registration.value.node.as_str().to_owned(),
                url: registration.value.client_url,
            })
            .collect(),
    })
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

/// `GET /v1/cluster/graphs/{graph_id}`: one graph's catalog entry, claim
/// and planned move.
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
        Ok::<_, ControlPlaneError>(Some(GraphDetail {
            graph: GraphView::of(&entry.value, owner_registered),
            claim: claim.map(|claim| claim.value.into()),
            migration: migration.map(|record| record.value.into()),
        }))
    };
    match read.await {
        Ok(Some(detail)) => fresh(detail),
        Ok(None) => crate::graphs::not_found(),
        Err(error) => unavailable(&error),
    }
}

#[cfg(test)]
#[path = "admin_tests.rs"]
mod tests;
