//! Per-graph data routes (`/v1/graphs/{graph_id}/...`, experimental, new in
//! 1.4; #155 G2, ADR 0015).
//!
//! The operations, batch, stats and inspection routes of a graph created
//! through `/v1/graphs`, with the contracts, headers and errors of the
//! single-graph routes, which keep acting on the default graph. The
//! differences are the tenant scope and the failure of one graph:
//!
//! - the owning tenant comes from the authenticated principal
//!   ([`graph_scope`]), with the `tenant` query parameter for a tenant
//!   administrator, as on the graph resource routes; the route's role
//!   (`read`, or `inspect` for inspection) is authorized on that tenant
//!   before the graph is looked up, so a missing role answers 403 whether or
//!   not the graph exists;
//! - the graph is looked up only in that tenant's scope: another tenant's
//!   graph, a graph being deleted, an unknown and a malformed identifier
//!   all answer the same 404 `graph_not_found`;
//! - a request containing a mutation also needs `mutate` on the tenant,
//!   checked after parsing and before admission, as on `/v1/operations`;
//! - the graph's own mode (recorded at creation) decides whether direct
//!   mutations are accepted;
//! - a failed graph answers 409 `graph_unavailable` and the server keeps
//!   serving its other graphs (per-graph fail-stop);
//! - a job also takes one of the tenant's pending-job slots; a tenant at its
//!   quota is answered 503 `busy`, counted as the `tenant_quota` rejection.
//!
//! Responses carry the graph's identifier in `X-Knotrel-Graph-Id`. The
//! single-graph routes never look a graph up in the registry.

use axum::{
    Extension,
    extract::{Path, State},
    http::StatusCode,
    response::Response,
};

use crate::ServerMode;
use crate::api::{
    self, Batch, ErrorCode, InspectPairs, Operation, QueryPairs, SimdJson, error_response,
};
use crate::auth::{Action, Grant, graph_scope};
use crate::graphs::{graph_id, not_found, scope_error};
use crate::service::{ScopedGraph, Service, Target};

/// The query parameter that selects a tenant (tenant administrators only).
const TENANT: &str = "tenant";

/// A response that ends a request before its job, boxed to keep results
/// small.
type Refused = Box<Response>;

/// Query parameters as name and value pairs.
type Pairs = Vec<(String, String)>;

/// The `tenant` selection of a per-graph request and its other query
/// parameters, or the 422 response for a repeated `tenant`.
fn split_tenant(pairs: Pairs) -> Result<(Option<String>, Pairs), Refused> {
    let mut selection = None;
    let mut rest = Vec::with_capacity(pairs.len());
    for (name, value) in pairs {
        if name == TENANT {
            if selection.is_some() {
                return Err(Box::new(invalid("duplicate query parameter `tenant`")));
            }
            selection = Some(value);
        } else {
            rest.push((name, value));
        }
    }
    Ok((selection, rest))
}

fn invalid(message: &str) -> Response {
    error_response(
        StatusCode::UNPROCESSABLE_ENTITY,
        ErrorCode::InvalidRequest,
        message.into(),
    )
}

/// Resolves the tenant, authorizes `action` on it and looks the graph up in
/// its scope only (§4 of the design note on #155).
fn resolve(
    service: &Service,
    grant: Option<&Grant>,
    selection: Option<&str>,
    id: &str,
    action: Action,
) -> Result<Target, Refused> {
    let tenant =
        graph_scope(grant, selection, action).map_err(|error| Box::new(scope_error(error)))?;
    let handle = graph_id(id)
        .and_then(|id| service.runtime().get(&tenant, &id).ok())
        .ok_or_else(|| Box::new(not_found()))?;
    let mode = recorded_mode(handle.record().mode(), service.mode());
    Ok(Target::Graph(std::sync::Arc::new(ScopedGraph::new(
        handle, mode,
    ))))
}

/// The mode recorded at creation; a record without one has the server's
/// mode.
fn recorded_mode(recorded: Option<&str>, server: ServerMode) -> ServerMode {
    match recorded {
        Some("standalone") => ServerMode::Standalone,
        Some("source_managed") => ServerMode::SourceManaged,
        _ => server,
    }
}

/// The 403 response when a request containing a mutation lacks `mutate` on
/// the tenant; `None` passes, and so does every request without
/// authentication.
fn mutation_refusal(
    grant: Option<&Grant>,
    selection: Option<&str>,
    mutates: bool,
) -> Option<Response> {
    if !mutates || grant.is_none() {
        return None;
    }
    // The route's role was authorized on the same selection, so only
    // `ScopeError::Forbidden` (403) can occur here.
    graph_scope(grant, selection, Action::Mutate)
        .err()
        .map(scope_error)
}

/// The `tenant` selection of a route whose other query parameters are
/// ignored, as on `/v1/operations`, `/v1/batch` and `/v1/stats`.
fn selection_only(query: QueryPairs) -> Result<Option<String>, Refused> {
    let pairs = api::query_pairs(query).map_err(|message| Box::new(invalid(&message)))?;
    split_tenant(pairs).map(|(selection, _)| selection)
}

/// `POST /v1/graphs/{graph_id}/operations`.
pub(crate) async fn single(
    State(service): State<Service>,
    grant: Option<Extension<Grant>>,
    Path(id): Path<String>,
    query: QueryPairs,
    request: Result<SimdJson<Operation>, Response>,
) -> Response {
    let selection = match selection_only(query) {
        Ok(selection) => selection,
        Err(response) => return *response,
    };
    let grant = grant.as_deref();
    let target = match resolve(&service, grant, selection.as_deref(), &id, Action::Read) {
        Ok(target) => target,
        Err(response) => return *response,
    };
    let SimdJson(operation) = match request {
        Ok(operation) => operation,
        Err(response) => return response,
    };
    if let Some(response) = mutation_refusal(grant, selection.as_deref(), !operation.is_query()) {
        return response;
    }
    api::single_on(&service, &target, operation).await
}

/// `POST /v1/graphs/{graph_id}/batch`.
pub(crate) async fn batch(
    State(service): State<Service>,
    grant: Option<Extension<Grant>>,
    Path(id): Path<String>,
    query: QueryPairs,
    request: Result<SimdJson<Batch>, Response>,
) -> Response {
    let selection = match selection_only(query) {
        Ok(selection) => selection,
        Err(response) => return *response,
    };
    let grant = grant.as_deref();
    let target = match resolve(&service, grant, selection.as_deref(), &id, Action::Read) {
        Ok(target) => target,
        Err(response) => return *response,
    };
    let SimdJson(batch) = match request {
        Ok(batch) => batch,
        Err(response) => return response,
    };
    // The whole batch is refused before admission, so no operation of a
    // mixed batch is applied without the mutate role.
    if let Some(response) = mutation_refusal(grant, selection.as_deref(), batch.mutates()) {
        return response;
    }
    api::batch_on(&service, &target, batch).await
}

/// `GET /v1/graphs/{graph_id}/stats`.
pub(crate) async fn stats(
    State(service): State<Service>,
    grant: Option<Extension<Grant>>,
    Path(id): Path<String>,
    query: QueryPairs,
) -> Response {
    let selection = match selection_only(query) {
        Ok(selection) => selection,
        Err(response) => return *response,
    };
    match resolve(
        &service,
        grant.as_deref(),
        selection.as_deref(),
        &id,
        Action::Read,
    ) {
        Ok(target) => api::stats_on(&service, &target).await,
        Err(response) => *response,
    }
}

/// Resolves an inspection request: the `tenant` selection is taken out of
/// the query and the remaining parameters are validated by the inspection
/// handler, as on the single-graph routes.
fn resolve_inspection(
    service: &Service,
    grant: Option<&Grant>,
    id: &str,
    query: QueryPairs,
) -> Result<(Target, InspectPairs), Refused> {
    // A malformed query string has no readable selection: the request is
    // authorized as the caller's own tenant, then answered 422.
    let split = api::query_pairs(query).map(split_tenant);
    let (selection, pairs) = split.map_or(Ok((None, Err(()))), |s| s.map(|(t, r)| (t, Ok(r))))?;
    let pairs = pairs.map_err(|()| "malformed query string".to_owned());
    let target = resolve(service, grant, selection.as_deref(), id, Action::Inspect)?;
    Ok((target, pairs))
}

/// The response to a path whose segments do not percent-decode to UTF-8:
/// graph identifiers are ASCII, so it is authorized like any request of the
/// caller's tenant and answered 422, without a lookup.
fn path_rejection(grant: Option<&Grant>) -> Response {
    match graph_scope(grant, None, Action::Inspect) {
        Ok(_) => invalid("path segment is not valid UTF-8"),
        Err(error) => scope_error(error),
    }
}

/// `GET /v1/graphs/{graph_id}/nodes`.
pub(crate) async fn list_nodes(
    State(service): State<Service>,
    grant: Option<Extension<Grant>>,
    Path(id): Path<String>,
    query: QueryPairs,
) -> Response {
    match resolve_inspection(&service, grant.as_deref(), &id, query) {
        Ok((target, pairs)) => api::list_nodes_on(&service, &target, pairs).await,
        Err(response) => *response,
    }
}

/// The `{graph_id}` and `{node}` segments of a node inspection path.
type GraphNodePath = Result<Path<(String, String)>, axum::extract::rejection::PathRejection>;

/// `GET /v1/graphs/{graph_id}/nodes/{node}`.
pub(crate) async fn get_node(
    State(service): State<Service>,
    grant: Option<Extension<Grant>>,
    path: GraphNodePath,
    query: QueryPairs,
) -> Response {
    let Ok(Path((id, node))) = path else {
        return path_rejection(grant.as_deref());
    };
    match resolve_inspection(&service, grant.as_deref(), &id, query) {
        Ok((target, pairs)) => api::get_node_on(&service, &target, &node, pairs).await,
        Err(response) => *response,
    }
}

/// `GET /v1/graphs/{graph_id}/nodes/{node}/edges`.
pub(crate) async fn list_node_edges(
    State(service): State<Service>,
    grant: Option<Extension<Grant>>,
    path: GraphNodePath,
    query: QueryPairs,
) -> Response {
    let Ok(Path((id, node))) = path else {
        return path_rejection(grant.as_deref());
    };
    match resolve_inspection(&service, grant.as_deref(), &id, query) {
        Ok((target, pairs)) => api::list_node_edges_on(&service, &target, &node, pairs).await,
        Err(response) => *response,
    }
}

/// `GET /v1/graphs/{graph_id}/edges`.
pub(crate) async fn list_edges(
    State(service): State<Service>,
    grant: Option<Extension<Grant>>,
    Path(id): Path<String>,
    query: QueryPairs,
) -> Response {
    match resolve_inspection(&service, grant.as_deref(), &id, query) {
        Ok((target, pairs)) => api::list_edges_on(&service, &target, pairs).await,
        Err(response) => *response,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pairs(items: &[(&str, &str)]) -> Vec<(String, String)> {
        items
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect()
    }

    #[test]
    fn a_record_without_a_mode_has_the_servers_mode() {
        for server in [ServerMode::Standalone, ServerMode::SourceManaged] {
            assert_eq!(recorded_mode(None, server), server);
            assert_eq!(
                recorded_mode(Some("standalone"), server),
                ServerMode::Standalone
            );
            assert_eq!(
                recorded_mode(Some("source_managed"), server),
                ServerMode::SourceManaged
            );
        }
    }

    #[test]
    fn the_tenant_selection_is_taken_out_of_the_query() {
        let (selection, rest) = split_tenant(pairs(&[
            ("limit", "5"),
            ("tenant", "acme"),
            ("state", "all"),
        ]))
        .expect("one selection");
        assert_eq!(selection.as_deref(), Some("acme"));
        assert_eq!(rest, pairs(&[("limit", "5"), ("state", "all")]));

        let (selection, rest) = split_tenant(pairs(&[("limit", "5")])).expect("no selection");
        assert_eq!(selection, None);
        assert_eq!(rest, pairs(&[("limit", "5")]));

        let refused = split_tenant(pairs(&[("tenant", "a"), ("tenant", "b")]))
            .expect_err("a repeated selection is refused");
        assert_eq!(refused.status(), StatusCode::UNPROCESSABLE_ENTITY);
    }
}
