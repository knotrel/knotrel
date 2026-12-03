//! Per-graph data routes (`/v1/graphs/{graph_id}/...`, issue #155 G2):
//! operations, batch, stats and inspection on a created graph, tenant
//! scoping, role checks before lookup, per-graph mode, and the default
//! graph's routes left unchanged. Functional checks only; no performance
//! claim.

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{HeaderMap, Request, StatusCode},
};
use knotrel_server::auth::{Authentication, GatewayIdentity};
use knotrel_server::{ServerConfig, ServerMode, router_with_config};
use serde_json::{Value, json};
use tower::ServiceExt;

const SUBJECT: &str = "x-knotrel-auth-subject";
const TENANT: &str = "x-knotrel-auth-tenant";
const ROLES: &str = "x-knotrel-auth-roles";
const NEVER: &str = "g_00000000-0000-4000-8000-000000000000";

struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    body: Value,
    text: String,
}

impl Reply {
    fn code(&self) -> &str {
        self.body["code"].as_str().unwrap_or("")
    }
    fn header(&self, name: &str) -> &str {
        self.headers
            .get(name)
            .map_or("", |value| value.to_str().unwrap())
    }
}

async fn send(
    app: &Router,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<Value>,
) -> Reply {
    let mut request = Request::builder().method(method).uri(path);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let request = match body {
        Some(body) => request
            .header("content-type", "application/json")
            .body(Body::from(body.to_string())),
        None => request.body(Body::empty()),
    }
    .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    Reply {
        status,
        headers,
        body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        text: String::from_utf8_lossy(&bytes).into_owned(),
    }
}

fn gateway(config: ServerConfig) -> Router {
    router_with_config(
        config.with_authentication(Authentication::gateway_identity(GatewayIdentity::new())),
    )
}

/// Identity headers of a principal of `tenant` with `roles`.
fn who<'a>(tenant: &'a str, roles: &'a str) -> Vec<(&'a str, &'a str)> {
    let mut headers = vec![(SUBJECT, "svc"), (ROLES, roles)];
    if !tenant.is_empty() {
        headers.push((TENANT, tenant));
    }
    headers
}

async fn create(app: &Router, headers: &[(&str, &str)], body: Value) -> String {
    let created = send(app, "POST", "/v1/graphs", headers, Some(body)).await;
    assert_eq!(created.status, StatusCode::CREATED, "{:?}", created.body);
    created.body["id"].as_str().unwrap().to_owned()
}

fn link(source: &str, target: &str) -> Value {
    json!({"op": "link", "source": source, "target": target})
}

fn connected(source: &str, target: &str) -> Value {
    json!({"op": "connected", "source": source, "target": target})
}

#[tokio::test]
async fn data_routes_act_on_the_named_graph_only() {
    let app = router_with_config(ServerConfig::default().with_inspection(true));
    let id = create(&app, &[], json!({"name": "billing"})).await;
    let base = format!("/v1/graphs/{id}");

    let linked = send(
        &app,
        "POST",
        &format!("{base}/operations"),
        &[],
        Some(link("1", "2")),
    )
    .await;
    assert_eq!(linked.status, StatusCode::OK, "{:?}", linked.body);
    assert_eq!(linked.body, json!({"result": "changed", "changed": true}));
    assert_eq!(linked.header("x-knotrel-graph-id"), id);
    assert_eq!(linked.header("x-knotrel-state-version"), "1");
    assert_eq!(linked.header("etag"), "\"0.1.\"");

    let batch = send(
        &app,
        "POST",
        &format!("{base}/batch"),
        &[],
        Some(json!({"operations": [link("2", "3"), connected("1", "3"), connected("1", "9")]})),
    )
    .await;
    assert_eq!(batch.status, StatusCode::OK, "{:?}", batch.body);
    assert_eq!(batch.body["results"][1]["connected"], true);
    assert_eq!(batch.body["results"][2]["code"], "unknown_node");
    assert_eq!(batch.header("x-knotrel-graph-id"), id);

    let stats = send(&app, "GET", &format!("{base}/stats"), &[], None).await;
    assert_eq!(stats.status, StatusCode::OK);
    assert_eq!(stats.body["node_count"], 3);
    assert_eq!(stats.body["edge_count"], 2);
    assert_eq!(stats.body["state_version"], "2");
    assert_eq!(stats.header("cache-control"), "no-store");
    assert_eq!(stats.header("x-knotrel-graph-id"), id);

    let nodes = send(&app, "GET", &format!("{base}/nodes?limit=2"), &[], None).await;
    assert_eq!(nodes.status, StatusCode::OK, "{:?}", nodes.body);
    assert_eq!(nodes.body["nodes"].as_array().unwrap().len(), 2);
    assert_eq!(nodes.body["next_after"], "2");
    let node = send(&app, "GET", &format!("{base}/nodes/2"), &[], None).await;
    assert_eq!(node.status, StatusCode::OK, "{:?}", node.body);
    assert_eq!(node.body["node"], "2");
    let incident = send(&app, "GET", &format!("{base}/nodes/2/edges"), &[], None).await;
    assert_eq!(incident.status, StatusCode::OK, "{:?}", incident.body);
    assert_eq!(incident.body["edges"].as_array().unwrap().len(), 2);
    let edges = send(&app, "GET", &format!("{base}/edges"), &[], None).await;
    assert_eq!(edges.status, StatusCode::OK, "{:?}", edges.body);
    assert_eq!(edges.body["edges"].as_array().unwrap().len(), 2);
    let unknown = send(&app, "GET", &format!("{base}/nodes/9"), &[], None).await;
    assert_eq!(unknown.code(), "unknown_node");
    let bad_query = send(&app, "GET", &format!("{base}/nodes?colour=red"), &[], None).await;
    assert_eq!(bad_query.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(bad_query.code(), "invalid_request");

    // The default graph is untouched and its routes still name it.
    let default = send(&app, "GET", "/v1/stats", &[], None).await;
    assert_eq!(default.body["node_count"], 0);
    assert_eq!(default.header("x-knotrel-graph-id"), "default");
    let default_nodes = send(&app, "GET", "/v1/nodes", &[], None).await;
    assert_eq!(default_nodes.body["nodes"], json!([]));

    // A second graph has its own state.
    let other = create(&app, &[], json!({})).await;
    let other_stats = send(&app, "GET", &format!("/v1/graphs/{other}/stats"), &[], None).await;
    assert_eq!(other_stats.body["node_count"], 0);
}

#[tokio::test]
async fn request_checks_match_the_single_graph_routes() {
    let app = router_with_config(ServerConfig::default());
    let id = create(&app, &[], json!({})).await;
    let base = format!("/v1/graphs/{id}");
    // Inspection is off by default: refused before admission.
    let disabled = send(&app, "GET", &format!("{base}/nodes"), &[], None).await;
    assert_eq!(disabled.status, StatusCode::CONFLICT);
    assert_eq!(disabled.code(), "inspection_disabled");
    // Batch bounds, lifecycle operations and malformed bodies as on /v1/batch.
    let empty = send(
        &app,
        "POST",
        &format!("{base}/batch"),
        &[],
        Some(json!({"operations": []})),
    )
    .await;
    assert_eq!(empty.code(), "invalid_batch_size");
    let lifecycle = send(
        &app,
        "POST",
        &format!("{base}/operations"),
        &[],
        Some(json!({"op": "remove_node", "node": "1"})),
    )
    .await;
    assert_eq!(lifecycle.code(), "topology_lifecycle_disabled");
    let malformed = send(
        &app,
        "POST",
        &format!("{base}/operations"),
        &[],
        Some(json!({"op": "teleport"})),
    )
    .await;
    assert_eq!(malformed.status, StatusCode::UNPROCESSABLE_ENTITY);
    // Unknown, malformed and default identifiers are all simply not found.
    for graph in [NEVER, "not-an-id", "default"] {
        for (method, route, body) in [
            ("POST", "operations", Some(link("1", "2"))),
            (
                "POST",
                "batch",
                Some(json!({"operations": [link("1", "2")]})),
            ),
            ("GET", "stats", None),
            ("GET", "nodes", None),
            ("GET", "nodes/1", None),
            ("GET", "nodes/1/edges", None),
            ("GET", "edges", None),
        ] {
            let path = format!("/v1/graphs/{graph}/{route}");
            let reply = send(&app, method, &path, &[], body).await;
            assert_eq!(reply.status, StatusCode::NOT_FOUND, "{method} {path}");
            assert_eq!(
                reply.body,
                json!({"result": "error", "code": "graph_not_found", "message": "graph not found"})
            );
        }
    }
    // A deleted graph is gone from the data routes too.
    assert_eq!(
        send(&app, "DELETE", &base, &[], None).await.status,
        StatusCode::NO_CONTENT
    );
    let deleted = send(&app, "GET", &format!("{base}/stats"), &[], None).await;
    assert_eq!(deleted.status, StatusCode::NOT_FOUND);
    assert_eq!(deleted.code(), "graph_not_found");
}

#[tokio::test]
async fn a_source_managed_graph_refuses_direct_mutations() {
    let app = router_with_config(ServerConfig::default());
    let id = create(&app, &[], json!({"mode": "source_managed"})).await;
    let base = format!("/v1/graphs/{id}");
    let mutation = send(
        &app,
        "POST",
        &format!("{base}/operations"),
        &[],
        Some(link("1", "2")),
    )
    .await;
    assert_eq!(mutation.status, StatusCode::CONFLICT);
    assert_eq!(mutation.code(), "direct_mutation_disabled");
    // Queries answer as on an uninitialized source-managed default graph.
    let query = send(
        &app,
        "POST",
        &format!("{base}/operations"),
        &[],
        Some(connected("1", "2")),
    )
    .await;
    assert_eq!(
        query.status,
        StatusCode::SERVICE_UNAVAILABLE,
        "{:?}",
        query.body
    );
    assert_eq!(query.code(), "uninitialized");
    assert_eq!(query.header("x-knotrel-graph-id"), id);
    assert_eq!(query.header("x-knotrel-sync-status"), "uninitialized");
    assert!(!query.header("x-knotrel-instance-id").is_empty());
    let stats = send(&app, "GET", &format!("{base}/stats"), &[], None).await;
    assert_eq!(stats.body["sync_status"], "uninitialized");
    assert_eq!(stats.body["generation"], 0);
    // A batch of queries answers each item `uninitialized`, as on `/v1/batch`.
    let batch = send(
        &app,
        "POST",
        &format!("{base}/batch"),
        &[],
        Some(json!({"operations": [connected("1", "2")]})),
    )
    .await;
    assert_eq!(batch.status, StatusCode::OK);
    assert_eq!(batch.body["results"][0]["code"], "uninitialized");
    assert_eq!(batch.header("x-knotrel-graph-id"), id);

    // And a standalone graph accepts them on a source-managed server.
    let server = router_with_config(ServerConfig::default().with_mode(ServerMode::SourceManaged));
    let standalone = create(&server, &[], json!({"mode": "standalone"})).await;
    let applied = send(
        &server,
        "POST",
        &format!("/v1/graphs/{standalone}/operations"),
        &[],
        Some(link("1", "2")),
    )
    .await;
    assert_eq!(applied.status, StatusCode::OK, "{:?}", applied.body);
    let default = send(&server, "POST", "/v1/operations", &[], Some(link("1", "2"))).await;
    assert_eq!(default.code(), "direct_mutation_disabled");
}

#[tokio::test]
async fn tenants_are_isolated_on_the_data_routes() {
    let app = gateway(ServerConfig::default().with_inspection(true));
    let acme = who("acme", "read,mutate,inspect,graph-admin");
    let globex = who("globex", "read,mutate,inspect,graph-admin");
    let id = create(&app, &acme, json!({})).await;
    let base = format!("/v1/graphs/{id}");
    let applied = send(
        &app,
        "POST",
        &format!("{base}/operations"),
        &acme,
        Some(link("1", "2")),
    )
    .await;
    assert_eq!(applied.status, StatusCode::OK, "{:?}", applied.body);

    // Another tenant gets the 404 of a graph that never existed.
    for graph in [id.as_str(), NEVER] {
        for (method, route, body) in [
            ("POST", "operations", Some(connected("1", "2"))),
            (
                "POST",
                "batch",
                Some(json!({"operations": [link("3", "4")]})),
            ),
            ("GET", "stats", None),
            ("GET", "nodes", None),
            ("GET", "nodes/1", None),
            ("GET", "edges", None),
        ] {
            let path = format!("/v1/graphs/{graph}/{route}");
            let reply = send(&app, method, &path, &globex, body).await;
            assert_eq!(reply.status, StatusCode::NOT_FOUND, "{method} {path}");
            assert_eq!(reply.code(), "graph_not_found");
        }
    }
    // A selected tenant without tenant-admin is forbidden.
    let selected = send(
        &app,
        "GET",
        &format!("{base}/stats?tenant=acme"),
        &globex,
        None,
    )
    .await;
    assert_eq!(selected.status, StatusCode::FORBIDDEN);
    // The owner's graph is unchanged.
    let stats = send(&app, "GET", &format!("{base}/stats"), &acme, None).await;
    assert_eq!(stats.body["node_count"], 2);
    assert_eq!(stats.body["state_version"], "1");
}

#[tokio::test]
async fn roles_are_checked_on_the_tenant_before_lookup() {
    let app = gateway(ServerConfig::default().with_inspection(true));
    let id = create(&app, &who("acme", "graph-admin"), json!({})).await;
    let base = format!("/v1/graphs/{id}");
    let never = format!("/v1/graphs/{NEVER}");

    // Without `read`, operations and stats are forbidden whether or not the
    // graph exists; without `inspect`, inspection is.
    let feeder = who(
        "acme",
        "feeder-control,feeder-data,import,inspect,graph-admin",
    );
    let reader = who("acme", "read");
    for graph in [base.as_str(), never.as_str()] {
        let ops = send(
            &app,
            "POST",
            &format!("{graph}/operations"),
            &feeder,
            Some(connected("1", "2")),
        )
        .await;
        assert_eq!(ops.status, StatusCode::FORBIDDEN, "{graph}");
        let stats = send(&app, "GET", &format!("{graph}/stats"), &feeder, None).await;
        assert_eq!(stats.status, StatusCode::FORBIDDEN, "{graph}");
        let nodes = send(&app, "GET", &format!("{graph}/nodes"), &reader, None).await;
        assert_eq!(nodes.status, StatusCode::FORBIDDEN, "{graph}");
        let edges = send(
            &app,
            "GET",
            &format!("{graph}/nodes/1/edges"),
            &reader,
            None,
        )
        .await;
        assert_eq!(edges.status, StatusCode::FORBIDDEN, "{graph}");
    }
    // `read` alone runs queries but no mutation, not even inside a batch.
    let query = send(
        &app,
        "POST",
        &format!("{base}/operations"),
        &reader,
        Some(connected("1", "2")),
    )
    .await;
    // The query ran: the graph is empty.
    assert_eq!(query.code(), "unknown_node", "{:?}", query.body);
    let mutation = send(
        &app,
        "POST",
        &format!("{base}/operations"),
        &reader,
        Some(link("1", "2")),
    )
    .await;
    assert_eq!(mutation.status, StatusCode::FORBIDDEN);
    let mixed = send(
        &app,
        "POST",
        &format!("{base}/batch"),
        &reader,
        Some(json!({"operations": [connected("1", "2"), link("1", "2")]})),
    )
    .await;
    assert_eq!(mixed.status, StatusCode::FORBIDDEN);
    let stats = send(&app, "GET", &format!("{base}/stats"), &reader, None).await;
    assert_eq!(stats.body["node_count"], 0, "nothing was applied");

    // `mutate` on the tenant is the refinement; it grants nothing on the
    // default graph's routes and vice versa.
    let writer = who("acme", "read,mutate");
    let applied = send(
        &app,
        "POST",
        &format!("{base}/operations"),
        &writer,
        Some(link("1", "2")),
    )
    .await;
    assert_eq!(applied.status, StatusCode::OK, "{:?}", applied.body);
    // A principal without a tenant gets 403; missing identity is 401.
    let tenantless = who("", "read,mutate,inspect");
    assert_eq!(
        send(&app, "GET", &format!("{base}/stats"), &tenantless, None)
            .await
            .status,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        send(&app, "GET", &format!("{base}/stats"), &[], None)
            .await
            .status,
        StatusCode::UNAUTHORIZED
    );
    // The tenant parameter is read once.
    let repeated = send(
        &app,
        "GET",
        &format!("{base}/nodes?tenant=acme&tenant=acme"),
        &who("acme", "inspect,tenant-admin"),
        None,
    )
    .await;
    assert_eq!(repeated.status, StatusCode::UNPROCESSABLE_ENTITY);
    let admin = who("acme", "read,mutate,inspect,tenant-admin");
    for (method, route, body) in [
        ("POST", "operations", Some(connected("1", "2"))),
        (
            "POST",
            "batch",
            Some(json!({"operations": [connected("1", "2")]})),
        ),
        ("GET", "stats", None),
    ] {
        let path = format!("{base}/{route}?tenant=acme&tenant=acme");
        let repeated = send(&app, method, &path, &admin, body).await;
        assert_eq!(repeated.status, StatusCode::UNPROCESSABLE_ENTITY, "{route}");
    }

    // A malformed body is refused after the lookup, as on `/v1/batch`.
    let mut request = axum::http::Request::post(format!("{base}/batch"))
        .header("content-type", "application/json");
    for (name, value) in &writer {
        request = request.header(*name, *value);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::from("{")).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    // A node segment that is not UTF-8 is refused without a lookup, after
    // the role check.
    for route in ["nodes/%FF", "nodes/%FF/edges"] {
        let path = format!("{never}/{route}");
        let inspector = send(&app, "GET", &path, &who("acme", "inspect"), None).await;
        assert_eq!(
            inspector.status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{route}"
        );
        let refused = send(&app, "GET", &path, &reader, None).await;
        assert_eq!(refused.status, StatusCode::FORBIDDEN, "{route}");
    }
}

#[tokio::test]
async fn tenant_administrators_select_the_graphs_tenant() {
    let app = gateway(ServerConfig::default().with_inspection(true));
    let id = create(&app, &who("acme", "graph-admin"), json!({})).await;
    let base = format!("/v1/graphs/{id}");
    let admin = who("ops", "tenant-admin,read,mutate,inspect");
    // Its own tenant does not own the graph.
    let own = send(&app, "GET", &format!("{base}/stats"), &admin, None).await;
    assert_eq!(own.status, StatusCode::NOT_FOUND);
    let applied = send(
        &app,
        "POST",
        &format!("{base}/operations?tenant=acme"),
        &admin,
        Some(link("1", "2")),
    )
    .await;
    assert_eq!(applied.status, StatusCode::OK, "{:?}", applied.body);
    let nodes = send(
        &app,
        "GET",
        &format!("{base}/nodes?tenant=acme&limit=1"),
        &admin,
        None,
    )
    .await;
    assert_eq!(nodes.status, StatusCode::OK, "{:?}", nodes.body);
    assert_eq!(nodes.body["nodes"].as_array().unwrap().len(), 1);
    // Without authentication the parameter has no identity to authorize.
    let local = router_with_config(ServerConfig::default());
    let local_id = create(&local, &[], json!({})).await;
    let refused = send(
        &local,
        "GET",
        &format!("/v1/graphs/{local_id}/stats?tenant=acme"),
        &[],
        None,
    )
    .await;
    assert_eq!(refused.status, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn metrics_label_per_graph_routes_and_expose_the_tenant_quota_reason() {
    let app = router_with_config(ServerConfig::default().with_metrics_enabled(true));
    let id = create(&app, &[], json!({})).await;
    send(&app, "GET", &format!("/v1/graphs/{id}/stats"), &[], None).await;
    send(&app, "GET", &format!("/v1/graphs/{NEVER}/stats"), &[], None).await;
    let scrape = send(&app, "GET", "/metrics", &[], None).await;
    assert_eq!(scrape.status, StatusCode::OK);
    let text = &scrape.text;
    assert!(
        text.contains(r#"route="/v1/graphs/{graph_id}/stats",status="200""#)
            || text.contains(r#"route="/v1/graphs/{graph_id}/stats""#),
        "{text}"
    );
    assert!(!text.contains(&id), "no series names a graph");
    assert!(
        text.contains(r#"knotrel_requests_rejected_total{reason="tenant_quota",lane="none"} 0"#),
        "{text}"
    );
}
