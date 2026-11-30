//! Graph resources (`/v1/graphs`, issue #155): lifecycle of a graph record,
//! tenant scoping from the authenticated identity, and refusal of forged
//! scopes and enumeration. Functional checks only; no performance claim.

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{HeaderMap, Request, StatusCode},
};
use knotrel_server::auth::{Authentication, GatewayIdentity};
use knotrel_server::{ServerConfig, router_with_config};
use serde_json::{Value, json};
use tower::ServiceExt;

const SUBJECT: &str = "x-knotrel-auth-subject";
const TENANT: &str = "x-knotrel-auth-tenant";
const ROLES: &str = "x-knotrel-auth-roles";

struct Reply {
    status: StatusCode,
    headers: HeaderMap,
    body: Value,
}

impl Reply {
    fn code(&self) -> &str {
        self.body["code"].as_str().unwrap_or("")
    }
    fn etag(&self) -> String {
        self.headers["etag"].to_str().unwrap().to_owned()
    }
    fn id(&self) -> String {
        self.body["id"].as_str().unwrap().to_owned()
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
    }
}

fn local() -> Router {
    router_with_config(ServerConfig::default())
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

const ADMIN: &str = "read,graph-admin";

#[tokio::test]
async fn graph_resource_lifecycle_without_authentication() {
    let app = local();
    let created = send(
        &app,
        "POST",
        "/v1/graphs",
        &[],
        Some(json!({
            "name": "billing",
            "environment": "staging",
            "metadata": {"team": "payments", "tier": "1"}
        })),
    )
    .await;
    assert_eq!(created.status, StatusCode::CREATED, "{:?}", created.body);
    let id = created.id();
    assert!(id.starts_with("g_") && id.len() == 38, "{id}");
    assert_eq!(
        created.headers["location"],
        format!("/v1/graphs/{id}").as_str()
    );
    assert_eq!(created.etag(), "\"1\"");
    let body = &created.body;
    assert_eq!(body["object"], "graph");
    assert_eq!(body["tenant"], Value::Null);
    assert_eq!(body["revision"], "1");
    assert_eq!(body["engine"], "compact-bfs");
    assert_eq!(body["mode"], "standalone");
    assert_eq!(body["status"], "active");
    assert_eq!(body["description"], Value::Null);
    assert!(body["created_at"].as_str().unwrap().ends_with('Z'));

    let path = format!("/v1/graphs/{id}");
    let read = send(&app, "GET", &path, &[], None).await;
    assert_eq!(read.status, StatusCode::OK);
    assert_eq!(read.body, created.body);

    // Merge patch: set, remove a key, clear a field.
    let patch = json!({"description": "ledger", "metadata": {"tier": null}, "environment": null});
    let patched = send(&app, "PATCH", &path, &[("if-match", "\"1\"")], Some(patch)).await;
    assert_eq!(patched.status, StatusCode::OK, "{:?}", patched.body);
    assert_eq!(patched.etag(), "\"2\"");
    assert_eq!(patched.body["description"], "ledger");
    assert_eq!(patched.body["environment"], Value::Null);
    assert_eq!(patched.body["metadata"], json!({"team": "payments"}));

    // Stale precondition: nothing changes.
    let stale = send(
        &app,
        "PATCH",
        &path,
        &[("if-match", "\"1\"")],
        Some(json!({"name": "x"})),
    )
    .await;
    assert_eq!(stale.status, StatusCode::PRECONDITION_FAILED);
    assert_eq!(stale.code(), "precondition_failed");
    // A no-op patch keeps the revision.
    let same = send(&app, "PATCH", &path, &[], Some(json!({"name": "billing"}))).await;
    assert_eq!(same.etag(), "\"2\"");

    // The default graph's routes are untouched and it is never listed.
    let list = send(&app, "GET", "/v1/graphs", &[], None).await;
    assert_eq!(list.status, StatusCode::OK);
    assert_eq!(list.body["graphs"].as_array().unwrap().len(), 1);
    assert_eq!(list.body["next_after"], Value::Null);
    assert_eq!(
        send(&app, "GET", "/v1/graphs/default", &[], None)
            .await
            .status,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send(&app, "GET", "/v1/stats", &[], None).await.status,
        StatusCode::OK
    );

    // Delete with a stale precondition fails; then succeeds.
    let refused = send(&app, "DELETE", &path, &[("if-match", "\"1\"")], None).await;
    assert_eq!(refused.status, StatusCode::PRECONDITION_FAILED);
    let deleted = send(&app, "DELETE", &path, &[("if-match", "\"2\"")], None).await;
    assert_eq!(deleted.status, StatusCode::NO_CONTENT);
    let gone = send(&app, "GET", &path, &[], None).await;
    assert_eq!(gone.status, StatusCode::NOT_FOUND);
    assert_eq!(gone.code(), "graph_not_found");
    assert_eq!(
        send(&app, "DELETE", &path, &[], None).await.status,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn bounds_and_shapes_are_refused_before_creation() {
    let app = local();
    for body in [
        json!({"metadata": {"knotrel.owner": "x"}}),
        json!({"metadata": {"Upper": "x"}}),
        json!({"metadata": {"k": "v".repeat(257)}}),
        json!({"name": "n".repeat(129)}),
        json!({"environment": "Prod"}),
        json!({"engine": "quantum"}),
        json!({"mode": "replica"}),
        json!({"id": "g_00000000-0000-4000-8000-000000000000"}),
        json!({"tenant": "acme"}),
        json!({"metadata": {"k": null}}),
    ] {
        let reply = send(&app, "POST", "/v1/graphs", &[], Some(body.clone())).await;
        assert_eq!(
            reply.status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{body}: {:?}",
            reply.body
        );
        assert_eq!(reply.code(), "invalid_request", "{body}");
        // Messages name the rule, never the value.
        assert!(!reply.body["message"].as_str().unwrap().contains("Upper"));
    }
    let many: serde_json::Map<String, Value> =
        (0..17).map(|i| (format!("k{i}"), json!("v"))).collect();
    let reply = send(
        &app,
        "POST",
        "/v1/graphs",
        &[],
        Some(json!({"metadata": many})),
    )
    .await;
    assert_eq!(reply.status, StatusCode::UNPROCESSABLE_ENTITY);
    // Nothing was created.
    let list = send(&app, "GET", "/v1/graphs", &[], None).await;
    assert!(list.body["graphs"].as_array().unwrap().is_empty());

    // Patch shape errors.
    let id = send(&app, "POST", "/v1/graphs", &[], Some(json!({})))
        .await
        .id();
    let path = format!("/v1/graphs/{id}");
    for patch in [
        json!({"revision": "9"}),
        json!({"name": 1}),
        json!([1]),
        json!({"metadata": 3}),
    ] {
        let reply = send(&app, "PATCH", &path, &[], Some(patch.clone())).await;
        assert_eq!(reply.status, StatusCode::UNPROCESSABLE_ENTITY, "{patch}");
    }
    // `"metadata": null` clears every key.
    send(
        &app,
        "PATCH",
        &path,
        &[],
        Some(json!({"metadata": {"a": "1"}})),
    )
    .await;
    let cleared = send(&app, "PATCH", &path, &[], Some(json!({"metadata": null}))).await;
    assert_eq!(cleared.body["metadata"], json!({}));

    // Query parameters.
    for query in [
        "/v1/graphs?limit=0",
        "/v1/graphs?limit=101",
        "/v1/graphs?limit=x",
        "/v1/graphs?bogus=1",
        "/v1/graphs?tenant=acme",
    ] {
        let reply = send(&app, "GET", query, &[], None).await;
        assert_eq!(reply.status, StatusCode::UNPROCESSABLE_ENTITY, "{query}");
    }
    let cursor = send(&app, "GET", "/v1/graphs?after=nope", &[], None).await;
    assert_eq!(cursor.code(), "invalid_cursor");
}

#[tokio::test]
async fn pages_cover_every_graph_once() {
    let app = local();
    let mut ids = Vec::new();
    for _ in 0..5 {
        ids.push(
            send(&app, "POST", "/v1/graphs", &[], Some(json!({})))
                .await
                .id(),
        );
    }
    ids.sort();
    let mut seen = Vec::new();
    let mut path = "/v1/graphs?limit=2".to_owned();
    loop {
        let page = send(&app, "GET", &path, &[], None).await;
        assert_eq!(page.status, StatusCode::OK);
        for graph in page.body["graphs"].as_array().unwrap() {
            seen.push(graph["id"].as_str().unwrap().to_owned());
        }
        match page.body["next_after"].as_str() {
            Some(next) => path = format!("/v1/graphs?limit=2&after={next}"),
            None => break,
        }
    }
    assert_eq!(seen, ids);
}

#[tokio::test]
async fn idempotent_creation_creates_once() {
    let app = local();
    let body = json!({"name": "orders"});
    let key = [("idempotency-key", "create-orders-1")];
    let first = send(&app, "POST", "/v1/graphs", &key, Some(body.clone())).await;
    let again = send(&app, "POST", "/v1/graphs", &key, Some(body)).await;
    assert_eq!(first.status, StatusCode::CREATED);
    assert_eq!(again.status, StatusCode::CREATED);
    assert_eq!(first.id(), again.id());
    let other = send(&app, "POST", "/v1/graphs", &key, Some(json!({"name": "x"}))).await;
    assert_eq!(other.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(other.code(), "idempotency_key_reused");
    let list = send(&app, "GET", "/v1/graphs", &[], None).await;
    assert_eq!(list.body["graphs"].as_array().unwrap().len(), 1);
    let bad = send(
        &app,
        "POST",
        "/v1/graphs",
        &[("idempotency-key", "")],
        Some(json!({})),
    )
    .await;
    assert_eq!(bad.status, StatusCode::UNPROCESSABLE_ENTITY);
    // After deletion, a retry of the same key reports the graph as gone.
    let path = format!("/v1/graphs/{}", first.id());
    send(&app, "DELETE", &path, &[], None).await;
    let replay = send(
        &app,
        "POST",
        "/v1/graphs",
        &key,
        Some(json!({"name": "orders"})),
    )
    .await;
    assert_eq!(replay.status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn the_graph_quota_applies_to_the_local_tenant() {
    let app = router_with_config(ServerConfig::default().with_tenant_quotas(2, 8, 1).unwrap());
    for _ in 0..2 {
        assert_eq!(
            send(&app, "POST", "/v1/graphs", &[], Some(json!({})))
                .await
                .status,
            StatusCode::CREATED
        );
    }
    let refused = send(&app, "POST", "/v1/graphs", &[], Some(json!({}))).await;
    assert_eq!(refused.status, StatusCode::CONFLICT);
    assert_eq!(refused.code(), "graph_quota_exceeded");
    // The default graph is exempt and keeps serving.
    let query = json!({"op": "add_node", "node": "1"});
    assert_eq!(
        send(&app, "POST", "/v1/operations", &[], Some(query))
            .await
            .status,
        StatusCode::OK
    );
    // Deleting frees a slot once drained.
    let id = send(&app, "GET", "/v1/graphs", &[], None).await.body["graphs"][0]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    send(&app, "DELETE", &format!("/v1/graphs/{id}"), &[], None).await;
    assert_eq!(
        send(&app, "POST", "/v1/graphs", &[], Some(json!({})))
            .await
            .status,
        StatusCode::CREATED
    );
}

#[tokio::test]
async fn engine_and_mode_are_resolved_and_recorded() {
    let app = local();
    let reply = send(
        &app,
        "POST",
        "/v1/graphs",
        &[],
        Some(json!({"engine": "ett", "mode": "source_managed"})),
    )
    .await;
    assert_eq!(reply.status, StatusCode::CREATED);
    assert_eq!(reply.body["engine"], "ett");
    assert_eq!(reply.body["mode"], "source_managed");
    // With topology lifecycle on, engines without it are refused.
    let lifecycle = router_with_config(
        ServerConfig::default()
            .with_topology_lifecycle(true)
            .unwrap(),
    );
    let refused = send(
        &lifecycle,
        "POST",
        "/v1/graphs",
        &[],
        Some(json!({"engine": "hdt"})),
    )
    .await;
    assert_eq!(refused.status, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn tenants_are_isolated_and_enumeration_reveals_nothing() {
    let app = gateway(ServerConfig::default());
    let acme = who("acme", ADMIN);
    let globex = who("globex", ADMIN);
    let created = send(
        &app,
        "POST",
        "/v1/graphs",
        &acme,
        Some(json!({"name": "secret-plan"})),
    )
    .await;
    assert_eq!(created.status, StatusCode::CREATED, "{:?}", created.body);
    assert_eq!(created.body["tenant"], "acme");
    let path = format!("/v1/graphs/{}", created.id());

    // Another tenant: the same 404 as a graph that never existed, for every method.
    let never = "/v1/graphs/g_00000000-0000-4000-8000-000000000000";
    let malformed = "/v1/graphs/not-an-id";
    for target in [path.as_str(), never, malformed] {
        for method in ["GET", "PATCH", "DELETE"] {
            let body = (method == "PATCH").then(|| json!({"name": "x"}));
            let reply = send(&app, method, target, &globex, body).await;
            assert_eq!(reply.status, StatusCode::NOT_FOUND, "{method} {target}");
            assert_eq!(
                reply.body,
                json!({"result": "error", "code": "graph_not_found", "message": "graph not found"})
            );
        }
    }
    let foreign = send(&app, "GET", "/v1/graphs", &globex, None).await;
    assert!(foreign.body["graphs"].as_array().unwrap().is_empty());
    // The owner still sees it unchanged.
    let own = send(&app, "GET", &path, &acme, None).await;
    assert_eq!(own.status, StatusCode::OK);
    assert_eq!(own.body["name"], "secret-plan");
    assert_eq!(own.body["revision"], "1");

    // Forged scopes: a body field, metadata and the tenant parameter without
    // tenant-admin never change the owner.
    let forged = send(
        &app,
        "POST",
        "/v1/graphs",
        &globex,
        Some(json!({"tenant": "acme"})),
    )
    .await;
    assert_eq!(forged.status, StatusCode::UNPROCESSABLE_ENTITY);
    let metadata = send(
        &app,
        "POST",
        "/v1/graphs",
        &globex,
        Some(json!({"metadata": {"tenant": "acme"}})),
    )
    .await;
    assert_eq!(metadata.body["tenant"], "globex");
    let selected = send(&app, "GET", &format!("{path}?tenant=acme"), &globex, None).await;
    assert_eq!(selected.status, StatusCode::FORBIDDEN);
    let listed = send(&app, "GET", "/v1/graphs?tenant=acme", &globex, None).await;
    assert_eq!(listed.status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn roles_are_checked_before_lookup() {
    let app = gateway(ServerConfig::default());
    let id = send(
        &app,
        "POST",
        "/v1/graphs",
        &who("acme", ADMIN),
        Some(json!({})),
    )
    .await
    .id();
    let path = format!("/v1/graphs/{id}");
    let never = "/v1/graphs/g_00000000-0000-4000-8000-000000000000";
    // A reader cannot create, patch or delete; the answer does not depend on
    // whether the graph exists.
    let reader = who("acme", "read");
    for target in [path.as_str(), never] {
        let patch = send(&app, "PATCH", target, &reader, Some(json!({"name": "x"}))).await;
        assert_eq!(patch.status, StatusCode::FORBIDDEN, "{target}");
        let delete = send(&app, "DELETE", target, &reader, None).await;
        assert_eq!(delete.status, StatusCode::FORBIDDEN, "{target}");
    }
    let create = send(&app, "POST", "/v1/graphs", &reader, Some(json!({}))).await;
    assert_eq!(create.status, StatusCode::FORBIDDEN);
    // Feeder and data credentials of the tenant grant nothing here.
    let feeder = who("acme", "feeder-control,feeder-data,import,mutate,inspect");
    assert_eq!(
        send(&app, "GET", &path, &feeder, None).await.status,
        StatusCode::FORBIDDEN
    );
    // A principal without a tenant cannot use graph resources.
    let tenantless = who("", ADMIN);
    assert_eq!(
        send(&app, "GET", "/v1/graphs", &tenantless, None)
            .await
            .status,
        StatusCode::FORBIDDEN
    );
    // Missing identity is 401 as everywhere.
    assert_eq!(
        send(&app, "GET", "/v1/graphs", &[], None).await.status,
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn tenant_administrators_select_a_tenant_with_their_own_roles() {
    let app = gateway(ServerConfig::default());
    let id = send(
        &app,
        "POST",
        "/v1/graphs",
        &who("acme", ADMIN),
        Some(json!({})),
    )
    .await
    .id();
    let path = format!("/v1/graphs/{id}?tenant=acme");
    // An administrator from another tenant (or none) with read may read it.
    let admin = who("", "tenant-admin,read");
    let read = send(&app, "GET", &path, &admin, None).await;
    assert_eq!(read.status, StatusCode::OK, "{:?}", read.body);
    assert_eq!(read.body["tenant"], "acme");
    let list = send(&app, "GET", "/v1/graphs?tenant=acme", &admin, None).await;
    assert_eq!(list.body["graphs"].as_array().unwrap().len(), 1);
    // ... but not change it without graph-admin.
    let patch = send(&app, "PATCH", &path, &admin, Some(json!({"name": "x"}))).await;
    assert_eq!(patch.status, StatusCode::FORBIDDEN);
    // Without a selection it acts on its own tenant: nothing there.
    let own = send(
        &app,
        "GET",
        &format!("/v1/graphs/{id}"),
        &who("globex", "tenant-admin,read"),
        None,
    )
    .await;
    assert_eq!(own.status, StatusCode::NOT_FOUND);
    // A malformed selection is refused.
    let bad = send(&app, "GET", "/v1/graphs?tenant=Acme", &admin, None).await;
    assert_eq!(bad.status, StatusCode::UNPROCESSABLE_ENTITY);
    // A full administrator can create in the selected tenant.
    let created = send(
        &app,
        "POST",
        "/v1/graphs?tenant=globex",
        &who("", "tenant-admin,graph-admin"),
        Some(json!({})),
    )
    .await;
    assert_eq!(created.status, StatusCode::CREATED);
    assert_eq!(created.body["tenant"], "globex");
}

#[tokio::test]
async fn identity_headers_are_ignored_without_authentication() {
    let app = local();
    let created = send(
        &app,
        "POST",
        "/v1/graphs",
        &[(TENANT, "acme"), (SUBJECT, "x"), (ROLES, "read")],
        Some(json!({})),
    )
    .await;
    assert_eq!(created.status, StatusCode::CREATED);
    assert_eq!(created.body["tenant"], Value::Null);
}

/// Explicit engine and mode choices, unknown parameters on every method,
/// malformed and out-of-bound patches, `If-Match: *`.
#[tokio::test]
async fn explicit_choices_and_request_shapes() {
    let app = local();
    for (engine, mode) in [
        ("compact-bfs", "standalone"),
        ("cluster-forest", "standalone"),
        ("hdt", "source_managed"),
    ] {
        let reply = send(
            &app,
            "POST",
            "/v1/graphs",
            &[],
            Some(json!({"engine": engine, "mode": mode})),
        )
        .await;
        assert_eq!(reply.status, StatusCode::CREATED, "{engine}");
        assert_eq!(reply.body["engine"], engine);
        assert_eq!(reply.body["mode"], mode);
    }
    let id = send(&app, "POST", "/v1/graphs", &[], Some(json!({})))
        .await
        .id();
    let path = format!("/v1/graphs/{id}");

    // Unknown query parameters on every method.
    let bogus = format!("{path}?bogus=1");
    for (method, target, body) in [
        ("POST", "/v1/graphs?bogus=1", Some(json!({}))),
        ("GET", bogus.as_str(), None),
        ("PATCH", bogus.as_str(), Some(json!({}))),
        ("DELETE", bogus.as_str(), None),
    ] {
        let reply = send(&app, method, target, &[], body).await;
        assert_eq!(reply.status, StatusCode::UNPROCESSABLE_ENTITY, "{method}");
    }

    // A patch body that is not JSON, and one that breaks a bound.
    let request = Request::builder()
        .method("PATCH")
        .uri(&path)
        .header("content-type", "application/merge-patch+json")
        .body(Body::from("{"))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let long = send(
        &app,
        "PATCH",
        &path,
        &[],
        Some(json!({"name": "n".repeat(200)})),
    )
    .await;
    assert_eq!(long.status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(long.code(), "invalid_request");
    let changed = send(&app, "PATCH", &path, &[], Some(json!({"name": "logged"}))).await;
    assert_eq!(changed.etag(), "\"2\"");
    assert_eq!(
        send(&app, "DELETE", &path, &[("if-match", "*")], None)
            .await
            .status,
        StatusCode::NO_CONTENT
    );
}
