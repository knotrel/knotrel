//! Abuse controls and abuse tests with authentication on (issue #185, M8.4
//! and M8.5): rate limits per identity, resource bounds that authentication
//! must not bypass, unauthorized replacement and progress claims, feeder
//! failover between identities, stale feeder ownership, malformed inputs, and
//! cross-graph and cross-tenant access on every per-graph route (#155).
//!
//! The rate limiter's refill and recovery are tested on
//! an explicit clock in `abuse.rs`; here the rates are slow enough (per
//! minute) that no token is refilled while a test runs.

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use knotrel_server::auth::{
    Action, Authentication, Authorizer, Forbidden, GatewayIdentity, Principal, RateLimit, Resource,
    RoleAuthorizer, TenantId,
};
use knotrel_server::{ServerConfig, ServerMode, router_with_config};
use serde_json::{Value, json};
use std::sync::Arc;
use tower::ServiceExt;

const SUBJECT: &str = "x-knotrel-auth-subject";
const TENANT: &str = "x-knotrel-auth-tenant";
const ROLES: &str = "x-knotrel-auth-roles";
const INSTANCE: &str = "x-knotrel-instance-id";

/// The roles of a complete feeder identity.
const FEEDER: &str = "feeder-control,feeder-data,import,read";

struct Reply {
    status: StatusCode,
    retry_after: Option<String>,
    body: String,
}

impl Reply {
    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap_or(Value::Null)
    }
    fn code(&self) -> String {
        self.json()["code"].as_str().unwrap_or_default().to_owned()
    }
}

async fn send_raw(
    app: &Router,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    content_type: Option<&str>,
    body: Vec<u8>,
) -> Reply {
    let mut request = Request::builder().method(method).uri(path);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    if let Some(content_type) = content_type {
        request = request.header("content-type", content_type);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::from(body)).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let retry_after = response
        .headers()
        .get("retry-after")
        .map(|value| value.to_str().unwrap().to_owned());
    let body = to_bytes(response.into_body(), 4 << 20).await.unwrap();
    Reply {
        status,
        retry_after,
        body: String::from_utf8_lossy(&body).into_owned(),
    }
}

async fn send(
    app: &Router,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<Value>,
) -> Reply {
    match body {
        Some(body) => {
            send_raw(
                app,
                method,
                path,
                headers,
                Some("application/json"),
                body.to_string().into_bytes(),
            )
            .await
        }
        None => send_raw(app, method, path, headers, None, Vec::new()).await,
    }
}

fn gateway() -> Authentication {
    Authentication::gateway_identity(GatewayIdentity::new())
}

fn limited(limit: &str, burst: u32) -> Router {
    let limit: RateLimit = limit.parse().unwrap();
    router_with_config(
        ServerConfig::default()
            .with_metrics_enabled(true)
            .with_authentication(
                gateway()
                    .with_rate_limit(limit.with_burst(burst).unwrap())
                    .unwrap(),
            ),
    )
}

fn who<'a>(subject: &'a str, tenant: Option<&'a str>, roles: &'a str) -> Vec<(&'a str, &'a str)> {
    let mut headers = vec![(SUBJECT, subject), (ROLES, roles)];
    if let Some(tenant) = tenant {
        headers.push((TENANT, tenant));
    }
    headers
}

// ---------------------------------------------------------------------------
// M8.4: rate limits
// ---------------------------------------------------------------------------

#[test]
fn a_rate_limit_requires_a_verified_identity() {
    let limit = RateLimit::per_second(10).unwrap();
    let error = Authentication::none().with_rate_limit(limit).unwrap_err();
    assert!(error.to_string().contains("verified identity"), "{error}");
    assert!(gateway().with_rate_limit(limit).is_ok());
}

#[tokio::test]
async fn throttled_requests_get_429_with_retry_after_before_the_body_is_read() {
    let app = limited("1/min", 2);
    let reader = who("app", Some("acme"), "read,mutate");
    for _ in 0..2 {
        assert_eq!(
            send(&app, "GET", "/v1/info", &reader, None).await.status,
            StatusCode::OK
        );
    }
    let refused = send(&app, "GET", "/v1/info", &reader, None).await;
    assert_eq!(refused.status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(refused.code(), "rate_limited");
    assert_eq!(refused.json()["message"], "request rate limit exceeded");
    // The next token is 60 s away.
    assert_eq!(refused.retry_after.as_deref(), Some("60"));
    // Refused before the body is read: a malformed or oversized body gets 429,
    // not 400 or 413, and a mutation is not applied.
    for body in [b"{not json".to_vec(), vec![b' '; 2 << 20]] {
        let reply = send_raw(
            &app,
            "POST",
            "/v1/operations",
            &reader,
            Some("application/json"),
            body,
        )
        .await;
        assert_eq!(reply.status, StatusCode::TOO_MANY_REQUESTS);
    }
    let link = json!({"op":"link","source":"1","target":"2"});
    assert_eq!(
        send(&app, "POST", "/v1/operations", &reader, Some(link))
            .await
            .status,
        StatusCode::TOO_MANY_REQUESTS
    );
    // A 401 costs no token and is answered as before.
    assert_eq!(
        send(&app, "GET", "/v1/info", &[], None).await.status,
        StatusCode::UNAUTHORIZED
    );
    // Unregistered paths are limited too.
    assert_eq!(
        send(&app, "GET", "/v1/nope", &reader, None).await.status,
        StatusCode::TOO_MANY_REQUESTS
    );
}

#[tokio::test]
async fn probes_metrics_and_feeder_routes_are_never_limited() {
    let app = limited("1/min", 1);
    let everything = who(
        "ops",
        None,
        "probe,metrics,read,feeder-control,feeder-data,import",
    );
    assert_eq!(
        send(&app, "GET", "/v1/info", &everything, None)
            .await
            .status,
        StatusCode::OK
    );
    assert_eq!(
        send(&app, "GET", "/v1/info", &everything, None)
            .await
            .status,
        StatusCode::TOO_MANY_REQUESTS
    );
    for _ in 0..5 {
        for path in ["/health", "/ready", "/metrics"] {
            assert_eq!(
                send(&app, "GET", path, &everything, None).await.status,
                StatusCode::OK,
                "{path}"
            );
        }
        for path in [
            "/v1/feeder/session",
            "/v1/feeder/heartbeat",
            "/v1/feeder/events",
            "/v1/feeder/barrier",
            "/v1/feeder/gap",
            "/v1/feeder/import",
        ] {
            // Standalone mode: the feeder routes answer their own 409.
            let reply = send(&app, "POST", path, &everything, Some(json!({}))).await;
            assert_ne!(reply.status, StatusCode::TOO_MANY_REQUESTS, "{path}");
        }
    }
}

#[tokio::test]
async fn budgets_are_isolated_between_identities_and_tenants() {
    let app = limited("1/min", 1);
    let acme_app = who("app", Some("acme"), "read");
    let globex_app = who("app", Some("globex"), "read");
    let tenantless_app = who("app", None, "read");
    let acme_other = who("other", Some("acme"), "read");
    assert_eq!(
        send(&app, "GET", "/v1/info", &acme_app, None).await.status,
        StatusCode::OK
    );
    assert_eq!(
        send(&app, "GET", "/v1/info", &acme_app, None).await.status,
        StatusCode::TOO_MANY_REQUESTS
    );
    // The same subject in another tenant or without a tenant, and another
    // subject of the same tenant, each have their own bucket.
    for headers in [&globex_app, &tenantless_app, &acme_other] {
        assert_eq!(
            send(&app, "GET", "/v1/info", headers, None).await.status,
            StatusCode::OK
        );
    }
}

#[tokio::test]
async fn a_full_identity_table_serves_tracked_identities_and_refuses_new_ones() {
    // Per minute, so no entry becomes reclaimable while the test runs.
    let app = limited("1/min", 2);
    // Tenant globex is tracked before tenant acme fills the table.
    let globex = who("svc", Some("globex"), "read");
    assert_eq!(
        send(&app, "GET", "/v1/info", &globex, None).await.status,
        StatusCode::OK
    );
    let subjects: Vec<String> = (1..RateLimit::MAX_TRACKED_IDENTITIES)
        .map(|i| format!("user-{i}"))
        .collect();
    for subject in &subjects {
        let reply = send(
            &app,
            "GET",
            "/v1/info",
            &who(subject, Some("acme"), "read"),
            None,
        )
        .await;
        assert_eq!(reply.status, StatusCode::OK, "{subject}");
    }
    // Saturated: a new identity, of any tenant, is refused with a retry time.
    for headers in [
        who("newcomer", Some("acme"), "read"),
        who("newcomer", Some("globex"), "read"),
    ] {
        let refused = send(&app, "GET", "/v1/info", &headers, None).await;
        assert_eq!(refused.status, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(refused.code(), "rate_limited");
        let retry: u64 = refused.retry_after.unwrap().parse().unwrap();
        assert!((1..=60).contains(&retry), "{retry}");
    }
    // Tracked identities keep their own budget: one token left each.
    for headers in [globex.clone(), who(&subjects[0], Some("acme"), "read")] {
        assert_eq!(
            send(&app, "GET", "/v1/info", &headers, None).await.status,
            StatusCode::OK
        );
        assert_eq!(
            send(&app, "GET", "/v1/info", &headers, None).await.status,
            StatusCode::TOO_MANY_REQUESTS
        );
    }
}

#[tokio::test]
async fn info_reports_the_rate_limit_only_when_configured() {
    let app = limited("30/min", 5);
    let info = send(&app, "GET", "/v1/info", &who("a", None, "read"), None)
        .await
        .json();
    assert_eq!(
        info["rate_limit"],
        json!({"requests": 30, "per": "minute", "burst": 5})
    );
    let plain = router_with_config(ServerConfig::default().with_authentication(gateway()));
    let info = send(&plain, "GET", "/v1/info", &who("a", None, "read"), None)
        .await
        .json();
    assert!(info.get("rate_limit").is_none(), "{info}");
}

// ---------------------------------------------------------------------------
// M8.4: resource bounds still apply to authenticated tenant principals
// ---------------------------------------------------------------------------

#[tokio::test]
async fn resource_bounds_hold_with_authentication_and_rate_limits_on() {
    let app = router_with_config(
        ServerConfig::default()
            .with_tenant_quotas(2, 64, 4)
            .unwrap()
            .with_authentication(
                gateway()
                    .with_rate_limit(RateLimit::per_minute(1_000).unwrap())
                    .unwrap(),
            ),
    );
    let writer = who("app", Some("acme"), "read,mutate,graph-admin");
    // Body limit before parsing.
    let oversized = send_raw(
        &app,
        "POST",
        "/v1/operations",
        &writer,
        Some("application/json"),
        vec![b' '; (1 << 20) + 1],
    )
    .await;
    assert_eq!(oversized.status, StatusCode::PAYLOAD_TOO_LARGE);
    // Batch ceiling.
    let operations: Vec<Value> = (0..1025)
        .map(|i| json!({"op":"add_node","node": i.to_string()}))
        .collect();
    let batch = send(
        &app,
        "POST",
        "/v1/batch",
        &writer,
        Some(json!({ "operations": operations })),
    )
    .await;
    assert_eq!(batch.code(), "invalid_batch_size");
    // Per-tenant graph quota, counted per tenant.
    for _ in 0..2 {
        assert_eq!(
            send(&app, "POST", "/v1/graphs", &writer, Some(json!({})))
                .await
                .status,
            StatusCode::CREATED
        );
    }
    let refused = send(&app, "POST", "/v1/graphs", &writer, Some(json!({}))).await;
    assert_eq!(refused.code(), "graph_quota_exceeded");
    let other = who("app", Some("globex"), "graph-admin");
    assert_eq!(
        send(&app, "POST", "/v1/graphs", &other, Some(json!({})))
            .await
            .status,
        StatusCode::CREATED
    );
}

// ---------------------------------------------------------------------------
// M8.5: feeder abuse in source-managed mode
// ---------------------------------------------------------------------------

/// A source-managed router whose default graph has a baseline imported by
/// feeder `feeder-a` (session `sess-a`, epoch 1), and its instance ID.
async fn bootstrapped(authentication: Authentication) -> (Router, String) {
    let app = router_with_config(
        ServerConfig::default()
            .with_mode(ServerMode::SourceManaged)
            .with_authentication(authentication),
    );
    let feeder = who("feeder-a", Some("acme"), FEEDER);
    let instance = send(&app, "GET", "/v1/info", &feeder, None).await.json()["instance_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let opened = open_session(&app, &instance, &feeder, "sess-a", 1).await;
    assert_eq!(opened.status, StatusCode::OK, "{}", opened.body);
    let imported = import(&app, &instance, &feeder, "sess-a", 1, None).await;
    assert_eq!(imported.status, StatusCode::CREATED, "{}", imported.body);
    (app, instance)
}

fn with_instance<'a>(headers: &[(&'a str, &'a str)], instance: &'a str) -> Vec<(&'a str, &'a str)> {
    let mut headers = headers.to_vec();
    headers.push((INSTANCE, instance));
    headers
}

async fn open_session(
    app: &Router,
    instance: &str,
    headers: &[(&str, &str)],
    session: &str,
    epoch: u64,
) -> Reply {
    send(
        app,
        "POST",
        "/v1/feeder/session",
        &with_instance(headers, instance),
        Some(json!({
            "instance_id": instance,
            "feeder_session_id": session,
            "feeder_epoch": epoch,
            "lease_duration_ms": 10_000,
        })),
    )
    .await
}

async fn heartbeat(
    app: &Router,
    instance: &str,
    headers: &[(&str, &str)],
    session: &str,
    epoch: u64,
) -> Reply {
    send(
        app,
        "POST",
        "/v1/feeder/heartbeat",
        &with_instance(headers, instance),
        Some(json!({
            "instance_id": instance,
            "feeder_session_id": session,
            "feeder_epoch": epoch,
        })),
    )
    .await
}

async fn import(
    app: &Router,
    instance: &str,
    headers: &[(&str, &str)],
    session: &str,
    epoch: u64,
    if_match: Option<&str>,
) -> Reply {
    let mut headers = with_instance(headers, instance);
    if let Some(tag) = if_match {
        headers.push(("if-match", tag));
    }
    send(
        app,
        "POST",
        "/v1/feeder/import",
        &headers,
        Some(json!({
            "mode": if if_match.is_some() { "replace" } else { "create_only" },
            "instance_id": instance,
            "graph_id": "default",
            "source_id": "pg-1",
            "source_epoch": "ep-1",
            "source_position": if if_match.is_some() { "pos-r" } else { "pos-0" },
            "feeder_session_id": session,
            "feeder_epoch": epoch,
            "nodes": ["1", "2", "3"],
            "edges": [{"source": "1", "target": "2"}],
        })),
    )
    .await
}

fn link_event(sequence: u64, source: &str, target: &str) -> Value {
    json!({
        "event_id": format!("e-{sequence}"),
        "delivery_sequence": sequence,
        "prev_delivery_sequence": sequence - 1,
        "source_position": format!("pos-{sequence}"),
        "prev_source_position": if sequence == 1 { "pos-0".to_owned() } else { format!("pos-{}", sequence - 1) },
        "op": "link",
        "source": source,
        "target": target,
    })
}

async fn events(
    app: &Router,
    instance: &str,
    headers: &[(&str, &str)],
    session: &str,
    epoch: u64,
    events: Vec<Value>,
) -> Reply {
    send(
        app,
        "POST",
        "/v1/feeder/events",
        &with_instance(headers, instance),
        Some(json!({
            "instance_id": instance,
            "graph_id": "default",
            "generation": 1,
            "feeder_session_id": session,
            "feeder_epoch": epoch,
            "source_id": "pg-1",
            "source_epoch": "ep-1",
            "events": events,
        })),
    )
    .await
}

async fn barrier(
    app: &Router,
    instance: &str,
    headers: &[(&str, &str)],
    session: &str,
    epoch: u64,
    sequence: u64,
) -> Reply {
    send(
        app,
        "POST",
        "/v1/feeder/barrier",
        &with_instance(headers, instance),
        Some(json!({
            "instance_id": instance,
            "graph_id": "default",
            "generation": 1,
            "feeder_session_id": session,
            "feeder_epoch": epoch,
            "barrier_delivery_sequence": sequence,
        })),
    )
    .await
}

async fn gap(
    app: &Router,
    instance: &str,
    headers: &[(&str, &str)],
    session: &str,
    epoch: u64,
) -> Reply {
    send(
        app,
        "POST",
        "/v1/feeder/gap",
        &with_instance(headers, instance),
        Some(json!({
            "instance_id": instance,
            "graph_id": "default",
            "generation": 1,
            "feeder_session_id": session,
            "feeder_epoch": epoch,
            "failed_delivery_sequence": 2,
            "reason": "lost",
        })),
    )
    .await
}

/// What a refused request must leave unchanged: the stats body, the version
/// headers and the readiness answer.
async fn state(app: &Router) -> (String, Vec<(String, String)>, StatusCode, String) {
    let reader = who("auditor", Some("acme"), "read,probe");
    let mut request = Request::builder().method("GET").uri("/v1/stats");
    for (name, value) in &reader {
        request = request.header(*name, *value);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let mut headers: Vec<(String, String)> = response
        .headers()
        .iter()
        .filter(|(name, _)| name.as_str().starts_with("x-knotrel-") || name.as_str() == "etag")
        .map(|(name, value)| (name.to_string(), value.to_str().unwrap().to_owned()))
        .collect();
    headers.sort();
    let stats = String::from_utf8(
        to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap()
            .to_vec(),
    )
    .unwrap();
    let ready = send(app, "GET", "/ready", &reader, None).await;
    (stats, headers, ready.status, ready.body)
}

#[tokio::test]
async fn unauthorized_replacement_is_refused_and_changes_nothing() {
    let (app, instance) = bootstrapped(gateway()).await;
    let before = state(&app).await;
    let tag = before
        .1
        .iter()
        .find(|(name, _)| name == "etag")
        .map(|(_, value)| value.clone());
    // Every role except `import`, including the session's own control role.
    let without_import = who(
        "feeder-a",
        Some("acme"),
        "probe,metrics,read,inspect,mutate,feeder-control,feeder-data,graph-admin,tenant-admin",
    );
    for if_match in [None, tag.as_deref(), Some("*")] {
        let refused = import(&app, &instance, &without_import, "sess-a", 1, if_match).await;
        assert_eq!(refused.status, StatusCode::FORBIDDEN, "{if_match:?}");
        assert_eq!(refused.code(), "forbidden");
    }
    assert_eq!(state(&app).await, before);
    // The holder with `import` may still replace: the refusals took nothing.
    let holder = who("feeder-a", Some("acme"), FEEDER);
    let replaced = import(&app, &instance, &holder, "sess-a", 1, Some("*")).await;
    assert_ne!(replaced.status, StatusCode::FORBIDDEN, "{}", replaced.body);
}

#[tokio::test]
async fn unauthorized_progress_claims_are_refused_and_change_nothing() {
    let (app, instance) = bootstrapped(gateway()).await;
    let before = state(&app).await;
    let control_only = who("feeder-a", Some("acme"), "feeder-control,read");
    let data_only = who("feeder-a", Some("acme"), "feeder-data,import,read");
    let reader = who("feeder-a", Some("acme"), "read,mutate,inspect");
    // Events need `feeder-data`.
    for headers in [&control_only, &reader] {
        let reply = events(
            &app,
            &instance,
            headers,
            "sess-a",
            1,
            vec![link_event(1, "2", "3")],
        )
        .await;
        assert_eq!(reply.status, StatusCode::FORBIDDEN);
    }
    // Barrier, gap, heartbeat and session takeover need `feeder-control`.
    for headers in [&data_only, &reader] {
        assert_eq!(
            barrier(&app, &instance, headers, "sess-a", 1, 0)
                .await
                .status,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            gap(&app, &instance, headers, "sess-a", 1).await.status,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            heartbeat(&app, &instance, headers, "sess-a", 1)
                .await
                .status,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            open_session(&app, &instance, headers, "sess-x", 9)
                .await
                .status,
            StatusCode::FORBIDDEN
        );
    }
    assert_eq!(state(&app).await, before);
    // The session is still the holder's: its next event is sequence 1.
    let holder = who("feeder-a", Some("acme"), FEEDER);
    let applied = events(
        &app,
        &instance,
        &holder,
        "sess-a",
        1,
        vec![link_event(1, "2", "3")],
    )
    .await;
    assert_eq!(applied.status, StatusCode::OK, "{}", applied.body);
}

#[tokio::test]
async fn feeder_failover_across_identities_fences_the_old_session() {
    let (app, instance) = bootstrapped(gateway()).await;
    let feeder_a = who("feeder-a", Some("acme"), FEEDER);
    let feeder_b = who("feeder-b", Some("acme"), FEEDER);
    // A legitimate takeover by another identity with the same roles.
    let opened = open_session(&app, &instance, &feeder_b, "sess-b", 2).await;
    assert_eq!(opened.status, StatusCode::OK, "{}", opened.body);
    let applied = events(
        &app,
        &instance,
        &feeder_b,
        "sess-b",
        2,
        vec![link_event(1, "2", "3")],
    )
    .await;
    assert_eq!(applied.status, StatusCode::OK, "{}", applied.body);
    let after_takeover = state(&app).await;
    // The old session is fenced on every route, whoever presents it.
    for headers in [&feeder_a, &feeder_b] {
        for reply in [
            heartbeat(&app, &instance, headers, "sess-a", 1).await,
            events(
                &app,
                &instance,
                headers,
                "sess-a",
                1,
                vec![link_event(2, "1", "3")],
            )
            .await,
            barrier(&app, &instance, headers, "sess-a", 1, 1).await,
            gap(&app, &instance, headers, "sess-a", 1).await,
            import(&app, &instance, headers, "sess-a", 1, Some("*")).await,
        ] {
            assert_eq!(reply.status, StatusCode::CONFLICT, "{}", reply.body);
            assert_eq!(reply.code(), "fenced_feeder_session", "{}", reply.body);
        }
    }
    assert_eq!(state(&app).await, after_takeover);
    // Owning the session grants no role: a successor with only
    // `feeder-control` may take over, but not send data or replace.
    let control_only = who("feeder-c", Some("acme"), "feeder-control,read");
    assert_eq!(
        open_session(&app, &instance, &control_only, "sess-c", 3)
            .await
            .status,
        StatusCode::OK
    );
    assert_eq!(
        events(
            &app,
            &instance,
            &control_only,
            "sess-c",
            3,
            vec![link_event(2, "1", "3")]
        )
        .await
        .status,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        import(&app, &instance, &control_only, "sess-c", 3, Some("*"))
            .await
            .status,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        barrier(&app, &instance, &control_only, "sess-c", 3, 1)
            .await
            .status,
        StatusCode::OK
    );
}

/// Treats the default graph as owned by tenant `acme`, as a per-graph feeder
/// route will (#155): the authorizer sees the graph's tenant on every action.
struct AcmeOwnsDefault;

impl Authorizer for AcmeOwnsDefault {
    fn authorize(
        &self,
        principal: &Principal,
        action: Action,
        resource: &Resource,
    ) -> Result<(), Forbidden> {
        let owned = match resource {
            Resource::Graph { id, .. } => {
                Resource::graph(id.clone(), Some(TenantId::new("acme").unwrap()))
            }
            other => other.clone(),
        };
        RoleAuthorizer.authorize(principal, action, &owned)
    }
}

#[tokio::test]
async fn a_successor_must_be_authorized_for_the_graphs_tenant() {
    let (app, instance) = bootstrapped(Authentication::custom(
        Arc::new(GatewayIdentity::new()),
        Arc::new(AcmeOwnsDefault),
    ))
    .await;
    let before = state(&app).await;
    // Same roles, other tenant or no tenant: no takeover, no data.
    for headers in [
        who("feeder-x", Some("globex"), FEEDER),
        who("feeder-x", None, FEEDER),
    ] {
        assert_eq!(
            open_session(&app, &instance, &headers, "sess-x", 5)
                .await
                .status,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            events(
                &app,
                &instance,
                &headers,
                "sess-a",
                1,
                vec![link_event(1, "2", "3")]
            )
            .await
            .status,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            import(&app, &instance, &headers, "sess-a", 1, Some("*"))
                .await
                .status,
            StatusCode::FORBIDDEN
        );
    }
    assert_eq!(state(&app).await, before);
    // A successor of the owning tenant may take over.
    let successor = who("feeder-b", Some("acme"), FEEDER);
    assert_eq!(
        open_session(&app, &instance, &successor, "sess-b", 2)
            .await
            .status,
        StatusCode::OK
    );
    assert_eq!(
        heartbeat(
            &app,
            &instance,
            &who("feeder-a", Some("acme"), FEEDER),
            "sess-a",
            1
        )
        .await
        .code(),
        "fenced_feeder_session"
    );
}

// ---------------------------------------------------------------------------
// M8.5: malformed inputs
// ---------------------------------------------------------------------------

/// SplitMix64 (Steele, Lea and Flood, "Fast splittable pseudorandom number
/// generators", OOPSLA 2014): a fixed seed makes the corpus reproducible.
struct SplitMix(u64);

impl SplitMix {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, bound: usize) -> usize {
        usize::try_from(self.next() % u64::try_from(bound).unwrap()).unwrap()
    }
}

/// A mutation of a valid JSON object body that is never valid JSON: a strict
/// prefix (the closing brace is last), a byte that is not UTF-8, or a control
/// character that JSON allows neither inside nor outside strings.
fn corrupt(valid: &[u8], random: &mut SplitMix) -> Vec<u8> {
    let mut body = valid.to_vec();
    match random.below(3) {
        0 => body.truncate(random.below(body.len())),
        1 => body.insert(random.below(body.len() + 1), 0xFF),
        _ => {
            const CONTROL: [u8; 6] = [0x00, 0x01, 0x07, 0x0B, 0x0C, 0x1F];
            body.insert(random.below(body.len() + 1), CONTROL[random.below(6)]);
        }
    }
    body
}

#[tokio::test]
async fn malformed_inputs_are_refused_without_effect_on_every_route() {
    let (app, instance) = bootstrapped(gateway()).await;
    let all = who(
        "fuzzer",
        Some("acme"),
        "probe,metrics,read,inspect,mutate,feeder-control,feeder-data,import,graph-admin",
    );
    let headers = with_instance(&all, &instance);
    let valid: Vec<(&str, Value)> = vec![
        (
            "/v1/operations",
            json!({"op":"connected","source":"1","target":"2"}),
        ),
        (
            "/v1/batch",
            json!({"operations":[{"op":"connected","source":"1","target":"2"}]}),
        ),
        (
            "/v1/feeder/session",
            json!({"instance_id": instance, "feeder_session_id":"sess-a","feeder_epoch":1,"lease_duration_ms":10000}),
        ),
        (
            "/v1/feeder/heartbeat",
            json!({"instance_id": instance, "feeder_session_id":"sess-a","feeder_epoch":1}),
        ),
        (
            "/v1/feeder/events",
            json!({"instance_id": instance,"graph_id":"default","generation":1,"feeder_session_id":"sess-a","feeder_epoch":1,"source_id":"pg-1","source_epoch":"ep-1","events":[link_event(1, "2", "3")]}),
        ),
        (
            "/v1/feeder/barrier",
            json!({"instance_id": instance,"graph_id":"default","generation":1,"feeder_session_id":"sess-a","feeder_epoch":1,"barrier_delivery_sequence":0}),
        ),
        (
            "/v1/feeder/gap",
            json!({"instance_id": instance,"graph_id":"default","generation":1,"feeder_session_id":"sess-a","feeder_epoch":1,"failed_delivery_sequence":2,"reason":"x"}),
        ),
        (
            "/v1/feeder/import",
            json!({"mode":"replace","instance_id": instance,"graph_id":"default","source_id":"pg-1","source_epoch":"ep-1","source_position":"pos-9","feeder_session_id":"sess-a","feeder_epoch":1,"nodes":["7"],"edges":[]}),
        ),
        ("/v1/graphs", json!({})),
    ];
    let before = state(&app).await;
    let mut random = SplitMix(0x0185_0185_0185_0185);
    let mut cases = 0;
    let check = |reply: &Reply, what: &str| {
        assert!(
            reply.status.is_client_error()
                && reply.status != StatusCode::UNAUTHORIZED
                && reply.status != StatusCode::FORBIDDEN,
            "{what}: {} {}",
            reply.status,
            reply.body
        );
        // Every refusal uses the documented error envelope.
        let body: Value = serde_json::from_str(&reply.body).unwrap_or(Value::Null);
        assert_eq!(body["result"], "error", "{what}: {}", reply.body);
    };
    for (path, body) in &valid {
        let bytes = body.to_string().into_bytes();
        for _ in 0..220 {
            let mutated = corrupt(&bytes, &mut random);
            let shown = format!("{path} {:?}", String::from_utf8_lossy(&mutated));
            let reply = send_raw(
                &app,
                "POST",
                path,
                &headers,
                Some("application/json"),
                mutated,
            )
            .await;
            check(&reply, &shown);
            cases += 1;
        }
        // Structural attacks: wrong media type, deep nesting, huge numbers,
        // wrong types and unknown members.
        let structural: Vec<(Option<&str>, Vec<u8>)> = vec![
            (Some("text/plain"), bytes.clone()),
            (None, bytes.clone()),
            (
                Some("application/json"),
                format!("{}{}", "[".repeat(100_000), "]".repeat(100_000)).into_bytes(),
            ),
            (
                Some("application/json"),
                br#"{"op":"connected","source":1e400,"target":99999999999999999999999999}"#
                    .to_vec(),
            ),
            (Some("application/json"), br#"[]"#.to_vec()),
            (Some("application/json"), br#"null"#.to_vec()),
            (
                Some("application/json"),
                br#"{"feeder_epoch":"one","instance_id":7}"#.to_vec(),
            ),
            (Some("application/json"), b"".to_vec()),
        ];
        for (content_type, payload) in structural {
            let shown = format!(
                "{path} {content_type:?} {:?}",
                String::from_utf8_lossy(&payload)
            );
            let reply = send_raw(&app, "POST", path, &headers, content_type, payload).await;
            check(&reply, &shown);
            cases += 1;
        }
    }
    // Malformed paths and query parameters on the read routes.
    for path in [
        "/v1/nodes/%FF",
        "/v1/nodes/-1",
        "/v1/nodes/18446744073709551616/edges",
        "/v1/graphs/not-a-uuid",
        "/v1/graphs?after=%00",
        "/v1/graphs?tenant=GLOBEX",
    ] {
        let reply = send_raw(&app, "GET", path, &headers, None, Vec::new()).await;
        assert!(
            reply.status.is_client_error() && reply.status != StatusCode::UNAUTHORIZED,
            "{path}: {} {}",
            reply.status,
            reply.body
        );
        cases += 1;
    }
    assert!(cases > 2_000, "{cases}");
    // Nothing was applied and the server is as ready as before.
    assert_eq!(state(&app).await, before);
}

/// `POST /v1/graphs` takes only a JSON object (#267): every member is
/// optional, so an array, `null` or a scalar must not create a graph with the
/// defaults. Each answers 422 `invalid_request` and the tenant's graph list is
/// unchanged; `{}` still creates a graph.
#[tokio::test]
async fn a_graph_create_body_that_is_not_an_object_creates_nothing() {
    let app = router_with_config(ServerConfig::default().with_authentication(gateway()));
    let admin = who("admin", Some("acme"), "graph-admin,read");
    async fn list(app: &Router, admin: &[(&str, &str)]) -> Value {
        let reply = send(app, "GET", "/v1/graphs", admin, None).await;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
        reply.json()
    }
    let seeded = send(&app, "POST", "/v1/graphs", &admin, Some(json!({}))).await;
    assert_eq!(seeded.status, StatusCode::CREATED, "{}", seeded.body);
    let before = list(&app, &admin).await;
    for payload in [
        "[]",
        "[null]",
        r#"["billing"]"#,
        r#"[{"name":"billing"}]"#,
        "null",
        r#""billing""#,
        "1",
        "true",
    ] {
        let reply = send_raw(
            &app,
            "POST",
            "/v1/graphs",
            &admin,
            Some("application/json"),
            payload.as_bytes().to_vec(),
        )
        .await;
        assert_eq!(
            reply.status,
            StatusCode::UNPROCESSABLE_ENTITY,
            "{payload}: {}",
            reply.body
        );
        assert_eq!(reply.json()["result"], "error", "{payload}: {}", reply.body);
        assert_eq!(reply.code(), "invalid_request", "{payload}: {}", reply.body);
        assert_eq!(list(&app, &admin).await, before, "{payload}");
    }
    let created = send(&app, "POST", "/v1/graphs", &admin, Some(json!({}))).await;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.body);
}

// ---------------------------------------------------------------------------
// M8.5: cross-graph and cross-tenant access on the per-graph routes (#155)
// ---------------------------------------------------------------------------

/// Every role except `tenant-admin`.
const ALL_ROLES: &str =
    "probe,metrics,read,inspect,mutate,feeder-control,feeder-data,import,graph-admin";
/// A graph ID that never exists.
const NEVER: &str = "g_00000000-0000-4000-8000-000000000000";

async fn instance_of(app: &Router) -> String {
    let reader = who("reader", Some("acme"), "read");
    let mut request = Request::builder().method("GET").uri("/v1/stats");
    for (name, value) in &reader {
        request = request.header(*name, *value);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    response.headers()[INSTANCE].to_str().unwrap().to_owned()
}

async fn create_graph(app: &Router, mode: &str) -> String {
    let admin = who("admin", Some("acme"), "graph-admin");
    let created = send(
        app,
        "POST",
        "/v1/graphs",
        &admin,
        Some(json!({"mode": mode})),
    )
    .await;
    assert_eq!(created.status, StatusCode::CREATED, "{}", created.body);
    created.json()["id"].as_str().unwrap().to_owned()
}

/// A valid request to a per-graph feeder route of `graph`, by session
/// `session` at `epoch`: `(route, body)`.
fn feeder_request(
    route: &'static str,
    instance: &str,
    graph: &str,
    session: &str,
    epoch: u64,
) -> (&'static str, Value) {
    let progress = json!({
        "instance_id": instance, "graph_id": graph, "generation": 1,
        "feeder_session_id": session, "feeder_epoch": epoch,
    });
    let mut body = match route {
        "session" => json!({"instance_id": instance, "feeder_session_id": session,
                            "feeder_epoch": epoch, "lease_duration_ms": 30_000}),
        "heartbeat" => json!({"instance_id": instance, "feeder_session_id": session,
                              "feeder_epoch": epoch}),
        "import" => json!({"instance_id": instance, "graph_id": graph, "mode": "create_only",
                           "feeder_session_id": session, "feeder_epoch": epoch,
                           "source_id": "pg-1", "source_epoch": "ep-1", "source_position": "pos-0",
                           "nodes": ["1", "2", "3"], "edges": [{"source": "1", "target": "2"}]}),
        _ => progress,
    };
    let extra = match route {
        "events" => json!({"source_id": "pg-1", "source_epoch": "ep-1",
                           "events": [link_event(1, "2", "3")]}),
        "barrier" => json!({"barrier_delivery_sequence": 1, "barrier_source_position": "pos-1"}),
        "gap" => json!({"failed_delivery_sequence": 2, "reason": "lost"}),
        _ => json!({}),
    };
    for (name, value) in extra.as_object().unwrap() {
        body[name] = value.clone();
    }
    (route, body)
}

const FEEDER_ROUTES: [&str; 6] = ["session", "heartbeat", "import", "events", "barrier", "gap"];

/// Every per-graph route of `graph` with a valid request: `(method, path,
/// body)`. Feeder requests carry `session` at `epoch`.
fn per_graph_requests(
    instance: &str,
    graph: &str,
    session: &str,
    epoch: u64,
) -> Vec<(&'static str, String, Option<Value>)> {
    let base = format!("/v1/graphs/{graph}");
    let mut requests = vec![
        (
            "POST",
            format!("{base}/operations"),
            Some(json!({"op": "link", "source": "5", "target": "6"})),
        ),
        (
            "POST",
            format!("{base}/batch"),
            Some(json!({"operations": [{"op": "link", "source": "7", "target": "8"}]})),
        ),
        ("GET", format!("{base}/stats"), None),
        ("GET", format!("{base}/nodes"), None),
        ("GET", format!("{base}/nodes/1"), None),
        ("GET", format!("{base}/nodes/1/edges"), None),
        ("GET", format!("{base}/edges"), None),
    ];
    for route in FEEDER_ROUTES {
        let (route, body) = feeder_request(route, instance, graph, session, epoch);
        requests.push(("POST", format!("{base}/feeder/{route}"), Some(body)));
    }
    requests
}

/// What a refused request must leave unchanged on `graph`: its stats body
/// and version headers, read by its owning tenant.
async fn graph_state(app: &Router, graph: &str) -> (String, Option<String>) {
    let reader = who("auditor", Some("acme"), "read");
    let path = format!("/v1/graphs/{graph}/stats");
    let mut request = Request::builder().method("GET").uri(&path);
    for (name, value) in &reader {
        request = request.header(*name, *value);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK, "{path}");
    let tag = response
        .headers()
        .get("etag")
        .map(|value| value.to_str().unwrap().to_owned());
    let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (String::from_utf8_lossy(&body).into_owned(), tag)
}

async fn feed(
    app: &Router,
    headers: &[(&str, &str)],
    instance: &str,
    graph: &str,
    route: &'static str,
    session: &str,
    epoch: u64,
) -> Reply {
    let (route, body) = feeder_request(route, instance, graph, session, epoch);
    send(
        app,
        "POST",
        &format!("/v1/graphs/{graph}/feeder/{route}"),
        &with_instance(headers, instance),
        Some(body),
    )
    .await
}

#[tokio::test]
async fn another_tenant_on_every_per_graph_route_sees_an_unknown_graph() {
    let app = router_with_config(
        ServerConfig::default()
            .with_inspection(true)
            .with_authentication(gateway()),
    );
    let instance = instance_of(&app).await;
    let direct = create_graph(&app, "standalone").await;
    let fed = create_graph(&app, "source_managed").await;
    // The owner writes one graph and feeds the other.
    let owner = who("owner", Some("acme"), ALL_ROLES);
    let applied = send(
        &app,
        "POST",
        &format!("/v1/graphs/{direct}/operations"),
        &owner,
        Some(json!({"op": "link", "source": "1", "target": "2"})),
    )
    .await;
    assert_eq!(applied.status, StatusCode::OK, "{}", applied.body);
    for route in ["session", "import"] {
        let reply = feed(&app, &owner, &instance, &fed, route, "sess-a", 1).await;
        assert!(reply.status.is_success(), "{route}: {}", reply.body);
    }
    let before = (
        graph_state(&app, &direct).await,
        graph_state(&app, &fed).await,
    );

    // A principal of another tenant with every role except `tenant-admin`,
    // replaying the owner's session or claiming a newer epoch.
    let intruder = with_instance(&who("intruder", Some("globex"), ALL_ROLES), &instance);
    let mut checked = 0;
    for graph in [direct.as_str(), fed.as_str()] {
        for epoch in [1, 2] {
            let known = per_graph_requests(&instance, graph, "sess-a", epoch);
            let unknown = per_graph_requests(&instance, NEVER, "sess-a", epoch);
            for ((method, path, body), (_, never_path, never_body)) in
                known.into_iter().zip(unknown)
            {
                let reply = send(&app, method, &path, &intruder, body.clone()).await;
                let never = send(&app, method, &never_path, &intruder, never_body).await;
                assert_eq!(
                    reply.status,
                    StatusCode::NOT_FOUND,
                    "{method} {path}: {}",
                    reply.body
                );
                assert_eq!(reply.code(), "graph_not_found", "{method} {path}");
                // The same answer as a graph that never existed.
                assert_eq!(reply.body, never.body, "{method} {path}");
                // Naming the owner's tenant needs `tenant-admin`.
                let selected = format!("{path}?tenant=acme");
                let reply = send(&app, method, &selected, &intruder, body).await;
                assert_eq!(reply.status, StatusCode::FORBIDDEN, "{method} {selected}");
                checked += 1;
            }
        }
    }
    assert_eq!(checked, 2 * 2 * 13);
    assert_eq!(
        (
            graph_state(&app, &direct).await,
            graph_state(&app, &fed).await
        ),
        before
    );
    // The owner's session was neither fenced nor taken over.
    let heartbeat = feed(&app, &owner, &instance, &fed, "heartbeat", "sess-a", 1).await;
    assert_eq!(heartbeat.status, StatusCode::OK, "{}", heartbeat.body);
    let events = feed(&app, &owner, &instance, &fed, "events", "sess-a", 1).await;
    assert_eq!(events.status, StatusCode::OK, "{}", events.body);
}

#[tokio::test]
async fn a_feeder_session_is_bound_to_its_graph() {
    let app = router_with_config(ServerConfig::default().with_authentication(gateway()));
    let instance = instance_of(&app).await;
    let first = create_graph(&app, "source_managed").await;
    let second = create_graph(&app, "source_managed").await;
    let feeder = who("feeder-a", Some("acme"), FEEDER);
    for route in ["session", "import"] {
        let reply = feed(&app, &feeder, &instance, &first, route, "sess-a", 1).await;
        assert!(reply.status.is_success(), "{route}: {}", reply.body);
    }
    let before = graph_state(&app, &second).await;

    // The first graph's session is unknown on the second graph.
    for route in ["heartbeat", "import", "events", "barrier", "gap"] {
        let reply = feed(&app, &feeder, &instance, &second, route, "sess-a", 1).await;
        assert!(
            reply.status.is_client_error(),
            "{route}: {} {}",
            reply.status,
            reply.body
        );
    }
    assert_eq!(graph_state(&app, &second).await, before);

    // Sessions are per graph: opening, then taking over, the same session ID
    // on the second graph does not fence the first graph's session.
    for epoch in [1, 5] {
        let reply = feed(
            &app, &feeder, &instance, &second, "session", "sess-a", epoch,
        )
        .await;
        assert_eq!(reply.status, StatusCode::OK, "{epoch}: {}", reply.body);
    }
    let heartbeat = feed(&app, &feeder, &instance, &first, "heartbeat", "sess-a", 1).await;
    assert_eq!(heartbeat.status, StatusCode::OK, "{}", heartbeat.body);
    let events = feed(&app, &feeder, &instance, &first, "events", "sess-a", 1).await;
    assert_eq!(events.status, StatusCode::OK, "{}", events.body);
    // ...and the second graph's older epoch stays fenced there.
    let stale = feed(&app, &feeder, &instance, &second, "heartbeat", "sess-a", 1).await;
    assert_eq!(stale.status, StatusCode::CONFLICT, "{}", stale.body);
}

#[tokio::test]
async fn one_budget_covers_every_graph_and_per_graph_feeder_routes_are_exempt() {
    let app = limited("3/min", 3);
    let instance = instance_of(&app).await;
    let first = create_graph(&app, "standalone").await;
    let second = create_graph(&app, "standalone").await;
    let fed = create_graph(&app, "source_managed").await;
    let client = who("client", Some("acme"), "read,mutate");
    let link = || Some(json!({"op": "link", "source": "1", "target": "2"}));
    for (method, path, body) in [
        ("POST", format!("/v1/graphs/{first}/operations"), link()),
        ("POST", format!("/v1/graphs/{second}/operations"), link()),
        ("GET", format!("/v1/graphs/{first}/stats"), None),
    ] {
        let reply = send(&app, method, &path, &client, body).await;
        assert!(reply.status.is_success(), "{path}: {}", reply.body);
    }
    // Spreading requests over graphs does not multiply the budget.
    let refused = send(
        &app,
        "GET",
        &format!("/v1/graphs/{second}/stats"),
        &client,
        None,
    )
    .await;
    assert_eq!(refused.status, StatusCode::TOO_MANY_REQUESTS);
    assert!(refused.retry_after.is_some());
    // The same identity's feeder traffic is fenced by its session instead.
    let feeder = who("client", Some("acme"), FEEDER);
    assert_eq!(
        feed(&app, &feeder, &instance, &fed, "session", "sess-a", 1)
            .await
            .status,
        StatusCode::OK
    );
    for _ in 0..5 {
        let reply = feed(&app, &feeder, &instance, &fed, "heartbeat", "sess-a", 1).await;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    }
}

#[tokio::test]
async fn malformed_inputs_on_the_per_graph_routes_change_nothing() {
    let app = router_with_config(ServerConfig::default().with_authentication(gateway()));
    let instance = instance_of(&app).await;
    let direct = create_graph(&app, "standalone").await;
    let fed = create_graph(&app, "source_managed").await;
    let all = with_instance(&who("fuzzer", Some("acme"), ALL_ROLES), &instance);
    let opened = feed(&app, &all, &instance, &fed, "session", "sess-a", 1).await;
    assert_eq!(opened.status, StatusCode::OK, "{}", opened.body);
    let before = (
        graph_state(&app, &direct).await,
        graph_state(&app, &fed).await,
    );
    let mut random = SplitMix(0x0185_0002_0185_0002);
    let mut cases = 0;
    for (graph, routes) in [
        (direct.as_str(), &["operations", "batch"][..]),
        (fed.as_str(), &FEEDER_ROUTES[..]),
    ] {
        let requests = per_graph_requests(&instance, graph, "sess-a", 1);
        for (_, path, body) in requests.into_iter().filter(|(method, path, _)| {
            *method == "POST" && routes.iter().any(|r| path.ends_with(r))
        }) {
            let bytes = body.unwrap().to_string().into_bytes();
            for _ in 0..120 {
                let mutated = corrupt(&bytes, &mut random);
                let reply = send_raw(
                    &app,
                    "POST",
                    &path,
                    &all,
                    Some("application/json"),
                    mutated.clone(),
                )
                .await;
                let shown = format!("{path} {:?}", String::from_utf8_lossy(&mutated));
                assert!(
                    reply.status.is_client_error()
                        && reply.status != StatusCode::UNAUTHORIZED
                        && reply.status != StatusCode::FORBIDDEN,
                    "{shown}: {} {}",
                    reply.status,
                    reply.body
                );
                assert_eq!(reply.json()["result"], "error", "{shown}: {}", reply.body);
                cases += 1;
            }
        }
    }
    // Malformed graph IDs in the path.
    for id in [
        "%FF",
        "g_not-a-uuid",
        "..",
        "G_00000000-0000-4000-8000-000000000000",
    ] {
        for (method, path, body) in per_graph_requests(&instance, id, "sess-a", 1) {
            let reply = send(&app, method, &path, &all, body).await;
            assert!(
                reply.status.is_client_error() && reply.status != StatusCode::FORBIDDEN,
                "{method} {path}: {} {}",
                reply.status,
                reply.body
            );
            cases += 1;
        }
    }
    assert!(cases > 900, "{cases}");
    // Nothing was applied to either graph.
    assert_eq!(
        (
            graph_state(&app, &direct).await,
            graph_state(&app, &fed).await
        ),
        before
    );
}
