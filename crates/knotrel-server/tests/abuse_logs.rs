//! Audit output and sanitization of payloads and credentials (issue #185,
//! M8.4).
//!
//! One process-wide JSON subscriber captures every line, so this file holds a
//! single test.

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use knotrel_server::auth::{AuditLevel, Authentication, GatewayIdentity, RateLimit};
use knotrel_server::{ServerConfig, router_with_config};
use serde_json::{Value, json};
use std::io::Write;
use std::sync::{Arc, Mutex};
use tower::ServiceExt;

const SUBJECT: &str = "x-knotrel-auth-subject";
const TENANT: &str = "x-knotrel-auth-tenant";
const ROLES: &str = "x-knotrel-auth-roles";

#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<u8>>>);

impl Write for Capture {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Capture {
    fn take(&self) -> String {
        String::from_utf8(std::mem::take(&mut *self.0.lock().unwrap())).unwrap()
    }
}

fn audited(level: AuditLevel, limit: Option<RateLimit>) -> Router {
    let mut authentication = Authentication::gateway_identity(GatewayIdentity::new())
        .with_audit(level)
        .unwrap();
    if let Some(limit) = limit {
        authentication = authentication.with_rate_limit(limit).unwrap();
    }
    router_with_config(
        ServerConfig::default()
            .with_inspection(true)
            .with_metrics_enabled(true)
            .with_authentication(authentication),
    )
}

async fn send(
    app: &Router,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<String>,
) -> (StatusCode, String) {
    let mut request = Request::builder().method(method).uri(path);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let request = match body {
        Some(body) => request
            .header("content-type", "application/json")
            .body(Body::from(body)),
        None => request.body(Body::empty()),
    }
    .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (status, String::from_utf8_lossy(&body).into_owned())
}

/// The `fields` of every audit event in `logs`.
fn audit_events(logs: &str) -> Vec<Value> {
    logs.lines()
        .filter_map(|line| serde_json::from_str::<Value>(line).ok())
        .filter(|line| line["target"] == "knotrel::audit")
        .map(|line| line["fields"].clone())
        .collect()
}

#[tokio::test]
async fn audit_events_record_verified_actors_and_never_leak_secrets() {
    let capture = Capture::default();
    let writer = capture.clone();
    tracing_subscriber::fmt()
        .json()
        .with_current_span(true)
        .with_env_filter("trace")
        .with_writer(move || writer.clone())
        .init();

    // -- Level `changes` -----------------------------------------------------
    let app = audited(
        AuditLevel::Changes,
        Some(RateLimit::per_minute(3).unwrap().with_burst(3).unwrap()),
    );
    let link = json!({"op":"link","source":"1","target":"2"}).to_string();
    let writer = [
        (SUBJECT, "app-writer"),
        (TENANT, "acme"),
        (ROLES, "read,mutate,probe"),
    ];
    let reader = [
        (SUBJECT, "app-reader"),
        (TENANT, "acme"),
        (ROLES, "read,probe"),
    ];

    // 1. A verified mutation is recorded with its actor, action and graph.
    let (status, _) = send(&app, "POST", "/v1/operations", &writer, Some(link.clone())).await;
    assert_eq!(status, StatusCode::OK);
    // 2. A read and a probe are not recorded at this level.
    send(&app, "GET", "/v1/info", &writer, None).await;
    send(&app, "GET", "/health", &reader, None).await;
    // 3. A refused mutation attempt is recorded.
    let (status, _) = send(&app, "POST", "/v1/operations", &reader, Some(link.clone())).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    // 4. A refused import (no `import` role) is recorded.
    let (status, _) = send(
        &app,
        "POST",
        "/v1/feeder/import",
        &reader,
        Some("{}".into()),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    // 5. A 401 is recorded without attributing it to the claimed subject.
    let claimed = [(SUBJECT, "claimed-subject-7f3e"), (ROLES, "not-a-role")];
    let (status, _) = send(&app, "POST", "/v1/operations", &claimed, Some(link.clone())).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    // 6. A throttled request is recorded with its actor (the writer has used
    // two of its three tokens).
    send(&app, "GET", "/v1/stats", &writer, None).await;
    let (status, _) = send(&app, "GET", "/v1/stats", &writer, None).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);

    let logs = capture.take();
    let events = audit_events(&logs);
    assert_eq!(events.len(), 5, "{events:#?}");
    let mutation = &events[0];
    assert_eq!(mutation["identity"], "verified");
    assert_eq!(mutation["outcome"], "allowed");
    assert_eq!(mutation["status"], 200);
    assert_eq!(mutation["method"], "POST");
    assert_eq!(mutation["route"], "/v1/operations");
    assert_eq!(mutation["action"], "mutate");
    assert_eq!(mutation["graph"], "default");
    assert_eq!(mutation["actor"], "app-writer");
    assert_eq!(mutation["actor_tenant"], "acme");
    assert!(mutation["request_id"].as_u64().is_some(), "{mutation}");
    assert!(mutation["latency_us"].as_u64().is_some(), "{mutation}");
    assert!(mutation.get("reason").is_none());

    let refused = &events[1];
    assert_eq!(refused["outcome"], "forbidden");
    assert_eq!(refused["status"], 403);
    assert_eq!(refused["action"], "mutate");
    assert_eq!(refused["actor"], "app-reader");
    assert_eq!(refused["reason"], "missing_role");

    let import = &events[2];
    assert_eq!(import["outcome"], "forbidden");
    assert_eq!(import["action"], "import");
    assert_eq!(import["route"], "/v1/feeder/import");
    assert_eq!(import["actor"], "app-reader");

    let anonymous = &events[3];
    assert_eq!(anonymous["identity"], "unauthenticated");
    assert_eq!(anonymous["outcome"], "unauthenticated");
    assert_eq!(anonymous["status"], 401);
    assert_eq!(anonymous["reason"], "unknown_role");
    for absent in ["actor", "actor_tenant", "action", "graph"] {
        assert!(anonymous.get(absent).is_none(), "{absent}: {anonymous}");
    }
    assert!(!logs.contains("claimed-subject-7f3e"), "{logs}");

    let throttled = &events[4];
    assert_eq!(throttled["outcome"], "rate_limited");
    assert_eq!(throttled["status"], 429);
    assert_eq!(throttled["action"], "read");
    assert_eq!(throttled["actor"], "app-writer");
    assert_eq!(throttled["reason"], "rate_limited");

    // -- Level `all` ---------------------------------------------------------
    let app = audited(AuditLevel::All, None);
    send(&app, "GET", "/v1/info", &reader, None).await;
    send(&app, "GET", "/health", &reader, None).await;
    // A graph route records the graph and tenant it resolved.
    let (status, _) = send(&app, "GET", "/v1/graphs/default", &reader, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    // Selecting another tenant without `tenant-admin` is a recorded refusal.
    let (status, _) = send(&app, "GET", "/v1/graphs?tenant=globex", &reader, None).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let events = audit_events(&capture.take());
    assert_eq!(events.len(), 3, "{events:#?}");
    assert_eq!(events[0]["action"], "read");
    assert_eq!(events[0]["outcome"], "allowed");
    assert_eq!(events[1]["route"], "/v1/graphs/{graph_id}");
    assert_eq!(events[1]["graph"], "default");
    assert_eq!(events[1]["graph_tenant"], "acme");
    assert_eq!(events[2]["outcome"], "forbidden");
    assert_eq!(events[2]["reason"], "tenant_selection_denied");
    assert_eq!(events[2]["actor"], "app-reader");

    // -- Per-graph routes ----------------------------------------------------
    let app = audited(AuditLevel::Changes, None);
    let admin = [(SUBJECT, "admin"), (TENANT, "acme"), (ROLES, "graph-admin")];
    let (status, created) = send(&app, "POST", "/v1/graphs", &admin, Some("{}".into())).await;
    assert_eq!(status, StatusCode::CREATED);
    let id = serde_json::from_str::<Value>(&created).unwrap()["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let path = format!("/v1/graphs/{id}/operations");
    let (status, _) = send(&app, "POST", &path, &writer, Some(link.clone())).await;
    assert_eq!(status, StatusCode::OK);
    // Another tenant's attempt is recorded under its own tenant, with the 404
    // it got, and changes nothing.
    let intruder = [
        (SUBJECT, "intruder"),
        (TENANT, "globex"),
        (ROLES, "read,mutate"),
    ];
    let (status, _) = send(&app, "POST", &path, &intruder, Some(link.clone())).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let events = audit_events(&capture.take());
    assert_eq!(events.len(), 3, "{events:#?}");
    let applied = &events[1];
    assert_eq!(applied["route"], "/v1/graphs/{graph_id}/operations");
    assert_eq!(applied["action"], "mutate");
    assert_eq!(applied["graph"], id.as_str());
    assert_eq!(applied["graph_tenant"], "acme");
    assert_eq!(applied["actor"], "app-writer");
    let probe = &events[2];
    assert_eq!(probe["outcome"], "allowed");
    assert_eq!(probe["status"], 404);
    assert_eq!(probe["graph_tenant"], "globex");
    assert_eq!(probe["actor"], "intruder");
    assert_eq!(probe["actor_tenant"], "globex");

    // -- Sanitization: payloads and credentials never reach logs or bodies --
    let markers = [
        "MARKER-BODY-11",
        "MARKER-AUTHZ-22",
        "MARKER-COOKIE-33",
        "MARKER-CUSTOM-44",
        "MARKER-RESERVED-55",
        "MARKER-PATH-66",
        "MARKER-QUERY-77",
        "marker-roles-88",
        "MARKER-SESSION-99",
        "MARKER-POSITION-00",
    ];
    let secret_subject = "subject-secret-42";
    let secret_tenant = "tenant-secret-42";
    let verified = vec![
        (SUBJECT, secret_subject),
        (TENANT, secret_tenant),
        (
            ROLES,
            "probe,metrics,read,inspect,mutate,feeder-control,feeder-data,import,graph-admin",
        ),
        ("authorization", "Bearer MARKER-AUTHZ-22"),
        ("cookie", "session=MARKER-COOKIE-33"),
        ("x-custom", "MARKER-CUSTOM-44"),
    ];
    let mut forged = verified.clone();
    forged.push(("x-knotrel-auth-token", "MARKER-RESERVED-55"));
    let mut bad_roles = verified.clone();
    bad_roles[2] = (ROLES, "read,marker-roles-88");
    let bodies = [
        json!({"op":"link","source":"MARKER-BODY-11","target":"2"}).to_string(),
        json!({"operations":[{"op":"add_node","node":"MARKER-BODY-11"}]}).to_string(),
        json!({"instance_id":"x","feeder_session_id":"MARKER-SESSION-99","feeder_epoch":1,"lease_duration_ms":1000}).to_string(),
        json!({"instance_id":"x","graph_id":"default","source_id":"s","source_epoch":"e","source_position":"MARKER-POSITION-00","feeder_session_id":"MARKER-SESSION-99","feeder_epoch":1,"nodes":["MARKER-BODY-11"],"edges":[]}).to_string(),
        json!({"name":"MARKER-BODY-11","metadata":{"k":"MARKER-BODY-11"}}).to_string(),
    ];
    let routes = [
        ("POST", "/v1/operations"),
        ("POST", "/v1/batch"),
        ("POST", "/v1/feeder/session"),
        ("POST", "/v1/feeder/events"),
        ("POST", "/v1/feeder/import"),
        ("POST", "/v1/graphs"),
        ("GET", "/v1/info?q=MARKER-QUERY-77"),
        ("GET", "/v1/nodes/MARKER-PATH-66"),
        // Unregistered paths are logged sanitized by design (observability
        // contract, section 17); the query string never is.
        ("GET", "/v1/unknown?q=MARKER-QUERY-77"),
        ("GET", "/health?q=MARKER-QUERY-77"),
    ];
    let app = audited(AuditLevel::All, None);
    let mut responses = String::new();
    for headers in [&verified, &forged, &bad_roles] {
        for (method, path) in routes {
            let payloads: Vec<Option<String>> = if method == "GET" {
                vec![None]
            } else {
                bodies.iter().cloned().map(Some).collect()
            };
            for body in payloads {
                let (status, text) = send(&app, method, path, headers, body).await;
                // A successful response may return the caller's own data (a
                // created graph's name); refusals must never quote it.
                if !status.is_success() {
                    responses.push_str(&text);
                }
            }
        }
    }
    let logs = capture.take();
    for marker in markers {
        if let Some(line) = logs.lines().find(|line| line.contains(marker)) {
            panic!("log leaks {marker}: {line}");
        }
        assert!(!responses.contains(marker), "refusal leaks {marker}");
    }
    // The verified subject and tenant appear only in audit events, never in
    // other log lines or in refusals.
    assert!(!responses.contains(secret_subject));
    for line in logs.lines() {
        let audit = serde_json::from_str::<Value>(line)
            .is_ok_and(|line| line["target"] == "knotrel::audit");
        if !audit {
            assert!(!line.contains(secret_subject), "{line}");
            assert!(!line.contains(secret_tenant), "{line}");
        }
    }
    let events = audit_events(&logs);
    assert!(
        events.iter().any(|event| event["actor"] == secret_subject),
        "{events:#?}"
    );
}
