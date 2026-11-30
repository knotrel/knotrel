//! Graph resource audit and refusal log lines (#155): one line per change,
//! without subject or tenant, and no identity in scope refusals.
//!
//! One process-wide JSON subscriber captures every line, so this file holds a
//! single test.

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use knotrel_server::auth::{Authentication, GatewayIdentity};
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

async fn send(
    app: &Router,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<Value>,
) -> (StatusCode, Value) {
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
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn changes_and_refusals_are_logged_without_identity() {
    let capture = Capture::default();
    let writer = capture.clone();
    tracing_subscriber::fmt()
        .json()
        .with_env_filter("trace")
        .with_writer(move || writer.clone())
        .init();

    let subject = "SECRET-SUBJECT-4f1a";
    let tenant = "secret-tenant-8b2c";
    let app = router_with_config(
        ServerConfig::default()
            .with_authentication(Authentication::gateway_identity(GatewayIdentity::new())),
    );
    let owner = [
        (SUBJECT, subject),
        (TENANT, tenant),
        (ROLES, "read,graph-admin"),
    ];
    let (status, created) = send(&app, "POST", "/v1/graphs", &owner, Some(json!({}))).await;
    assert_eq!(status, StatusCode::CREATED);
    let path = format!("/v1/graphs/{}", created["id"].as_str().unwrap());
    let (status, _) = send(&app, "PATCH", &path, &owner, Some(json!({"name": "x"}))).await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = send(&app, "DELETE", &path, &owner, None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    // Scope refusals: no tenant, a selection without tenant-admin.
    let tenantless = [(SUBJECT, subject), (ROLES, "read")];
    let (status, _) = send(&app, "GET", "/v1/graphs", &tenantless, None).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let reader = [(SUBJECT, subject), (TENANT, tenant), (ROLES, "read")];
    let (status, _) = send(&app, "GET", "/v1/graphs?tenant=globex", &reader, None).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    // An administrator's selection is logged as such.
    let admin = [(SUBJECT, subject), (ROLES, "tenant-admin,read")];
    let (status, _) = send(&app, "GET", "/v1/graphs?tenant=globex", &admin, None).await;
    assert_eq!(status, StatusCode::OK);

    let logs = String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
    for event in ["graph_created", "graph_updated", "graph_deleted"] {
        assert_eq!(logs.matches(event).count(), 1, "{event} in {logs}");
    }
    assert!(logs.contains("tenant_required"));
    assert!(logs.contains("tenant_selection_denied"));
    assert!(logs.contains("tenant administrator acting on a selected tenant"));
    assert!(!logs.contains(subject), "subject leaked: {logs}");
    assert!(!logs.contains(tenant), "tenant leaked: {logs}");
}
