//! Authentication refusals never echo credentials (ADR 0017, issue #185).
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
use std::io::Write;
use std::sync::{Arc, Mutex};
use tower::ServiceExt;

const SUBJECT: &str = "x-knotrel-auth-subject";
const TENANT: &str = "x-knotrel-auth-tenant";
const ROLES: &str = "x-knotrel-auth-roles";

fn gateway(config: ServerConfig) -> Router {
    router_with_config(
        config.with_authentication(Authentication::gateway_identity(GatewayIdentity::new())),
    )
}

fn base() -> ServerConfig {
    ServerConfig::default()
}

struct Reply {
    status: StatusCode,
    challenge: Option<String>,
    body: String,
}

async fn send(
    app: &Router,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    _body: Option<()>,
) -> Reply {
    let mut request = Request::builder().method(method).uri(path);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let challenge = response
        .headers()
        .get("www-authenticate")
        .map(|value| value.to_str().unwrap().to_owned());
    let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    Reply {
        status,
        challenge,
        body: String::from_utf8(body.to_vec()).unwrap(),
    }
}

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

#[tokio::test]
async fn refusals_never_echo_credentials_in_responses_or_logs() {
    let capture = Capture::default();
    let writer = capture.clone();
    tracing_subscriber::fmt()
        .json()
        .with_current_span(true)
        .with_env_filter("trace")
        .with_writer(move || writer.clone())
        .init();

    let app = gateway(base());
    let secret_subject = "SECRET-SUBJECT-91c2";
    let secret_tenant = "secret-tenant-5d0e";
    let secret_role = "secret-role-a7b1";
    let cases: Vec<Vec<(&str, &str)>> = vec![
        // Unknown role: 401.
        vec![
            (SUBJECT, secret_subject),
            (TENANT, secret_tenant),
            (ROLES, secret_role),
        ],
        // Malformed tenant: 401.
        vec![(SUBJECT, secret_subject), (TENANT, "SECRET-TENANT-UPPER")],
        // Unknown reserved header: 401.
        vec![
            (SUBJECT, secret_subject),
            ("x-knotrel-auth-token", "SECRET-TOKEN-33aa"),
        ],
        // Valid identity without the role: 403.
        vec![
            (SUBJECT, secret_subject),
            (TENANT, secret_tenant),
            (ROLES, "probe"),
        ],
    ];
    let mut bodies = String::new();
    for headers in &cases {
        let reply = send(&app, "GET", "/v1/info", headers, None).await;
        assert!(matches!(
            reply.status,
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
        ));
        bodies.push_str(&reply.body);
        bodies.push_str(reply.challenge.as_deref().unwrap_or(""));
    }
    // A successful request does not log the subject either.
    let ok = [(SUBJECT, secret_subject), (ROLES, "read")];
    assert_eq!(
        send(&app, "GET", "/v1/info", &ok, None).await.status,
        StatusCode::OK
    );

    // serve() states both trust conditions at startup.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let config =
        base().with_authentication(Authentication::gateway_identity(GatewayIdentity::new()));
    let lifecycle = knotrel_server::Lifecycle::new();
    let served = knotrel_server::router_with_lifecycle(config.clone(), lifecycle.clone());
    knotrel_server::serve(listener, served, &config, &lifecycle, async {}).await;

    let logs = String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
    assert!(logs.contains("gateway identity enabled"), "{logs}");
    assert!(
        logs.contains("strips or overwrites these headers on every forwarded request"),
        "{logs}"
    );
    assert!(
        logs.contains("only the gateway can reach this listener"),
        "{logs}"
    );
    for secret in [
        secret_subject,
        secret_tenant,
        secret_role,
        "SECRET-TENANT-UPPER",
        "SECRET-TOKEN-33aa",
    ] {
        assert!(
            !bodies.contains(secret),
            "response echoes {secret}: {bodies}"
        );
        assert!(!logs.contains(secret), "log echoes {secret}: {logs}");
    }
    // Refusals are logged with their category only.
    for reason in [
        "unknown_role",
        "malformed_tenant",
        "unknown_identity_header",
        "missing_role",
    ] {
        assert!(logs.contains(reason), "no {reason} in {logs}");
    }
}
