//! Stale feeder ownership by lease expiry, with authentication on (issue
//! #185, M8.5).
//!
//! The mock monotonic clock is process-wide, so this test lives in its own
//! binary and never races the other feeder tests.
#![cfg(feature = "test-support")]

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use knotrel_server::auth::{Authentication, GatewayIdentity};
use knotrel_server::{ServerConfig, ServerMode, router_with_config};
use serde_json::{Value, json};
use std::time::Duration;
use tower::ServiceExt;

const FEEDER: [(&str, &str); 3] = [
    ("x-knotrel-auth-subject", "feeder-a"),
    ("x-knotrel-auth-tenant", "acme"),
    (
        "x-knotrel-auth-roles",
        "feeder-control,feeder-data,import,read",
    ),
];

async fn post(app: &Router, path: &str, instance: &str, body: Value) -> (StatusCode, Value) {
    let mut request = Request::builder()
        .method("POST")
        .uri(path)
        .header("content-type", "application/json")
        .header("x-knotrel-instance-id", instance);
    for (name, value) in FEEDER {
        request = request.header(name, value);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
}

async fn get(app: &Router, path: &str) -> Value {
    let mut request = Request::builder().method("GET").uri(path);
    for (name, value) in FEEDER {
        request = request.header(name, value);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

#[tokio::test]
async fn an_expired_lease_is_refused_under_authentication() {
    let _clock = knotrel_server::lock_clock_for_test();
    knotrel_server::reset_clock();
    let app = router_with_config(
        ServerConfig::default()
            .with_mode(ServerMode::SourceManaged)
            .with_authentication(Authentication::gateway_identity(GatewayIdentity::new())),
    );
    let instance = get(&app, "/v1/info").await["instance_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let session = json!({
        "instance_id": instance, "feeder_session_id": "sess-a",
        "feeder_epoch": 1, "lease_duration_ms": 10_000,
    });
    assert_eq!(
        post(&app, "/v1/feeder/session", &instance, session).await.0,
        StatusCode::OK
    );
    let baseline = json!({
        "mode": "create_only", "instance_id": instance, "graph_id": "default",
        "source_id": "pg-1", "source_epoch": "ep-1", "source_position": "pos-0",
        "feeder_session_id": "sess-a", "feeder_epoch": 1,
        "nodes": ["1", "2"], "edges": [],
    });
    assert_eq!(
        post(&app, "/v1/feeder/import", &instance, baseline).await.0,
        StatusCode::CREATED
    );
    let before = get(&app, "/v1/stats").await;

    knotrel_server::advance_clock(Duration::from_millis(10_001));
    let events = json!({
        "instance_id": instance, "graph_id": "default", "generation": 1,
        "feeder_session_id": "sess-a", "feeder_epoch": 1,
        "source_id": "pg-1", "source_epoch": "ep-1",
        "events": [{
            "event_id": "e-1", "delivery_sequence": 1, "prev_delivery_sequence": 0,
            "source_position": "pos-1", "prev_source_position": "pos-0",
            "op": "link", "source": "1", "target": "2",
        }],
    });
    let (status, body) = post(&app, "/v1/feeder/events", &instance, events).await;
    knotrel_server::reset_clock();
    // The identity is still authorized, but its session's lease is stale.
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "lease_expired");
    let after = get(&app, "/v1/stats").await;
    assert_eq!(after["edge_count"], before["edge_count"]);
    assert_eq!(
        after["applied_delivery_sequence"],
        before["applied_delivery_sequence"]
    );
}
