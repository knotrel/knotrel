//! Optional authentication extension (ADR 0017, issue #185): gateway-verified
//! identity, role-per-action authorization, and the no-auth default.
//!
//! In-process routers cover the HTTP contract; `serve()` over loopback covers
//! the peer allowlist and the refusal of an import before its body is read.

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode, header::WWW_AUTHENTICATE},
};
use knotrel_server::auth::{
    Action, Authentication, Authenticator, Authorizer, Forbidden, GatewayIdentity, PeerRange,
    Principal, RequestHead, Resource, Unauthenticated,
};
use knotrel_server::{Lifecycle, ServerConfig, ServerMode, router_with_config};
use serde_json::{Value, json};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tower::ServiceExt;

const SUBJECT: &str = "x-knotrel-auth-subject";
const TENANT: &str = "x-knotrel-auth-tenant";
const ROLES: &str = "x-knotrel-auth-roles";

/// Every role, as a gateway would send it for an all-powerful identity.
const ALL_ROLES: &str =
    "probe,metrics,read,inspect,mutate,feeder-control,feeder-data,import,graph-admin,tenant-admin";

fn base() -> ServerConfig {
    ServerConfig::default()
        .with_inspection(true)
        .with_metrics_enabled(true)
}

fn gateway(config: ServerConfig) -> Router {
    router_with_config(
        config.with_authentication(Authentication::gateway_identity(GatewayIdentity::new())),
    )
}

struct Reply {
    status: StatusCode,
    challenge: Option<String>,
    body: String,
}

impl Reply {
    fn json(&self) -> Value {
        serde_json::from_str(&self.body).unwrap_or(Value::Null)
    }
    fn code(&self) -> Value {
        self.json()["code"].clone()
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
    let challenge = response
        .headers()
        .get(WWW_AUTHENTICATE)
        .map(|value| value.to_str().unwrap().to_owned());
    let body = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    Reply {
        status,
        challenge,
        body: String::from_utf8(body.to_vec()).unwrap(),
    }
}

fn identity(roles: &str) -> Vec<(&'static str, String)> {
    vec![(SUBJECT, "svc-test".to_owned()), (ROLES, roles.to_owned())]
}

fn borrow<'a>(headers: &'a [(&'static str, String)]) -> Vec<(&'static str, &'a str)> {
    headers
        .iter()
        .map(|(name, value)| (*name, value.as_str()))
        .collect()
}

/// One request per registered route, with the action it needs.
fn routes() -> Vec<(&'static str, &'static str, Option<Value>, Action)> {
    let link = json!({"op":"link","source":"1","target":"2"});
    vec![
        ("GET", "/health", None, Action::Probe),
        ("GET", "/ready", None, Action::Probe),
        ("GET", "/metrics", None, Action::Metrics),
        ("GET", "/v1/info", None, Action::Read),
        ("GET", "/v1/stats", None, Action::Read),
        (
            "POST",
            "/v1/operations",
            Some(json!({"op":"connected","source":"1","target":"2"})),
            Action::Read,
        ),
        ("POST", "/v1/operations", Some(link.clone()), Action::Mutate),
        (
            "POST",
            "/v1/batch",
            Some(json!({"operations":[link]})),
            Action::Mutate,
        ),
        ("GET", "/v1/nodes", None, Action::Inspect),
        ("GET", "/v1/nodes/1", None, Action::Inspect),
        ("GET", "/v1/nodes/1/edges", None, Action::Inspect),
        ("GET", "/v1/edges", None, Action::Inspect),
        (
            "POST",
            "/v1/feeder/session",
            Some(json!({})),
            Action::FeederControl,
        ),
        (
            "POST",
            "/v1/feeder/heartbeat",
            Some(json!({})),
            Action::FeederControl,
        ),
        (
            "POST",
            "/v1/feeder/barrier",
            Some(json!({})),
            Action::FeederControl,
        ),
        (
            "POST",
            "/v1/feeder/gap",
            Some(json!({})),
            Action::FeederControl,
        ),
        (
            "POST",
            "/v1/feeder/events",
            Some(json!({})),
            Action::FeederData,
        ),
        ("POST", "/v1/feeder/import", Some(json!({})), Action::Import),
    ]
}

#[tokio::test]
async fn identity_headers_are_ignored_while_the_extension_is_off() {
    let plain = router_with_config(base());
    let forged = [
        (SUBJECT, " bad subject "),
        (SUBJECT, "duplicate"),
        (ROLES, "not-a-role"),
        ("x-knotrel-auth-admin", "true"),
    ];
    for (method, path, body, _) in routes() {
        let fresh = router_with_config(base());
        let without = send(&fresh, method, path, &[], body.clone()).await;
        let other = router_with_config(base());
        let with = send(&other, method, path, &forged, body).await;
        assert_eq!(with.status, without.status, "{method} {path}");
        assert_ne!(with.status, StatusCode::UNAUTHORIZED, "{method} {path}");
        assert_ne!(with.status, StatusCode::FORBIDDEN, "{method} {path}");
        assert!(with.challenge.is_none());
    }
    let info = send(&plain, "GET", "/v1/info", &forged, None).await.json();
    assert!(info.get("authentication").is_none(), "{info}");
}

#[tokio::test]
async fn missing_or_forged_identity_is_unauthenticated_on_every_route() {
    let app = gateway(base());
    let cases: Vec<Vec<(&str, &str)>> = vec![
        vec![],
        vec![(ROLES, ALL_ROLES)],
        vec![(SUBJECT, ""), (ROLES, ALL_ROLES)],
        vec![(SUBJECT, " padded"), (ROLES, ALL_ROLES)],
        vec![(SUBJECT, "a"), (SUBJECT, "b"), (ROLES, ALL_ROLES)],
        vec![(SUBJECT, "a"), (ROLES, "read"), (ROLES, "mutate")],
        vec![(SUBJECT, "a"), (ROLES, "read,admin")],
        vec![(SUBJECT, "a"), (ROLES, ALL_ROLES), (TENANT, "Not Valid")],
        vec![
            (SUBJECT, "a"),
            (ROLES, ALL_ROLES),
            ("x-knotrel-auth-groups", "x"),
        ],
    ];
    for (method, path, body, _) in routes() {
        for headers in &cases {
            let reply = send(&app, method, path, headers, body.clone()).await;
            assert_eq!(
                reply.status,
                StatusCode::UNAUTHORIZED,
                "{method} {path} {headers:?}"
            );
            assert_eq!(reply.code(), "unauthenticated");
            assert_eq!(
                reply.json()["message"],
                "missing or invalid gateway identity"
            );
            assert_eq!(
                reply.challenge.as_deref(),
                Some("KnotrelGateway realm=\"knotrel\"")
            );
        }
    }
    // Wrong methods authenticate first, then answer 405.
    let wrong_method = send(&app, "GET", "/v1/operations", &[], None).await;
    assert_eq!(wrong_method.status, StatusCode::UNAUTHORIZED);
    // Unregistered paths authenticate first, then answer 404.
    let unknown = send(&app, "GET", "/nowhere", &[], None).await;
    assert_eq!(unknown.status, StatusCode::UNAUTHORIZED);
    let all = identity(ALL_ROLES);
    let unknown = send(&app, "GET", "/nowhere", &borrow(&all), None).await;
    assert_eq!(unknown.status, StatusCode::NOT_FOUND);
}

/// Without cluster mode the role `cluster-admin` does not exist: alone or
/// among valid roles it answers exactly as any unknown role did in 1.4. Cluster
/// mode accepting it is covered by `cluster/admin_tests.rs`.
#[tokio::test]
async fn cluster_admin_is_an_unknown_role_without_cluster_mode() {
    let app = gateway(base());
    let unknown = identity("read,admin");
    for (method, path, body, _) in routes() {
        let expected = send(&app, method, path, &borrow(&unknown), body.clone()).await;
        assert_eq!(expected.status, StatusCode::UNAUTHORIZED);
        for roles in [
            "cluster-admin",
            "read,cluster-admin",
            &format!("{ALL_ROLES},cluster-admin"),
        ] {
            let reply = send(&app, method, path, &borrow(&identity(roles)), body.clone()).await;
            assert_eq!(
                reply.status,
                StatusCode::UNAUTHORIZED,
                "{method} {path} {roles}"
            );
            assert_eq!(reply.body, expected.body, "{method} {path} {roles}");
            assert_eq!(
                reply.challenge, expected.challenge,
                "{method} {path} {roles}"
            );
            assert_eq!(
                reply.json(),
                json!({
                    "result": "error",
                    "code": "unauthenticated",
                    "message": "missing or invalid gateway identity"
                }),
                "{method} {path} {roles}"
            );
        }
    }
    // The cluster administration paths stay unknown too, after the same 401.
    let reply = send(
        &app,
        "GET",
        "/v1/cluster/nodes",
        &borrow(&identity("cluster-admin")),
        None,
    )
    .await;
    assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn each_role_grants_exactly_its_action() {
    for (method, path, body, needed) in routes() {
        // `cluster-admin` exists only in cluster mode (see above).
        for role in Action::ALL
            .into_iter()
            .filter(|role| *role != Action::ClusterAdmin)
        {
            // A mutation also needs read; give it so the mutation refinement
            // is what decides.
            let roles = if needed == Action::Mutate && role != Action::Read {
                format!("read,{role}")
            } else {
                role.as_str().to_owned()
            };
            let app = gateway(base().with_mode(if path.starts_with("/v1/feeder") {
                ServerMode::SourceManaged
            } else {
                ServerMode::Standalone
            }));
            let headers = identity(&roles);
            let reply = send(&app, method, path, &borrow(&headers), body.clone()).await;
            if role == needed {
                assert_ne!(
                    reply.status,
                    StatusCode::FORBIDDEN,
                    "{method} {path} as {roles}"
                );
                assert_ne!(
                    reply.status,
                    StatusCode::UNAUTHORIZED,
                    "{method} {path} as {roles}"
                );
            } else {
                assert_eq!(
                    reply.status,
                    StatusCode::FORBIDDEN,
                    "{method} {path} as {roles}: {}",
                    reply.body
                );
                assert_eq!(reply.code(), "forbidden");
                assert_eq!(
                    reply.json()["message"],
                    "the principal is not allowed to perform this action"
                );
                assert!(reply.challenge.is_none());
            }
        }
    }
}

#[tokio::test]
async fn mixed_batch_from_a_read_only_identity_applies_nothing() {
    let app = gateway(base());
    let reader = identity("read");
    let writer = identity("read,mutate");
    let mixed = json!({"operations":[
        {"op":"link","source":"1","target":"2"},
        {"op":"connected","source":"1","target":"2"},
        {"op":"link","source":"2","target":"3"},
    ]});
    let refused = send(
        &app,
        "POST",
        "/v1/batch",
        &borrow(&reader),
        Some(mixed.clone()),
    )
    .await;
    assert_eq!(refused.status, StatusCode::FORBIDDEN, "{}", refused.body);
    assert_eq!(refused.code(), "forbidden");

    // Nothing was applied: no node exists and no edge connects 1 and 2.
    let stats = send(&app, "GET", "/v1/stats", &borrow(&reader), None)
        .await
        .json();
    assert_eq!(stats["node_count"], 0, "{stats}");
    let query = json!({"operations":[{"op":"connected","source":"1","target":"2"}]});
    let answer = send(
        &app,
        "POST",
        "/v1/batch",
        &borrow(&reader),
        Some(query.clone()),
    )
    .await;
    assert_eq!(answer.status, StatusCode::OK, "{}", answer.body);
    // The batch's first operation never ran: node 1 does not exist.
    assert_eq!(
        answer.json()["results"][0]["code"],
        "unknown_node",
        "{}",
        answer.body
    );

    // The same batch with the mutate role is applied.
    let accepted = send(&app, "POST", "/v1/batch", &borrow(&writer), Some(mixed)).await;
    assert_eq!(accepted.status, StatusCode::OK, "{}", accepted.body);
    let answer = send(&app, "POST", "/v1/batch", &borrow(&reader), Some(query)).await;
    assert_eq!(
        answer.json()["results"][0]["connected"],
        true,
        "{}",
        answer.body
    );

    // Mutate alone does not imply read.
    let mutate_only = identity("mutate");
    let refused = send(
        &app,
        "POST",
        "/v1/operations",
        &borrow(&mutate_only),
        Some(json!({"op":"link","source":"7","target":"8"})),
    )
    .await;
    assert_eq!(refused.status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn authorization_comes_before_mode_and_validation_errors() {
    let app = gateway(base().with_mode(ServerMode::SourceManaged));
    let reader = identity("read");
    // Without the mutate role: 403, not 409 direct_mutation_disabled.
    let reply = send(
        &app,
        "POST",
        "/v1/operations",
        &borrow(&reader),
        Some(json!({"op":"link","source":"1","target":"2"})),
    )
    .await;
    assert_eq!(reply.status, StatusCode::FORBIDDEN);
    // With it, the mode check answers as before.
    let writer = identity("read,mutate");
    let reply = send(
        &app,
        "POST",
        "/v1/operations",
        &borrow(&writer),
        Some(json!({"op":"link","source":"1","target":"2"})),
    )
    .await;
    assert_eq!(reply.status, StatusCode::CONFLICT);
    assert_eq!(reply.code(), "direct_mutation_disabled");
    // Feeder routes refuse a principal without the feeder role before
    // validating the body or the instance ID.
    let reply = send(
        &app,
        "POST",
        "/v1/feeder/events",
        &borrow(&writer),
        Some(json!("x")),
    )
    .await;
    assert_eq!(reply.status, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn info_reports_the_mode_only_when_enabled() {
    let app = gateway(base());
    let reader = identity("read");
    let info = send(&app, "GET", "/v1/info", &borrow(&reader), None)
        .await
        .json();
    assert_eq!(info["authentication"], "gateway-identity", "{info}");
    assert_eq!(info["engine"], "compact-bfs", "{info}");
}

#[tokio::test]
async fn tenant_scoping_through_a_custom_authorizer() {
    /// Treats the default graph as owned by tenant `acme`.
    struct OwnedGraph;
    impl Authorizer for OwnedGraph {
        fn authorize(
            &self,
            principal: &Principal,
            action: Action,
            resource: &Resource,
        ) -> Result<(), Forbidden> {
            let owned = match resource {
                Resource::Graph { id, .. } => Resource::graph(
                    id.clone(),
                    Some(knotrel_server::auth::TenantId::new("acme").unwrap()),
                ),
                other => other.clone(),
            };
            knotrel_server::auth::RoleAuthorizer.authorize(principal, action, &owned)
        }
    }
    let app = router_with_config(base().with_authentication(Authentication::custom(
        Arc::new(GatewayIdentity::new()),
        Arc::new(OwnedGraph),
    )));
    let member = [(SUBJECT, "a"), (TENANT, "acme"), (ROLES, "read,probe")];
    let stranger = [(SUBJECT, "a"), (TENANT, "globex"), (ROLES, "read,probe")];
    let tenantless = [(SUBJECT, "a"), (ROLES, "read,probe")];
    assert_eq!(
        send(&app, "GET", "/v1/info", &member, None).await.status,
        StatusCode::OK
    );
    for headers in [&stranger[..], &tenantless[..]] {
        let reply = send(&app, "GET", "/v1/info", headers, None).await;
        assert_eq!(reply.status, StatusCode::FORBIDDEN);
        // Probes target the server, not the tenant's graph.
        assert_eq!(
            send(&app, "GET", "/health", headers, None).await.status,
            StatusCode::OK
        );
    }
    let info = send(&app, "GET", "/v1/info", &member, None).await.json();
    assert_eq!(info["authentication"], "custom");
}

#[tokio::test]
async fn custom_authenticators_see_only_the_request_head() {
    struct Bearer;
    impl Authenticator for Bearer {
        fn authenticate(&self, request: &RequestHead<'_>) -> Result<Principal, Unauthenticated> {
            assert_eq!(request.method(), "GET");
            assert_eq!(request.path(), "/v1/info");
            assert!(request.peer().is_none());
            let mut values = request.header_values("authorization");
            match (values.next(), values.next()) {
                (Some(b"Bearer letmein"), None) => Ok(Principal::new("token-user")
                    .unwrap()
                    .with_role(Action::Read)),
                _ => Err(Unauthenticated::new("bad_token")),
            }
        }
    }
    let app = router_with_config(base().with_authentication(Authentication::custom(
        Arc::new(Bearer),
        Arc::new(knotrel_server::auth::RoleAuthorizer),
    )));
    let ok = send(
        &app,
        "GET",
        "/v1/info",
        &[("authorization", "Bearer letmein")],
        None,
    )
    .await;
    assert_eq!(ok.status, StatusCode::OK);
    let bad = send(
        &app,
        "GET",
        "/v1/info",
        &[("authorization", "Bearer guess")],
        None,
    )
    .await;
    assert_eq!(bad.status, StatusCode::UNAUTHORIZED);
    assert!(!bad.body.contains("guess"));
}

/// Starts `serve()` on an ephemeral loopback port.
async fn serve(config: ServerConfig) -> (std::net::SocketAddr, tokio::sync::oneshot::Sender<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let lifecycle = Lifecycle::new();
    let app = knotrel_server::router_with_lifecycle(config.clone(), lifecycle.clone());
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    tokio::spawn(async move {
        knotrel_server::serve(listener, app, &config, &lifecycle, async {
            let _ = stopped.await;
        })
        .await;
    });
    (address, stop)
}

/// Sends raw request bytes and returns the status line and the whole reply.
async fn raw(address: std::net::SocketAddr, request: String) -> String {
    let mut stream = tokio::net::TcpStream::connect(address).await.unwrap();
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut reply = Vec::new();
    let mut buffer = [0; 4096];
    let read = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let n = stream.read(&mut buffer).await.unwrap();
            if n == 0 {
                break;
            }
            reply.extend_from_slice(&buffer[..n]);
            if let Some(end) = reply.windows(4).position(|w| w == b"\r\n\r\n") {
                let head = String::from_utf8_lossy(&reply[..end]).to_lowercase();
                let length = head
                    .lines()
                    .find_map(|line| line.strip_prefix("content-length: "))
                    .and_then(|value| value.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                if reply.len() >= end + 4 + length {
                    break;
                }
            }
        }
    })
    .await;
    assert!(read.is_ok(), "no complete reply within 5 s");
    String::from_utf8(reply).unwrap()
}

#[tokio::test]
async fn import_is_refused_before_its_body_is_read() {
    let config = ServerConfig::default()
        .with_mode(ServerMode::SourceManaged)
        .with_authentication(Authentication::gateway_identity(GatewayIdentity::new()));
    let (address, stop) = serve(config).await;
    // Declares a 1 MB body and sends none: a reply proves the body was not awaited.
    let reply = raw(
        address,
        format!(
            "POST /v1/feeder/import HTTP/1.1\r\nhost: knotrel\r\ncontent-type: application/json\r\n\
             {SUBJECT}: operator\r\n{ROLES}: read,mutate\r\ncontent-length: 1000000\r\n\r\n"
        ),
    )
    .await;
    assert!(reply.starts_with("HTTP/1.1 403"), "{reply}");
    assert!(reply.contains("\"code\":\"forbidden\""), "{reply}");
    let _ = stop.send(());
}

#[tokio::test]
async fn peer_allowlist_uses_the_connection_peer() {
    let probe = |extra: &str| {
        format!(
            "GET /health HTTP/1.1\r\nhost: knotrel\r\n{SUBJECT}: gw\r\n{ROLES}: probe\r\n{extra}\r\n"
        )
    };
    let trusted: PeerRange = "127.0.0.0/8".parse().unwrap();
    let allowed = ServerConfig::default().with_authentication(Authentication::gateway_identity(
        GatewayIdentity::new().with_trusted_peers(vec![trusted]),
    ));
    let (address, stop) = serve(allowed).await;
    assert!(raw(address, probe("")).await.starts_with("HTTP/1.1 200"));
    let _ = stop.send(());

    let elsewhere: PeerRange = "10.0.0.0/8".parse().unwrap();
    let denied = ServerConfig::default().with_authentication(Authentication::gateway_identity(
        GatewayIdentity::new().with_trusted_peers(vec![elsewhere]),
    ));
    let (address, stop) = serve(denied).await;
    // A forwarding header naming a trusted address changes nothing: only the
    // connection's peer counts.
    let reply = raw(
        address,
        probe("x-forwarded-for: 10.0.0.5\r\nforwarded: for=10.0.0.5\r\n"),
    )
    .await;
    assert!(reply.starts_with("HTTP/1.1 401"), "{reply}");
    assert!(!reply.contains("127.0.0.1"), "{reply}");
    let _ = stop.send(());

    // A router served without `serve()` has no peer address: fail closed.
    let app = router_with_config(ServerConfig::default().with_authentication(
        Authentication::gateway_identity(GatewayIdentity::new().with_trusted_peers(vec![trusted])),
    ));
    let reply = send(
        &app,
        "GET",
        "/health",
        &[(SUBJECT, "gw"), (ROLES, "probe")],
        None,
    )
    .await;
    assert_eq!(reply.status, StatusCode::UNAUTHORIZED);
}
