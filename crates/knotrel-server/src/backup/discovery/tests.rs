//! Cluster-wide backup discovery on nodes of one process sharing an
//! in-memory control plane, each serving its internal routes on a loopback
//! socket: discovery after a move, nodes that are down, hang or answer
//! wrongly (a partial listing, marked), and denial for the wrong tenant or
//! role before any node is asked.
//!
//! Discovery is disabled without internal mutual TLS (ADR 0046): the first
//! tests check that it is, and the others enable it over plain HTTP with the
//! test-only switch. The tests over mutual TLS are in
//! `migration::mtls_tests`.

use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::Request;
use axum::http::{HeaderMap, StatusCode};
use knotrel_cluster::MemoryControlPlane;
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::internal::InternalClient;

use super::*;
use crate::auth::{Authentication, GatewayIdentity};
use crate::graphs::Graphs;
use crate::migration::requests::round;
use crate::migration::test_support::{
    Build, Node, TempDir, create, keep_lease, link, node_built, post_json, refused,
};

/// Logs every event to nowhere for the current thread, so the fields of
/// log statements are evaluated.
fn quiet_logs() -> tracing::subscriber::DefaultGuard {
    tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_writer(std::io::sink)
            .with_max_level(tracing::Level::TRACE)
            .finish(),
    )
}

/// Node `name`, serving its internal routes, with a backup directory
/// unless `backups` is `None`, and gateway-verified identity if `gateway`.
async fn backup_node(
    plane: &MemoryControlPlane,
    name: &str,
    backups: Option<&TempDir>,
    gateway: bool,
) -> Node {
    backup_node_with(plane, name, backups, gateway, true).await
}

/// [`backup_node`], with cluster-scope discovery enabled only if
/// `discovery`.
async fn backup_node_with(
    plane: &MemoryControlPlane,
    name: &str,
    backups: Option<&TempDir>,
    gateway: bool,
    discovery: bool,
) -> Node {
    let dir = backups.map(|dir| dir.0.clone());
    let build = Build {
        listening: true,
        settings: discovery.then(|| {
            Box::new(crate::ClusterSettings::with_backup_discovery_for_test)
                as Box<dyn FnOnce(crate::ClusterSettings) -> crate::ClusterSettings + Send>
        }),
        server: Some(Box::new(move |mut config: crate::ServerConfig| {
            if gateway {
                config = config
                    .with_authentication(Authentication::gateway_identity(GatewayIdentity::new()));
            }
            match dir {
                Some(dir) => config.with_backup_dir(dir).unwrap(),
                None => config,
            }
        })),
        ..Build::default()
    };
    let node = node_built(plane, name, build).await;
    keep_lease(&node);
    node
}

/// Node `name`, registered with the internal URL `url` (a fake node), and
/// not serving its own internal routes.
async fn node_at(plane: &MemoryControlPlane, name: &str, url: String) -> Node {
    let build = Build {
        settings: Some(Box::new(move |settings: crate::ClusterSettings| {
            settings
                .with_internal_advertise_url(&url)
                .unwrap()
                .with_backup_discovery_for_test()
        })),
        ..Build::default()
    };
    let node = node_built(plane, name, build).await;
    keep_lease(&node);
    node
}

/// Serves `router` on a loopback socket; its `http://` origin.
async fn serve(router: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await });
    format!("http://{address}")
}

/// A fake node's internal listener that records every request's path and
/// query and answers `status` with `body`.
async fn fake(status: StatusCode, body: Value) -> (String, Arc<Mutex<Vec<String>>>) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let record = Arc::clone(&seen);
    let router = Router::new().fallback(move |request: Request| {
        let record = Arc::clone(&record);
        let body = body.clone();
        async move {
            record.lock().unwrap().push(request.uri().to_string());
            (status, axum::Json(body))
        }
    });
    (serve(router).await, seen)
}

/// Sends a request with `headers` to `node`'s client routes.
async fn send(
    node: &Node,
    method: &str,
    path: &str,
    headers: &[(&str, &str)],
    body: Option<Value>,
) -> (StatusCode, HeaderMap, Value) {
    let mut request = axum::http::Request::builder().method(method).uri(path);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let body = match body {
        Some(body) => {
            request = request.header("content-type", "application/json");
            Body::from(body.to_string())
        }
        None => Body::empty(),
    };
    let response = node
        .app
        .clone()
        .oneshot(request.body(body).unwrap())
        .await
        .unwrap();
    let (status, headers) = (response.status(), response.headers().clone());
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    let value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, headers, value)
}

/// Takes a backup of `id` on `node` (no authentication); its identifier.
async fn back_up(node: &Node, id: &str) -> String {
    let (status, body) = post_json(&node.app, &format!("/v1/graphs/{id}/backups"), json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    body["backup_id"].as_str().unwrap().to_owned()
}

/// `GET path` on `node` without authentication: status and body.
async fn get(node: &Node, path: &str) -> (StatusCode, Value) {
    let (status, _, body) = send(node, "GET", path, &[], None).await;
    (status, body)
}

/// The node statuses of a cluster listing, in node order.
fn statuses(body: &Value) -> Vec<(String, String)> {
    body["nodes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|answer| {
            (
                answer["node"].as_str().unwrap().to_owned(),
                answer["status"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

/// The `(backup_id, node)` pairs of a cluster listing, in order.
fn listed(body: &Value) -> Vec<(String, String)> {
    body["backups"]
        .as_array()
        .unwrap()
        .iter()
        .map(|backup| {
            (
                backup["backup_id"].as_str().unwrap().to_owned(),
                backup["node"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}

fn pair(backup: &str, node: &str) -> (String, String) {
    (backup.to_owned(), node.to_owned())
}

#[tokio::test]
async fn without_internal_mutual_tls_only_node_scope_answers() {
    let plane = MemoryControlPlane::new();
    let (b0, b1) = (TempDir::new("gated-n0"), TempDir::new("gated-n1"));
    let n0 = backup_node_with(&plane, "n0", Some(&b0), true, false).await;
    let _n1 = backup_node_with(&plane, "n1", Some(&b1), true, false).await;
    let admin = [
        ("x-knotrel-auth-subject", "alice"),
        ("x-knotrel-auth-tenant", "acme"),
        ("x-knotrel-auth-roles", "graph-admin"),
    ];
    let (status, _, body) = send(
        &n0,
        "POST",
        "/v1/graphs",
        &admin,
        Some(json!({"mode": "durable"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let id = body["id"].as_str().unwrap().to_owned();
    let path = format!("/v1/graphs/{id}/backups");
    let (status, _, body) = send(&n0, "POST", &path, &admin, Some(json!({}))).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    // Cluster scope: 409 for an authorized principal; authorization still
    // comes first.
    let cluster = format!("/v1/backups?scope=cluster&graph_id={id}");
    let (status, _, body) = send(&n0, "GET", &cluster, &admin, None).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "cluster_discovery_disabled", "{body}");
    let (status, _, body) = send(&n0, "GET", &cluster, &[], None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED, "{body}");
    let reader = [admin[0], admin[1], ("x-knotrel-auth-roles", "read")];
    let (status, _, body) = send(&n0, "GET", &cluster, &reader, None).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");

    // The internal route refuses whatever the query, before reading it.
    for path in [
        "/internal/v1/backups",
        "/internal/v1/backups?tenant=acme",
        "/internal/v1/backups?other=1",
    ] {
        let request = axum::http::Request::get(path).body(Body::empty()).unwrap();
        let response = n0.internal.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT, "{path}");
        let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            body["error"]["code"], "cluster_discovery_disabled",
            "{body}"
        );
    }

    // Node scope is unchanged.
    let (status, _, body) = send(
        &n0,
        "GET",
        &format!("/v1/backups?graph_id={id}"),
        &admin,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["backups"].as_array().unwrap().len(), 1, "{body}");
}

#[tokio::test]
async fn a_move_works_with_discovery_disabled() {
    let plane = MemoryControlPlane::new();
    let n0 = backup_node_with(&plane, "n0", None, false, false).await;
    let n1 = backup_node_with(&plane, "n1", None, false, false).await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 1).await;
    let path = format!("/v1/cluster/graphs/{id}/move");
    let (status, body) = post_json(&n0.app, &path, json!({"destination": "n1"})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    round(&n1.service, &Graphs::new(&n1.config)).await;
    let (status, body) = get(&n1, &format!("/v1/graphs/{id}/stats")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn backups_taken_before_a_move_are_listed_from_every_node() {
    let plane = MemoryControlPlane::new();
    let (b0, b1) = (TempDir::new("backups-n0"), TempDir::new("backups-n1"));
    let n0 = backup_node(&plane, "n0", Some(&b0), false).await;
    let n1 = backup_node(&plane, "n1", Some(&b1), false).await;
    // n2 has no backup directory: it lists none and is not a gap.
    let n2 = backup_node(&plane, "n2", None, false).await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 1).await;
    let before = back_up(&n0, &id).await;

    let path = format!("/v1/cluster/graphs/{id}/move");
    let (status, body) = post_json(&n0.app, &path, json!({"destination": "n1"})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    round(&n1.service, &Graphs::new(&n1.config)).await;
    link(&n1, &id, 3).await;
    // Completion times are in milliseconds: the second backup is newer.
    tokio::time::sleep(Duration::from_millis(5)).await;
    let after = back_up(&n1, &id).await;

    // In node scope the new owner lists only its own backup, as before.
    let (status, local) = get(&n1, &format!("/v1/backups?graph_id={id}")).await;
    assert_eq!(status, StatusCode::OK, "{local}");
    assert_eq!(local["backups"].as_array().unwrap().len(), 1, "{local}");
    assert!(local["backups"][0].get("node").is_none(), "{local}");
    assert!(local.get("nodes").is_none(), "{local}");

    // In cluster scope every node lists both, newest first, with the node
    // that holds each.
    let expected = vec![pair(&after, "n1"), pair(&before, "n0")];
    for node in [&n0, &n1, &n2] {
        let (status, body) = get(node, &format!("/v1/backups?scope=cluster&graph_id={id}")).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(listed(&body), expected, "{body}");
        assert_eq!(body["partial"], false, "{body}");
        assert_eq!(body["truncated"], false, "{body}");
        assert_eq!(
            statuses(&body),
            vec![
                pair("n0", "listed"),
                pair("n1", "listed"),
                pair("n2", "backups_disabled")
            ],
            "{body}"
        );
        let first = &body["backups"][1];
        assert_eq!(first["graph_id"], id.as_str());
        assert_eq!(first["object"], "backup");
        assert_eq!(first["kind"], "durable");
        assert!(first["tenant"].is_null());
    }

    // `limit` applies to the merged listing.
    let (_, body) = get(
        &n2,
        &format!("/v1/backups?scope=cluster&graph_id={id}&limit=1"),
    )
    .await;
    assert_eq!(listed(&body), vec![pair(&after, "n1")], "{body}");
    assert_eq!(body["truncated"], true, "{body}");
    // Another graph identifier matches nothing, on every node.
    let (_, body) = get(&n2, "/v1/backups?scope=cluster&graph_id=g_unknown").await;
    assert_eq!(listed(&body), vec![], "{body}");

    // The backup taken on the old owner restores there, as a new graph.
    let restore = format!("/v1/backups/{before}/restore");
    let (status, body) = post_json(&n0.app, &restore, json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_ne!(body["id"], id.as_str());
}

#[tokio::test]
async fn nodes_that_are_down_hang_or_answer_wrongly_make_the_listing_partial() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let b0 = TempDir::new("partial-n0");
    let n0 = backup_node(&plane, "n0", Some(&b0), false).await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let backup = back_up(&n0, &id).await;

    // n1 is down: nothing listens at its internal URL.
    let (_held, down) = refused();
    let _n1 = node_at(&plane, "n1", down).await;
    // n2 accepts connections and never answers.
    let hanging = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hang = format!("http://{}", hanging.local_addr().unwrap());
    let _n2 = node_at(&plane, "n2", hang).await;
    // n3 fails.
    let (failing, _) = fake(StatusCode::INTERNAL_SERVER_ERROR, json!({})).await;
    let _n3 = node_at(&plane, "n3", failing).await;
    // n4 lists a backup of another tenant: dropped, and n4 marked.
    let foreign = json!({"backups": [{
        "object": "backup", "backup_id": "theirs", "graph_id": id, "tenant": "globex",
        "kind": "durable", "engine": "e", "checkpoint_position": "0", "end_position": "0",
        "completed_at": "2026-01-01T00:00:00Z", "writer_version": "1.8.0", "files": 1,
        "size_bytes": 1, "completed_at_ms": "1"
    }], "truncated": false});
    let (lying, _) = fake(StatusCode::OK, foreign).await;
    let _n4 = node_at(&plane, "n4", lying).await;
    // n5 answers something that is not a listing.
    let (garbled, _) = fake(StatusCode::OK, json!({"backups": "none"})).await;
    let _n5 = node_at(&plane, "n5", garbled).await;
    // n6 lists a backup without a valid completion time.
    let untimed = json!({"backups": [{
        "object": "backup", "backup_id": "late", "graph_id": id, "tenant": null,
        "kind": "durable", "engine": "e", "checkpoint_position": "0", "end_position": "0",
        "completed_at": "2026-01-01T00:00:00Z", "writer_version": "1.8.0", "files": 1,
        "size_bytes": 1, "completed_at_ms": "soon"
    }], "truncated": false});
    let (untimed, _) = fake(StatusCode::OK, untimed).await;
    let _n6 = node_at(&plane, "n6", untimed).await;

    let started = std::time::Instant::now();
    let (status, body) = get(&n0, &format!("/v1/backups?scope=cluster&graph_id={id}")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    // Every node is asked at once: the hanging one bounds the answer.
    assert!(
        started.elapsed() < PEER_TIMEOUT * 2,
        "{:?}",
        started.elapsed()
    );
    assert_eq!(listed(&body), vec![pair(&backup, "n0")], "{body}");
    assert_eq!(body["partial"], true, "{body}");
    assert_eq!(
        statuses(&body),
        vec![
            pair("n0", "listed"),
            pair("n1", "unreachable"),
            pair("n2", "unreachable"),
            pair("n3", "failed"),
            pair("n4", "failed"),
            pair("n5", "failed"),
            pair("n6", "failed"),
        ],
        "{body}"
    );
    drop(hanging);
}

/// A refused request: its headers and path, and the status and error code
/// expected.
type Refused<'a> = (&'a [(&'a str, &'a str)], &'a str, StatusCode, &'a str);

/// Every role a tenant principal can hold but `graph-admin` and
/// `tenant-admin`.
const NOT_ADMIN: &str = "read,inspect,mutate,feeder-control,feeder-data,import";

#[tokio::test]
async fn the_tenant_and_the_role_are_checked_before_any_node_is_asked() {
    let plane = MemoryControlPlane::new();
    let b0 = TempDir::new("tenant-n0");
    let n0 = backup_node(&plane, "n0", Some(&b0), true).await;
    let n1 = backup_node(&plane, "n1", None, true).await;
    // n2 records what it is asked and lists nothing.
    let (url, asked) = fake(StatusCode::OK, json!({"backups": [], "truncated": false})).await;
    let _n2 = node_at(&plane, "n2", url).await;
    let principal = |tenant: &'static str, roles: &'static str| {
        [
            ("x-knotrel-auth-subject", "alice"),
            ("x-knotrel-auth-tenant", tenant),
            ("x-knotrel-auth-roles", roles),
        ]
    };
    let admin = |tenant| principal(tenant, "graph-admin");

    let (status, _, body) = send(
        &n0,
        "POST",
        "/v1/graphs",
        &admin("acme"),
        Some(json!({"mode": "durable"})),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let id = body["id"].as_str().unwrap().to_owned();
    let path = format!("/v1/graphs/{id}/backups");
    let (status, _, body) = send(&n0, "POST", &path, &admin("acme"), Some(json!({}))).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    let backup = body["backup_id"].as_str().unwrap().to_owned();
    let cluster = format!("/v1/backups?scope=cluster&graph_id={id}");

    // Positive control: acme sees its backup from n1, and n2 was asked for
    // acme's backups of that graph.
    let (status, _, body) = send(&n1, "GET", &cluster, &admin("acme"), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(listed(&body), vec![pair(&backup, "n0")], "{body}");
    assert_eq!(body["backups"][0]["tenant"], "acme", "{body}");
    assert_eq!(
        asked.lock().unwrap().drain(..).collect::<Vec<_>>(),
        vec![format!(
            "/internal/v1/backups?limit=100&tenant=acme&graph_id={id}"
        )]
    );

    // Refused before anything is read or asked: no principal, a principal
    // without graph-admin, another tenant named without tenant-admin.
    let refused: [Refused<'_>; 3] = [
        (&[], &cluster, StatusCode::UNAUTHORIZED, "unauthenticated"),
        (
            &principal("acme", NOT_ADMIN),
            &cluster,
            StatusCode::FORBIDDEN,
            "forbidden",
        ),
        (
            &admin("globex"),
            &format!("{cluster}&tenant=acme"),
            StatusCode::FORBIDDEN,
            "forbidden",
        ),
    ];
    for (headers, path, expected, code) in refused {
        let (status, _, body) = send(&n1, "GET", path, headers, None).await;
        assert_eq!(status, expected, "{path} {body}");
        assert_eq!(body["code"], code, "{path} {body}");
        assert!(asked.lock().unwrap().is_empty(), "{path}");
    }

    // Another tenant naming acme's graph gets what an unknown graph gets:
    // an empty listing, and the nodes are asked for its own tenant only.
    let (status, _, theirs) = send(&n1, "GET", &cluster, &admin("globex"), None).await;
    assert_eq!(status, StatusCode::OK, "{theirs}");
    assert_eq!(listed(&theirs), vec![], "{theirs}");
    let unknown = "/v1/backups?scope=cluster&graph_id=g_00000000000000000000000000000000";
    let (_, _, none) = send(&n1, "GET", unknown, &admin("globex"), None).await;
    assert_eq!(theirs, none);
    let asked = asked.lock().unwrap().clone();
    assert_eq!(asked.len(), 2, "{asked:?}");
    assert!(
        asked.iter().all(|path| path.contains("tenant=globex")),
        "{asked:?}"
    );
}

#[tokio::test]
async fn the_internal_route_checks_its_query() {
    let plane = MemoryControlPlane::new();
    let b0 = TempDir::new("internal-n0");
    let n0 = backup_node(&plane, "n0", Some(&b0), false).await;
    let bare = backup_node(&plane, "n1", None, false).await;
    let ask = |node: &Node, path: &str| {
        let request = axum::http::Request::get(path.to_owned())
            .body(Body::empty())
            .unwrap();
        let internal = node.internal.clone();
        async move {
            let response = internal.oneshot(request).await.unwrap();
            let status = response.status();
            let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
            (status, serde_json::from_slice::<Value>(&bytes).unwrap())
        }
    };
    for path in [
        "/internal/v1/backups?other=1",
        "/internal/v1/backups?limit=0",
        "/internal/v1/backups?limit=1001",
        "/internal/v1/backups?tenant=",
    ] {
        let (status, body) = ask(&n0, path).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{path} {body}");
        assert_eq!(body["error"]["code"], "invalid_backup_listing", "{body}");
    }
    let (status, body) = ask(&bare, "/internal/v1/backups").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], "backups_disabled", "{body}");
    let (status, body) = ask(&n0, "/internal/v1/backups?tenant=acme&graph_id=g").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body, json!({"backups": [], "truncated": false}));
}

#[tokio::test]
async fn the_client_route_checks_the_scope() {
    let plane = MemoryControlPlane::new();
    let n0 = backup_node(&plane, "n0", None, false).await;
    let (status, body) = get(&n0, "/v1/backups?scope=everywhere").await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["code"], "invalid_request", "{body}");
    // In node scope a node without a backup directory refuses, as before;
    // in cluster scope it lists the others.
    let (status, body) = get(&n0, "/v1/backups?scope=node").await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let (status, body) = get(&n0, "/v1/backups?scope=cluster").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(statuses(&body), vec![pair("n0", "backups_disabled")]);
    assert_eq!(body["partial"], false, "{body}");
}

#[test]
fn internal_paths_encode_their_values() {
    let tenant = TenantId::new("acme").unwrap();
    assert_eq!(
        internal_path(&tenant, Some("g/1?x y"), 7),
        "/internal/v1/backups?limit=7&tenant=acme&graph_id=g%2F1%3Fx%20y"
    );
    assert_eq!(
        internal_path(&TenantId::local_default(), None, 100),
        "/internal/v1/backups?limit=100"
    );
}

#[test]
fn a_node_with_an_unusable_internal_url_is_unreachable() {
    let _logs = quiet_logs();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    for url in ["https://n1:7000", "http://", "http://n1:7000/path"] {
        let client = InternalClient::plain();
        let n1 = knotrel_cluster::ClusterNodeId::new("n1").unwrap();
        let part = runtime.block_on(remote_part(&client, "n0", &n1, url, "/"));
        assert_eq!(part.status, NodeStatus::Unreachable, "{url}");
    }
}

#[tokio::test]
async fn a_backup_directory_that_cannot_be_listed_fails_that_node_only() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let (b0, b1) = (TempDir::new("unlisted-n0"), TempDir::new("unlisted-n1"));
    let n0 = backup_node(&plane, "n0", Some(&b0), false).await;
    let n1 = backup_node(&plane, "n1", Some(&b1), false).await;
    let id = create(&n1, json!({"mode": "durable"})).await;
    let backup = back_up(&n1, &id).await;
    std::fs::remove_dir_all(&b0.0).unwrap();

    // The internal route answers 503 for its directory.
    let request = axum::http::Request::get("/internal/v1/backups")
        .body(Body::empty())
        .unwrap();
    let response = n0.internal.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["error"]["code"], "listing_failed", "{body}");

    // A cluster listing from n0 marks n0 failed and still lists n1's;
    // from n1, n0 is failed the same way.
    for node in [&n0, &n1] {
        let (status, body) = get(node, "/v1/backups?scope=cluster").await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(listed(&body), vec![pair(&backup, "n1")], "{body}");
        assert_eq!(body["partial"], true, "{body}");
        assert_eq!(
            statuses(&body),
            vec![pair("n0", "failed"), pair("n1", "listed")],
            "{body}"
        );
    }
}

#[tokio::test]
async fn an_unreadable_cluster_catalog_answers_503() {
    let _logs = quiet_logs();
    let plane = MemoryControlPlane::new();
    let script = Arc::new(crate::scripted_plane::ScriptedPlane::new(plane.connect()));
    let build = Build {
        plane: Some(Arc::clone(&script) as Arc<dyn knotrel_cluster::ControlPlane>),
        settings: Some(Box::new(
            crate::ClusterSettings::with_backup_discovery_for_test,
        )),
        ..Build::default()
    };
    let n0 = node_built(&plane, "n0", build).await;
    script.fail(
        "nodes",
        knotrel_cluster::ControlPlaneError::Unavailable("down".into()),
        1,
    );
    let (status, body) = get(&n0, "/v1/backups?scope=cluster").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "cluster_unavailable", "{body}");
}

/// The `nodes` of each listed backup, in order.
fn holders(body: &Value) -> Vec<Value> {
    let backups = body["backups"].as_array().unwrap();
    backups
        .iter()
        .map(|backup| backup["nodes"].clone())
        .collect()
}

#[tokio::test]
async fn a_backup_on_several_nodes_is_listed_once() {
    let plane = MemoryControlPlane::new();
    let (shared, own) = (TempDir::new("once-shared"), TempDir::new("once-own"));
    let n0 = backup_node(&plane, "n0", Some(&shared), false).await;
    let n1 = backup_node(&plane, "n1", Some(&shared), false).await;
    let n2 = backup_node(&plane, "n2", Some(&own), false).await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    let backup = back_up(&n0, &id).await;
    let path = format!("/v1/backups?scope=cluster&graph_id={id}");

    // Two nodes share it: the one that answers names itself if it has it.
    for (node, named) in [(&n0, "n0"), (&n1, "n1"), (&n2, "n0")] {
        let (_, body) = get(node, &path).await;
        assert_eq!(listed(&body), vec![pair(&backup, named)], "{body}");
        assert_eq!(holders(&body), vec![json!(["n0", "n1"])], "{body}");
        assert_eq!(body["truncated"], false, "{body}");
    }

    // Copied to the third node by hand, under a temporary name first.
    let partial = own.0.join("copy.partial");
    std::fs::create_dir_all(partial.join("segments")).unwrap();
    for entry in std::fs::read_dir(shared.0.join(&backup)).unwrap() {
        let entry = entry.unwrap();
        if entry.path().is_file() {
            std::fs::copy(entry.path(), partial.join(entry.file_name())).unwrap();
        }
    }
    for entry in std::fs::read_dir(shared.0.join(&backup).join("segments")).unwrap() {
        let entry = entry.unwrap();
        std::fs::copy(
            entry.path(),
            partial.join("segments").join(entry.file_name()),
        )
        .unwrap();
    }
    let (_, body) = get(&n2, &path).await;
    assert_eq!(holders(&body), vec![json!(["n0", "n1"])], "{body}");
    std::fs::rename(&partial, own.0.join(&backup)).unwrap();
    let (_, body) = get(&n2, &path).await;
    assert_eq!(listed(&body), vec![pair(&backup, "n2")], "{body}");
    assert_eq!(holders(&body), vec![json!(["n0", "n1", "n2"])], "{body}");
    let restore = format!("/v1/backups/{backup}/restore");
    let (status, body) = post_json(&n2.app, &restore, json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
}

/// One name, two backups: both stay. A 1.8 node sends no digest, so its
/// entry stays apart too.
#[test]
fn different_sets_with_one_name_stay_apart() {
    let entry = |digest: Option<&str>, completed_at_ms| Entry {
        completed_at_ms,
        digest: digest.map(str::to_owned),
        backup: serde_json::from_value(json!({
            "object": "backup", "backup_id": "nightly", "graph_id": "g", "tenant": null,
            "kind": "durable", "engine": "e", "checkpoint_position": "0", "end_position": "0",
            "completed_at": "2026-01-01T00:00:00Z", "writer_version": "1.9.0", "files": 1,
            "size_bytes": 1
        }))
        .unwrap(),
    };
    let part = |entries| Part {
        status: NodeStatus::Listed,
        entries,
        truncated: false,
    };
    let parts = BTreeMap::from([
        ("n0".to_owned(), part(vec![entry(Some("a"), 2)])),
        ("n1".to_owned(), part(vec![entry(Some("b"), 2)])),
        ("n2".to_owned(), part(vec![entry(None, 2)])),
        ("n3".to_owned(), part(vec![entry(Some("a"), 2)])),
    ]);
    let merged = merge("n9", parts, &TenantId::local_default(), None, 3);
    let merged = serde_json::to_value(merged).unwrap();
    assert_eq!(
        holders(&merged),
        vec![json!(["n2"]), json!(["n1"]), json!(["n0", "n3"])],
        "{merged}"
    );
    assert_eq!(merged["truncated"], false, "{merged}");
}
