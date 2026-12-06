//! The internal listener and the HTTP transport, between two cluster nodes
//! of one process on the in-memory control plane, over a local socket.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use axum::body::{Body, to_bytes};
use axum::http::Request;
use knotrel_cluster::{
    ControlPlane, DestinationMove, MemoryClient, MemoryControlPlane, TransferToken,
};
use knotrel_runtime::{LeaseClock, SystemClock};
use knotrel_storage::transfer::{CopyState, read_copy_mark};
use serde_json::{Value, json};
use tower::ServiceExt;

use super::*;
use crate::ClusterSettings;
use crate::migration::peer::HttpPeer;
use crate::migration::transfer::{CopyDriver, PeerError, TransferPeer, copy_dir};
use crate::{Lifecycle, ServerConfig};

/// A unique directory, removed on drop.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "knotrel-internal-{name}-{}-{}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        Self(dir)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// One cluster node: its service, client routes and internal routes.
struct Node {
    service: Service,
    app: Router,
    internal: Router,
    client: MemoryClient,
    _dir: TempDir,
}

fn config(
    plane: &MemoryControlPlane,
    name: &str,
    listen: &str,
    background: bool,
    dir: &TempDir,
) -> (ServerConfig, MemoryClient) {
    let client = plane.connect();
    let settings = ClusterSettings::new(
        name,
        &format!("https://{name}.example:8080"),
        listen.parse().unwrap(),
    )
    .unwrap()
    .with_control_plane_for_test(
        Arc::new(client.clone()) as Arc<dyn ControlPlane>,
        Arc::new(SystemClock) as Arc<dyn LeaseClock>,
        background,
    );
    let config = ServerConfig::default()
        .with_storage_format_upgrade(true)
        .with_data_dir(&dir.0)
        .unwrap()
        .with_cluster(settings)
        .unwrap();
    (config, client)
}

async fn node(plane: &MemoryControlPlane, name: &str) -> Node {
    let dir = TempDir::new(name);
    let (config, client) = config(plane, name, "127.0.0.1:0", false, &dir);
    let lifecycle = Lifecycle::ready();
    let service = Service::with_config(
        crate::empty_graph(&config),
        config.max_pending_jobs(),
        lifecycle.clone(),
        &config,
    );
    let app = crate::build_router_from_service(service.clone(), config.clone(), lifecycle);
    service.cluster().unwrap().join().await.unwrap();
    let internal = router(service.clone(), Arc::default());
    Node {
        service,
        app,
        internal,
        client,
        _dir: dir,
    }
}

async fn post_json(app: &Router, path: &str, body: Value) -> (StatusCode, Value) {
    let request = Request::builder()
        .method("POST")
        .uri(path)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

async fn create(node: &Node, body: Value) -> String {
    let (status, body) = post_json(&node.app, "/v1/graphs", body).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    body["id"].as_str().unwrap().to_owned()
}

async fn link(node: &Node, id: &str, source: u64) {
    let body =
        json!({"op": "link", "source": source.to_string(), "target": (source + 1).to_string()});
    let (status, body) = post_json(&node.app, &format!("/v1/graphs/{id}/operations"), body).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

/// Serves `router` on a local socket and returns its `http://` origin.
async fn serve_locally(router: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await });
    format!("http://{address}")
}

/// Opens a migration of `id` from n0 to n1 and returns its request.
async fn migration(n1: &Node, id: &str) -> TransferRequest {
    let graph = GraphId::new(id).unwrap();
    let source = ClusterNodeId::new("n0").unwrap();
    let destination = ClusterNodeId::new("n1").unwrap();
    let mv = DestinationMove::begin(&n1.client, graph.clone(), source, destination.clone())
        .await
        .unwrap();
    TransferRequest {
        graph,
        epoch: mv.epoch(),
        destination,
        token: mv.token().unwrap().expose_hex(),
    }
}

fn presented_headers(request: &TransferRequest) -> [(&'static str, String); 3] {
    [
        (EPOCH_HEADER, request.epoch.get().to_string()),
        (DESTINATION_HEADER, request.destination.as_str().to_owned()),
        (TOKEN_HEADER, request.token.clone()),
    ]
}

async fn internal(
    router: &Router,
    method: &str,
    path: &str,
    headers: &[(&str, String)],
) -> (StatusCode, Value) {
    let mut request = Request::builder().method(method).uri(path);
    for (name, value) in headers {
        request = request.header(*name, value);
    }
    let response = router
        .clone()
        .oneshot(request.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn a_durable_graph_is_copied_over_the_internal_listener() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    for source in 0..3 {
        link(&n0, &id, source * 10).await;
    }
    let request = migration(&n1, &id).await;
    let origin = serve_locally(n0.internal.clone()).await;
    let peer = Arc::new(HttpPeer::new(&format!("{origin}/"), request.clone()).unwrap());
    assert!(!format!("{peer:?}").contains(&request.token));

    let data = TempDir::new("copy");
    let mut copy = CopyDriver::create(
        copy_dir(&data.0, &id),
        &id,
        "move-1",
        Arc::clone(&peer) as Arc<dyn TransferPeer>,
    )
    .await
    .unwrap();
    // The graph had no checkpoint: opening takes one at its position.
    let caught_up = copy.catch_up().await.unwrap();
    assert_eq!(caught_up, CommitPosition::new(3));
    // Writes continue on the source; the copy reaches the final position.
    link(&n0, &id, 100).await;
    link(&n0, &id, 200).await;
    let report = copy.finish(CommitPosition::new(5)).await.unwrap();
    assert_eq!(report.checkpoint_position, CommitPosition::new(3));
    assert_eq!(report.records, 2);
    drop(copy);
    let mark = read_copy_mark(copy_dir(&data.0, &id)).unwrap().unwrap();
    assert!(matches!(mark.state, CopyState::Published { .. }));
    // The transfer's checkpoint is served again on request, and opening
    // again pins the checkpoint the graph now has.
    assert!(!peer.checkpoint().await.unwrap().is_empty());
    assert_eq!(peer.open().await.unwrap(), CommitPosition::new(3));

    // Another token is refused, by the control plane and by the export.
    let mut forged = request.clone();
    forged.token = TransferToken::generate().unwrap().expose_hex();
    let forged_peer = HttpPeer::new(&origin, forged).unwrap();
    assert!(matches!(forged_peer.open().await, Err(PeerError::Refused)));
    assert!(matches!(
        forged_peer.checkpoint().await,
        Err(PeerError::Refused)
    ));
    // A position the export no longer holds is a gap.
    assert!(matches!(
        peer.records(CommitPosition::new(0), None, 1).await,
        Err(PeerError::Gap)
    ));
}

#[tokio::test]
async fn requests_must_present_the_migration() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let durable = create(&n0, json!({"mode": "durable"})).await;
    let request = migration(&n1, &durable).await;
    let headers = presented_headers(&request);
    let open_path = format!("/internal/v1/transfers/{durable}");

    // Each header is required.
    for missing in 0..3 {
        let partial: Vec<_> = headers
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != missing)
            .map(|(_, header)| header.clone())
            .collect();
        let (status, body) = internal(&n0.internal, "POST", &open_path, &partial).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
        assert_eq!(body["error"]["code"], "invalid_transfer_request");
    }
    let (status, _) = internal(
        &n0.internal,
        "POST",
        "/internal/v1/transfers/default",
        &headers,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    // Records need a position.
    let (status, body) = internal(
        &n0.internal,
        "GET",
        &format!("{open_path}/records"),
        &headers,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"]["code"], "invalid_transfer_request");

    // The destination does not serve the graph.
    let (status, body) = internal(&n1.internal, "POST", &open_path, &headers).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], "graph_not_served");

    // Only a durable graph's log is transferred.
    let memory = create(&n0, json!({})).await;
    let memory_request = migration(&n1, &memory).await;
    let (status, body) = internal(
        &n0.internal,
        "POST",
        &format!("/internal/v1/transfers/{memory}"),
        &presented_headers(&memory_request),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["error"]["code"], "graph_not_durable");

    // The control plane cannot check the request.
    n0.client.set_reachable(false);
    let (status, body) = internal(&n0.internal, "POST", &open_path, &headers).await;
    n0.client.set_reachable(true);
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["error"]["code"], "transfer_unavailable");

    // Opened, then served.
    let (status, body) = internal(&n0.internal, "POST", &open_path, &headers).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["checkpoint_position"], "0");
    let (status, _) = internal(
        &n0.internal,
        "GET",
        &format!("{open_path}/records?after=0&up_to=0"),
        &headers,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    drop(n0.service);
}

#[tokio::test]
async fn a_server_without_cluster_mode_has_no_transfers() {
    let config = ServerConfig::default();
    let service = Service::with_config(
        crate::empty_graph(&config),
        config.max_pending_jobs(),
        Lifecycle::ready(),
        &config,
    );
    // Nothing starts without cluster mode.
    start(&service, Arc::default(), &config);
    let headers = [
        (EPOCH_HEADER, "1".to_owned()),
        (DESTINATION_HEADER, "n1".to_owned()),
        (TOKEN_HEADER, "00".to_owned()),
    ];
    let (status, body) = internal(
        &router(service, Arc::default()),
        "POST",
        "/internal/v1/transfers/g_1",
        &headers,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
}

#[tokio::test]
async fn the_listener_binds_its_address_or_retries() {
    let plane = MemoryControlPlane::new();
    // Taken by another socket: the bind fails and is retried.
    let taken = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = taken.local_addr().unwrap().to_string();
    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let free_address = free.local_addr().unwrap().to_string();
    drop(free);
    for listen in [address.as_str(), free_address.as_str()] {
        let dir = TempDir::new("bind");
        let (config, _client) = config(&plane, "n0", listen, true, &dir);
        let service = Service::with_config(
            crate::empty_graph(&config),
            config.max_pending_jobs(),
            Lifecycle::ready(),
            &config,
        );
        start(&service, Arc::default(), &config);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // The free address now answers on the internal routes only.
    let peer = HttpPeer::new(
        &format!("http://{free_address}"),
        TransferRequest {
            graph: GraphId::new("g_1").unwrap(),
            epoch: Epoch::new(1),
            destination: ClusterNodeId::new("n1").unwrap(),
            token: "00".into(),
        },
    )
    .unwrap();
    assert!(matches!(peer.open().await, Err(PeerError::Refused)));
    drop(taken);
}

#[tokio::test]
async fn the_transport_reports_what_went_wrong() {
    let request = TransferRequest {
        graph: GraphId::new("g_1").unwrap(),
        epoch: Epoch::new(1),
        destination: ClusterNodeId::new("n1").unwrap(),
        token: "00".into(),
    };
    for url in [
        "https://n0.internal:7000",
        "http://",
        "http://n0/path",
        "n0:7000",
    ] {
        assert!(
            matches!(
                HttpPeer::new(url, request.clone()),
                Err(PeerError::Unavailable(_))
            ),
            "{url}"
        );
    }

    // Nothing listens.
    let free = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let closed = format!("http://{}", free.local_addr().unwrap());
    drop(free);
    let peer = HttpPeer::new(&closed, request.clone()).unwrap();
    assert!(matches!(peer.open().await, Err(PeerError::Unavailable(_))));
    // A token that cannot be a header value, and a source that hangs up.
    let mut garbled = request.clone();
    garbled.token = "bad\ntoken".into();
    let hang_up = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", hang_up.local_addr().unwrap());
    tokio::spawn(async move {
        for _ in 0..2 {
            drop(hang_up.accept().await);
        }
    });
    let peer = HttpPeer::new(&origin, garbled).unwrap();
    assert!(matches!(peer.open().await, Err(PeerError::Unavailable(_))));
    let peer = HttpPeer::new(&origin, request.clone()).unwrap();
    assert!(matches!(peer.open().await, Err(PeerError::Unavailable(_))));
    // A graph identifier is one path segment, percent-encoded.
    let mut spaced = request.clone();
    spaced.graph = GraphId::new("a b/c").unwrap();
    let echo = Router::new().route(
        OPEN_ROUTE,
        post(|Path(graph_id): Path<String>| async move {
            axum::Json(json!({"checkpoint_position": graph_id.len().to_string()}))
        }),
    );
    let origin = serve_locally(echo).await;
    let peer = HttpPeer::new(&origin, spaced).unwrap();
    assert_eq!(peer.open().await.unwrap(), CommitPosition::new(5));

    // Something answers, but not as a source does.
    let odd = Router::new()
        .route(OPEN_ROUTE, post(|| async { "not json" }))
        .route(
            CHECKPOINT_ROUTE,
            get(|| async { Refusal::new(StatusCode::CONFLICT, "no_checkpoint", "later") }),
        )
        .route(
            RECORDS_ROUTE,
            get(|| async { (StatusCode::IM_A_TEAPOT, "?") }),
        );
    let origin = serve_locally(odd).await;
    let peer = HttpPeer::new(&origin, request.clone()).unwrap();
    assert!(matches!(peer.open().await, Err(PeerError::Unavailable(_))));
    assert!(matches!(
        peer.checkpoint().await,
        Err(PeerError::NoCheckpoint)
    ));
    assert!(matches!(
        peer.records(CommitPosition::new(0), Some(CommitPosition::new(1)), 1)
            .await,
        Err(PeerError::Unavailable(_))
    ));

    // A source that never answers.
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("http://{}", silent.local_addr().unwrap());
    let peer = HttpPeer::new(&origin, request)
        .unwrap()
        .with_timeout(Duration::from_millis(50));
    assert!(matches!(
        peer.open().await,
        Err(PeerError::Unavailable(reason)) if reason.contains("within 50 ms")
    ));
    drop(silent);
}

#[test]
fn every_export_error_has_a_status() {
    for (error, status) in [
        (ExportError::Refused, StatusCode::FORBIDDEN),
        (ExportError::NoCheckpoint, StatusCode::CONFLICT),
        (
            ExportError::Gap {
                requested: CommitPosition::new(1),
                available: CommitPosition::new(2),
            },
            StatusCode::CONFLICT,
        ),
        (ExportError::Stopped, StatusCode::SERVICE_UNAVAILABLE),
    ] {
        assert_eq!(Refusal::from(error).into_response().status(), status);
    }
}

#[test]
fn the_listener_needs_a_tokio_runtime() {
    let plane = MemoryControlPlane::new();
    let dir = TempDir::new("no-runtime");
    let (config, _client) = config(&plane, "n0", "127.0.0.1:0", true, &dir);
    let service = Service::with_config(
        crate::empty_graph(&config),
        config.max_pending_jobs(),
        Lifecycle::ready(),
        &config,
    );
    // Outside a Tokio runtime nothing is spawned.
    start(&service, Arc::default(), &config);
}
