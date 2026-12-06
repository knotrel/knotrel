//! Test support for the migration modules: cluster nodes of one process
//! on the in-memory control plane, and requests to their routes.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use knotrel_cluster::{
    ClusterNodeId, ControlPlane, DestinationMove, GraphId, MemoryClient, MemoryControlPlane,
    TransferRequest,
};
use knotrel_runtime::{LeaseClock, SystemClock};
use serde_json::{Value, json};
use tower::ServiceExt;

use super::listener::{DESTINATION_HEADER, EPOCH_HEADER, TOKEN_HEADER, router};
use super::transfer::Exports;
use crate::service::Service;
use crate::{ClusterSettings, Lifecycle, ServerConfig};

/// A unique directory, removed on drop.
pub(crate) struct TempDir(pub(crate) PathBuf);

impl TempDir {
    pub(crate) fn new(name: &str) -> Self {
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
pub(crate) struct Node {
    pub(crate) service: Service,
    pub(crate) config: ServerConfig,
    pub(crate) app: Router,
    pub(crate) internal: Router,
    pub(crate) client: MemoryClient,
    pub(crate) exports: Arc<Exports>,
    _dir: Arc<TempDir>,
}

impl Node {
    /// The node's cluster membership.
    pub(crate) fn cluster(&self) -> &crate::cluster::ClusterNode {
        self.service.cluster().unwrap()
    }
}

pub(crate) fn config(
    plane: &MemoryControlPlane,
    name: &str,
    listen: &str,
    background: bool,
    dir: &TempDir,
) -> (ServerConfig, MemoryClient) {
    let build = Build {
        background,
        ..Build::default()
    };
    config_with(plane, name, listen, dir, build)
}

/// How a test node differs from the default one.
#[derive(Default)]
pub(crate) struct Build {
    /// Changes the cluster settings.
    pub(crate) settings: Option<Box<dyn FnOnce(ClusterSettings) -> ClusterSettings + Send>>,
    /// Changes the server configuration (cluster mode is added after).
    pub(crate) server: Option<Box<dyn FnOnce(ServerConfig) -> ServerConfig + Send>>,
    /// Serves the internal routes at the registered internal URL.
    pub(crate) listening: bool,
    /// Runs the node's background tasks (lease renewal, recovery).
    pub(crate) background: bool,
    /// The data directory, to build the node again on it after a crash; a
    /// new one if `None`.
    pub(crate) dir: Option<Arc<TempDir>>,
    /// The node's control plane, in place of its own in-memory client
    /// (for example a [`crate::scripted_plane::ScriptedPlane`]).
    pub(crate) plane: Option<Arc<dyn ControlPlane>>,
}

fn config_with(
    plane: &MemoryControlPlane,
    name: &str,
    listen: &str,
    dir: &TempDir,
    build: Build,
) -> (ServerConfig, MemoryClient) {
    let client = plane.connect();
    let settings = ClusterSettings::new(
        name,
        &format!("https://{name}.example:8080"),
        listen.parse().unwrap(),
    )
    .unwrap()
    .with_control_plane_for_test(
        build
            .plane
            .unwrap_or_else(|| Arc::new(client.clone()) as Arc<dyn ControlPlane>),
        Arc::new(SystemClock) as Arc<dyn LeaseClock>,
        build.background,
    );
    let settings = match build.settings {
        Some(configure) => configure(settings),
        None => settings,
    };
    let config = ServerConfig::default()
        .with_storage_format_upgrade(true)
        .with_data_dir(&dir.0)
        .unwrap();
    let config = match build.server {
        Some(configure) => configure(config),
        None => config,
    };
    (config.with_cluster(settings).unwrap(), client)
}

pub(crate) async fn node(plane: &MemoryControlPlane, name: &str) -> Node {
    node_built(plane, name, Build::default()).await
}

/// A node whose cluster settings `configure` changes.
pub(crate) async fn node_with(
    plane: &MemoryControlPlane,
    name: &str,
    configure: impl FnOnce(ClusterSettings) -> ClusterSettings + Send + 'static,
) -> Node {
    let build = Build {
        settings: Some(Box::new(configure)),
        ..Build::default()
    };
    node_built(plane, name, build).await
}

/// A node that serves its internal routes at its registered internal URL.
pub(crate) async fn listening(plane: &MemoryControlPlane, name: &str) -> Node {
    let build = Build {
        listening: true,
        ..Build::default()
    };
    node_built(plane, name, build).await
}

/// A node built as `build` says.
pub(crate) async fn node_built(plane: &MemoryControlPlane, name: &str, mut build: Build) -> Node {
    let dir = build
        .dir
        .take()
        .unwrap_or_else(|| Arc::new(TempDir::new(name)));
    let socket = build
        .listening
        .then(|| std::net::TcpListener::bind("127.0.0.1:0").unwrap());
    let listen = socket.as_ref().map_or_else(
        || "127.0.0.1:0".to_owned(),
        |socket| socket.local_addr().unwrap().to_string(),
    );
    let (config, client) = config_with(plane, name, &listen, &dir, build);
    let lifecycle = Lifecycle::ready();
    let service = Service::with_config(
        crate::empty_graph(&config),
        config.max_pending_jobs(),
        lifecycle.clone(),
        &config,
    );
    let app = crate::build_router_from_service(service.clone(), config.clone(), lifecycle);
    service.cluster().unwrap().join().await.unwrap();
    let exports = Arc::<Exports>::default();
    let internal = router(
        service.clone(),
        Arc::clone(&exports),
        config.persistence().cloned(),
    );
    if let Some(socket) = socket {
        socket.set_nonblocking(true).unwrap();
        let listener = tokio::net::TcpListener::from_std(socket).unwrap();
        let routes = internal.clone();
        tokio::spawn(async move { axum::serve(listener, routes).await });
    }
    Node {
        service,
        config,
        app,
        internal,
        client,
        exports,
        _dir: dir,
    }
}

pub(crate) async fn post_json(app: &Router, path: &str, body: Value) -> (StatusCode, Value) {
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

pub(crate) async fn create(node: &Node, body: Value) -> String {
    let (status, body) = post_json(&node.app, "/v1/graphs", body).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    body["id"].as_str().unwrap().to_owned()
}

pub(crate) async fn link(node: &Node, id: &str, source: u64) {
    let body =
        json!({"op": "link", "source": source.to_string(), "target": (source + 1).to_string()});
    let (status, body) = post_json(&node.app, &format!("/v1/graphs/{id}/operations"), body).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

/// Serves `router` on a local socket and returns its `http://` origin.
pub(crate) async fn serve_locally(router: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, router).await });
    format!("http://{address}")
}

/// Opens a migration of `id` from n0 to n1 and returns its request.
pub(crate) async fn migration(n1: &Node, id: &str) -> TransferRequest {
    begin(n1, id).await.1
}

/// Opens a migration of `id` from n0 to n1: the destination's move and the
/// request it presents.
pub(crate) async fn begin(n1: &Node, id: &str) -> (DestinationMove, TransferRequest) {
    let graph = GraphId::new(id).unwrap();
    let source = ClusterNodeId::new("n0").unwrap();
    let destination = ClusterNodeId::new("n1").unwrap();
    let mv = DestinationMove::begin(&n1.client, graph.clone(), source, destination.clone())
        .await
        .unwrap();
    let request = TransferRequest {
        graph,
        epoch: mv.epoch(),
        destination,
        token: mv.token().unwrap().expose_hex(),
    };
    (mv, request)
}

/// Sends a link operation to `id` on `node`: its status, `Retry-After`
/// header and body.
pub(crate) async fn try_link(
    node: &Node,
    id: &str,
    source: u64,
) -> (StatusCode, Option<String>, Value) {
    let body =
        json!({"op": "link", "source": source.to_string(), "target": (source + 1).to_string()});
    let request = Request::builder()
        .method("POST")
        .uri(format!("/v1/graphs/{id}/operations"))
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = node.app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let retry_after = response
        .headers()
        .get(axum::http::header::RETRY_AFTER)
        .map(|value| value.to_str().unwrap().to_owned());
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (
        status,
        retry_after,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// Renews the lease of `node`, which runs without background tasks, every
/// second until the test ends, as its background tasks would. A test that
/// keeps such a node for long needs it: an unrenewed lease runs out after
/// about nine seconds (10 s, less the drift margin), and the node then
/// serves none of its graphs, which a slow machine reaches.
pub(crate) fn keep_lease(node: &Node) {
    let cluster = node.cluster().clone();
    tokio::spawn(async move {
        loop {
            let _ = cluster.renew().await;
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
}

/// Waits, up to five seconds, until `condition` holds.
pub(crate) async fn eventually(mut condition: impl AsyncFnMut() -> bool) {
    for _ in 0..500 {
        if condition().await {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("the condition did not hold within five seconds");
}

pub(crate) fn presented_headers(request: &TransferRequest) -> [(&'static str, String); 3] {
    [
        (EPOCH_HEADER, request.epoch.get().to_string()),
        (DESTINATION_HEADER, request.destination.as_str().to_owned()),
        (TOKEN_HEADER, request.token.clone()),
    ]
}

pub(crate) async fn internal(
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

/// A node run in a Tokio runtime of its own, which a test crashes and
/// restarts at a chosen step: the deterministic harness of the crash tests.
///
/// [`Process::crash`] stops the runtime, which drops every task of the node
/// (its internal listener, a cutover's follow task) where it stands, drops
/// the node, and revokes its lease as the lease's expiry would: its claims
/// and registration go. [`Process::restart`] builds a node of the same name
/// on the same data directory, which joins with a new lease. Requests a
/// test sends through [`Node::app`] run in the test's runtime and end
/// before the crash.
pub(crate) struct Process {
    plane: MemoryControlPlane,
    name: &'static str,
    /// Builds the node again: its options, without the data directory.
    build: fn() -> Build,
    dir: Arc<TempDir>,
    runtime: Option<tokio::runtime::Runtime>,
    node: Option<Node>,
}

impl Process {
    /// Starts node `name` on `plane`, built as `build` says.
    pub(crate) async fn start(
        plane: &MemoryControlPlane,
        name: &'static str,
        build: fn() -> Build,
    ) -> Self {
        let mut process = Self {
            plane: plane.clone(),
            name,
            build,
            dir: Arc::new(TempDir::new(name)),
            runtime: None,
            node: None,
        };
        process.boot().await;
        process
    }

    /// The running node.
    pub(crate) fn node(&self) -> &Node {
        self.node.as_ref().expect("the process is running")
    }

    /// Builds and joins the node in a new runtime.
    async fn boot(&mut self) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let build = Build {
            dir: Some(Arc::clone(&self.dir)),
            ..(self.build)()
        };
        let (plane, name) = (self.plane.clone(), self.name);
        let node = runtime
            .spawn(async move { node_built(&plane, name, build).await })
            .await
            .unwrap();
        self.runtime = Some(runtime);
        self.node = Some(node);
    }

    /// Crashes the node (see the type's documentation).
    pub(crate) async fn crash(&mut self) {
        let id = ClusterNodeId::new(self.name).unwrap();
        let lease = self
            .plane
            .connect()
            .node(id)
            .await
            .unwrap()
            .expect("a running node is registered")
            .value
            .lease;
        let runtime = self.runtime.take().expect("the process is running");
        // Waits until every task is dropped, which a runtime does only on a
        // thread that may block.
        tokio::task::spawn_blocking(move || runtime.shutdown_timeout(Duration::from_secs(10)))
            .await
            .unwrap();
        drop(self.node.take());
        self.plane.connect().revoke_lease(lease).await.unwrap();
    }

    /// Starts the node again after [`Self::crash`].
    pub(crate) async fn restart(&mut self) {
        assert!(self.node.is_none(), "crash the process first");
        self.boot().await;
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        drop(self.node.take());
        // A crashed process has no runtime left to stop.
        let runtime = self.runtime.take().into_iter();
        runtime.for_each(tokio::runtime::Runtime::shutdown_background);
    }
}
