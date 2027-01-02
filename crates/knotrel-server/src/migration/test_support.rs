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
    /// Renews the lease of a node without background tasks every second,
    /// as [`keep_lease`] does, in the runtime the node is built in: a
    /// [`Process`]'s renewal stops with its crash. A node that runs for
    /// long needs it (see [`keep_lease`]), unless the test queues faults on
    /// its connection, which a renewal could take.
    pub(crate) keep_lease: bool,
    /// The data directory, to build the node again on it after a crash; a
    /// new one if `None`.
    pub(crate) dir: Option<Arc<TempDir>>,
    /// The node's control plane, in place of its own in-memory client
    /// (for example a [`crate::scripted_plane::ScriptedPlane`]).
    pub(crate) plane: Option<Arc<dyn ControlPlane>>,
    /// The node's lease clock (for example a [`TripClock`]), in place of
    /// the system clock.
    pub(crate) clock: Option<Arc<dyn LeaseClock>>,
    /// How often the node's open exports check their move besides the
    /// checks on every change to their graph: [`NO_EXPORT_CHECK`] if
    /// `None`, so an export a test sees closed was closed by the watch.
    pub(crate) check_every: Option<Duration>,
    /// The client URL the node advertises, in place of
    /// `https://<name>.example:8080`.
    pub(crate) advertise: Option<String>,
    /// Internal mutual TLS with the fixture certificate `cert` (see
    /// [`crate::internal::tls::test_certs`]) under the CA `ca`, the node's
    /// internal URL at `https://<host>:<port>`, etcd authentication on, and
    /// its client connecting every peer at 127.0.0.1.
    pub(crate) mutual: Option<Mutual>,
}

/// How a test node runs internal mutual TLS ([`Build::mutual`]).
#[derive(Clone, Debug)]
pub(crate) struct Mutual {
    /// The CA bundle, certificate and key files.
    pub(crate) files: crate::internal::tls::TlsFiles,
    /// The host of the node's internal URL.
    pub(crate) host: &'static str,
}

impl Mutual {
    /// `n<i>`'s own fixture certificate, for host `n<i>.knotrel.test`.
    pub(crate) fn node(name: &'static str) -> Self {
        let host = match name {
            "n1" => "n1.knotrel.test",
            "n2" => "n2.knotrel.test",
            "n3" => "n3.knotrel.test",
            other => panic!("no fixture certificate for {other}"),
        };
        Self {
            files: crate::internal::tls::test_certs::files("ca", name),
            host,
        }
    }

    /// Applies these settings to `settings` for a listener on `port`.
    pub(crate) fn apply(&self, settings: ClusterSettings, port: u16) -> ClusterSettings {
        let files = self.files.clone();
        settings
            .with_etcd_auth(crate::EtcdAuthMode::Password, Some(password_file()))
            .unwrap()
            .with_internal_mutual_tls(files.ca, files.cert, files.key)
            .unwrap()
            .with_internal_advertise_url(&format!("https://{}:{port}", self.host))
            .unwrap()
            .with_internal_loopback_for_test()
    }
}

/// A password file for test nodes with etcd authentication (the in-memory
/// control plane does not check it).
pub(crate) fn password_file() -> PathBuf {
    // Written once: tests of one process share it.
    static WRITTEN: std::sync::OnceLock<PathBuf> = std::sync::OnceLock::new();
    let written = WRITTEN.get_or_init(|| {
        let name = format!("knotrel-test-etcd-password-{}", std::process::id());
        let path = std::env::temp_dir().join(name);
        std::fs::write(&path, "secret\n").unwrap();
        path
    });
    written.clone()
}

/// The safety-net check interval of a test node's exports by default: an
/// hour, longer than any test.
pub(crate) const NO_EXPORT_CHECK: Duration = Duration::from_secs(3600);

/// The configuration of node `name` on `plane` with the data directory
/// `dir`, built as `build` says (its `dir` and `listening` are not used),
/// and the node's client.
pub(crate) fn config_with(
    plane: &MemoryControlPlane,
    name: &str,
    listen: &str,
    dir: &TempDir,
    build: Build,
) -> (ServerConfig, MemoryClient) {
    let client = plane.connect();
    let advertise = build
        .advertise
        .clone()
        .unwrap_or_else(|| format!("https://{name}.example:8080"));
    let settings = ClusterSettings::new(name, &advertise, listen.parse().unwrap())
        .unwrap()
        .with_control_plane_for_test(
            build
                .plane
                .unwrap_or_else(|| Arc::new(client.clone()) as Arc<dyn ControlPlane>),
            build
                .clock
                .unwrap_or_else(|| Arc::new(SystemClock) as Arc<dyn LeaseClock>),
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

/// A URL that refuses connections for as long as the returned socket lives:
/// the socket holds the port, bound and not listening, so no other test can
/// take it while the test that refuses on it runs.
pub(crate) fn refused() -> (tokio::net::TcpSocket, String) {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let url = format!("http://{}", socket.local_addr().unwrap());
    (socket, url)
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
    let check_every = build.check_every.unwrap_or(NO_EXPORT_CHECK);
    let renews = build.keep_lease;
    if let Some(mutual) = build.mutual.take() {
        let port = socket
            .as_ref()
            .map_or(1, |socket| socket.local_addr().unwrap().port());
        let then = build.settings.take();
        build.settings = Some(Box::new(move |settings| {
            let settings = mutual.apply(settings, port);
            match then {
                Some(configure) => configure(settings),
                None => settings,
            }
        }));
    }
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
    if renews {
        renew_every_second(service.cluster().unwrap().clone());
    }
    let exports = Arc::new(Exports::with_check_every(check_every));
    let internal = router(
        service.clone(),
        Arc::clone(&exports),
        config.persistence().cloned(),
        config.backup_share().cloned(),
        config
            .cluster()
            .is_some_and(crate::ClusterSettings::backup_discovery),
    );
    if let Some(socket) = socket {
        // This socket has the node's address, so the node's own listener
        // cannot open: the test serves the internal routes in its place.
        service.cluster().unwrap().listens_internally(true);
        socket.set_nonblocking(true).unwrap();
        let listener = tokio::net::TcpListener::from_std(socket).unwrap();
        let routes = internal.clone();
        match service.cluster().unwrap().internal_tls().cloned() {
            Some(tls) => {
                tokio::spawn(crate::internal::server::serve(listener, routes, tls));
            }
            None => {
                tokio::spawn(async move { axum::serve(listener, routes).await });
            }
        }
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

/// `GET path` on `app`: the status and JSON body.
pub(crate) async fn get_json(app: &Router, path: &str) -> (StatusCode, Value) {
    let request = Request::builder().uri(path).body(Body::empty()).unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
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

/// A lease clock that jumps an hour ahead at its `n`-th reading after
/// [`TripClock::arm`], so a test can let a node's lease deadline pass at
/// any point of a request (between the sync of a write and its answer, for
/// example). It never goes backwards.
#[derive(Debug)]
pub(crate) struct TripClock {
    calls: AtomicU64,
    trip_at: AtomicU64,
    hours: AtomicU64,
}

impl TripClock {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicU64::new(0),
            trip_at: AtomicU64::new(u64::MAX),
            hours: AtomicU64::new(0),
        })
    }

    /// Jumps at the `n`-th reading from now (the first is 0).
    pub(crate) fn arm(&self, n: u64) {
        self.calls.store(0, Ordering::SeqCst);
        self.trip_at.store(n, Ordering::SeqCst);
    }

    /// Disarms the clock; whether it jumped since [`Self::arm`].
    pub(crate) fn disarm(&self) -> bool {
        self.trip_at.swap(u64::MAX, Ordering::SeqCst) == u64::MAX
    }
}

impl LeaseClock for TripClock {
    fn now(&self) -> std::time::Instant {
        let call = self.calls.fetch_add(1, Ordering::SeqCst);
        if call >= self.trip_at.load(Ordering::SeqCst) {
            self.trip_at.store(u64::MAX, Ordering::SeqCst);
            self.hours.fetch_add(1, Ordering::SeqCst);
        }
        std::time::Instant::now() + Duration::from_secs(3600 * self.hours.load(Ordering::SeqCst))
    }
}

/// Renews the lease of `node`, which runs without background tasks, every
/// second until the test ends or the returned task is aborted, as its
/// background tasks would. A test that keeps such a node for long needs it:
/// an unrenewed lease runs out after about nine seconds (10 s, less the
/// drift margin), and the node then serves none of its graphs, creates
/// none and claims none, which a slow machine reaches. A renewal takes a
/// fault queued on the node's connection: stop it before queuing one.
pub(crate) fn keep_lease(node: &Node) -> tokio::task::JoinHandle<()> {
    renew_every_second(node.cluster().clone())
}

/// Renews `cluster`'s lease every second, in a task of the current runtime.
fn renew_every_second(cluster: crate::cluster::ClusterNode) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let _ = cluster.renew().await;
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    })
}

/// How long [`eventually`] waits, by the wall clock: longer than any wait
/// of a test takes on a loaded runner. A node waited on for that long needs
/// its lease kept ([`keep_lease`]).
const EVENTUALLY: Duration = Duration::from_secs(20);

/// Waits until `condition` holds, for at most [`EVENTUALLY`] by the wall
/// clock however slowly the runner checks it.
pub(crate) async fn eventually(mut condition: impl AsyncFnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + EVENTUALLY;
    while !condition().await {
        let in_time = tokio::time::Instant::now() < deadline;
        assert!(in_time, "the condition did not hold within {EVENTUALLY:?}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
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
    build: Box<dyn Fn() -> Build + Send + Sync>,
    dir: Arc<TempDir>,
    runtime: Option<tokio::runtime::Runtime>,
    node: Option<Node>,
}

impl Process {
    /// Starts node `name` on `plane`, built as `build` says.
    pub(crate) async fn start(
        plane: &MemoryControlPlane,
        name: &'static str,
        build: impl Fn() -> Build + Send + Sync + 'static,
    ) -> Self {
        let mut process = Self {
            plane: plane.clone(),
            name,
            build: Box::new(build),
            dir: Arc::new(TempDir::new(name)),
            runtime: None,
            node: None,
        };
        process.boot().await;
        process
    }

    /// The process's data directory.
    pub(crate) fn dir(&self) -> Arc<TempDir> {
        Arc::clone(&self.dir)
    }

    /// The running node.
    pub(crate) fn node(&self) -> &Node {
        self.node.as_ref().expect("the process is running")
    }

    /// Runs `task` in the running process: a crash ends it, and the tasks it
    /// started.
    pub(crate) fn spawn<T: Send + 'static>(
        &self,
        task: impl Future<Output = T> + Send + 'static,
    ) -> tokio::task::JoinHandle<T> {
        let runtime = self.runtime.as_ref().expect("the process is running");
        runtime.spawn(task)
    }

    /// The node, unless it crashed.
    pub(crate) fn running(&self) -> Option<&Node> {
        self.node.as_ref()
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

    /// Starts a node named `name` on this process's data directory after
    /// [`Self::crash`], as an operator attaching a lost node's volume to
    /// another node would.
    pub(crate) async fn restart_as(&mut self, name: &'static str) {
        self.name = name;
        self.restart().await;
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

// ----- Feeders of source_managed graphs ---------------------------------------

/// An answer: its status, two headers and its body.
pub(crate) struct Reply {
    pub(crate) status: StatusCode,
    pub(crate) instance: Option<String>,
    pub(crate) version: Option<String>,
    pub(crate) body: Value,
}

impl Reply {
    pub(crate) fn code(&self) -> &str {
        self.body["error"]["code"]
            .as_str()
            .or(self.body["code"].as_str())
            .unwrap_or_default()
    }
}

/// Sends `method path` with an optional JSON body and instance header.
pub(crate) async fn send(
    node: &Node,
    method: &str,
    path: &str,
    instance: Option<&str>,
    body: Option<Value>,
) -> Reply {
    let mut request = Request::builder().method(method).uri(path);
    if let Some(instance) = instance {
        request = request.header("x-knotrel-instance-id", instance);
    }
    let request = match body {
        Some(body) => request
            .header("content-type", "application/json")
            .body(Body::from(body.to_string())),
        None => request.body(Body::empty()),
    }
    .unwrap();
    let response = node.app.clone().oneshot(request).await.unwrap();
    let header = |name: &str| {
        response
            .headers()
            .get(name)
            .map(|value| value.to_str().unwrap().to_owned())
    };
    let (instance, version) = (
        header("x-knotrel-instance-id"),
        header("x-knotrel-state-version"),
    );
    let status = response.status();
    let bytes = to_bytes(response.into_body(), 1 << 20).await.unwrap();
    Reply {
        status,
        instance,
        version,
        body: serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    }
}

/// The feeder of graph `id` on one node, of server instance `instance`.
pub(crate) struct Feeder<'a> {
    pub(crate) node: &'a Node,
    pub(crate) id: &'a str,
    pub(crate) instance: String,
}

impl<'a> Feeder<'a> {
    /// The feeder of `id` on `node`, with the node's instance.
    pub(crate) async fn on(node: &'a Node, id: &'a str) -> Self {
        let stats = send(node, "GET", &format!("/v1/graphs/{id}/stats"), None, None).await;
        let instance = stats.instance.expect("an instance header");
        Self { node, id, instance }
    }

    async fn post(&self, route: &str, mut body: Value) -> Reply {
        body["instance_id"] = self.instance.as_str().into();
        body["feeder_session_id"] = "feeder-1".into();
        body["feeder_epoch"] = 1.into();
        let path = format!("/v1/graphs/{}/feeder/{route}", self.id);
        send(self.node, "POST", &path, Some(&self.instance), Some(body)).await
    }

    pub(crate) async fn session(&self) -> Reply {
        self.post("session", json!({"lease_duration_ms": 30_000}))
            .await
    }

    pub(crate) async fn heartbeat(&self) -> Reply {
        self.post("heartbeat", json!({})).await
    }

    pub(crate) async fn import(&self) -> Reply {
        self.post(
            "import",
            json!({"graph_id": self.id, "mode": "create_only", "source_id": "source-1",
                   "source_epoch": "epoch-1", "source_position": "pos-10",
                   "nodes": ["1", "2", "3", "4"], "edges": [{"source": "1", "target": "2"}]}),
        )
        .await
    }

    /// Event `n` (from 1): links `n + 1` to `n + 2`, at `pos-{10 + n}`.
    pub(crate) async fn event(&self, n: u64) -> Reply {
        let (source, target) = ((n + 1).to_string(), (n + 2).to_string());
        self.post(
            "events",
            json!({"graph_id": self.id, "generation": 1, "source_id": "source-1",
                   "source_epoch": "epoch-1",
                   "events": [{"event_id": format!("e-{n}"), "delivery_sequence": n,
                               "prev_delivery_sequence": n - 1,
                               "source_position": format!("pos-{}", 10 + n),
                               "prev_source_position": format!("pos-{}", 9 + n),
                               "op": "link", "source": source, "target": target}]}),
        )
        .await
    }

    /// A barrier after event `n`.
    pub(crate) async fn barrier(&self, n: u64) -> Reply {
        self.post(
            "barrier",
            json!({"graph_id": self.id, "generation": 1, "barrier_delivery_sequence": n,
                   "barrier_source_position": format!("pos-{}", 10 + n)}),
        )
        .await
    }

    pub(crate) async fn gap(&self) -> Reply {
        self.post(
            "gap",
            json!({"graph_id": self.id, "generation": 1, "failed_delivery_sequence": 9,
                   "reason": "unrecoverable gap"}),
        )
        .await
    }
}

/// `GET /v1/graphs/{id}/stats` on `node`.
pub(crate) async fn stats(node: &Node, id: &str) -> Reply {
    send(node, "GET", &format!("/v1/graphs/{id}/stats"), None, None).await
}

/// A `source_managed` graph on `node`, fed up to event `events` and
/// synchronized.
pub(crate) async fn fed(node: &Node, events: u64) -> String {
    let id = create(node, json!({"mode": "source_managed"})).await;
    let feeder = Feeder::on(node, &id).await;
    assert_eq!(feeder.session().await.status, StatusCode::OK);
    assert_eq!(feeder.import().await.status, StatusCode::CREATED);
    for n in 1..=events {
        let reply = feeder.event(n).await;
        assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
    }
    let barrier = feeder.barrier(events).await;
    assert_eq!(barrier.body["result"], "synchronized", "{}", barrier.body);
    id
}
