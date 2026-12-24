//! Server nodes on control-plane layout 2 against a real three-member etcd
//! with authentication on (#409 W3): the startup checks of a layout-2
//! node, the routes that only a designated node may serve, and the
//! exclusion, which must stop the node before the operator's wait ends,
//! and planned moves and drains carried out end to end.
//!
//! Run by `scripts/etcd-layout2-check.sh`, which starts the members and
//! sets the `KNOTREL_TEST_L2_*` variables; ignored otherwise, and without
//! the variables the test returns at once (it fails instead when
//! `KNOTREL_TEST_L2_REQUIRED` is set). It resets that etcd.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use knotrel_cluster::{
    ClusterNodeId, EtcdConfig, GraphId, Layout2Operator, MemoryControlPlane, NodeSigningKey,
};
use serde_json::json;

use crate::migration::test_support::{
    Build, Node, TempDir, config_with, create, link, node_built, post_json, send,
};
use crate::{ClusterSettings, EtcdAuthMode};

const ROOT_PASSWORD: &str = "root-test-password";
const LAYOUT_ID: u64 = 9;

/// The test settings the script exports.
#[derive(Clone, Debug)]
struct Env {
    endpoints: Vec<String>,
    ca: PathBuf,
    cert: PathBuf,
    key: PathBuf,
    secrets: PathBuf,
}

impl Env {
    fn read() -> Option<Self> {
        let var = |name: &str| std::env::var(name).ok().filter(|value| !value.is_empty());
        let settings = [
            "KNOTREL_TEST_L2_ENDPOINTS",
            "KNOTREL_TEST_L2_CA",
            "KNOTREL_TEST_L2_CERT",
            "KNOTREL_TEST_L2_KEY",
        ]
        .map(var);
        assert!(
            settings.iter().all(Option::is_some) || var("KNOTREL_TEST_L2_REQUIRED").is_none(),
            "KNOTREL_TEST_L2_REQUIRED is set but the layout-2 etcd settings are missing"
        );
        let [endpoints, ca, cert, key] = settings;
        let secrets =
            std::env::temp_dir().join(format!("knotrel-server-l2-{}", std::process::id()));
        std::fs::create_dir_all(&secrets).unwrap();
        Some(Self {
            endpoints: endpoints?.split(',').map(str::to_owned).collect(),
            ca: ca?.into(),
            cert: cert?.into(),
            key: key?.into(),
            secrets,
        })
    }

    fn config(&self) -> EtcdConfig {
        let mut config = EtcdConfig::new(self.endpoints.clone(), &self.ca, &self.cert, &self.key);
        config.request_timeout = Duration::from_secs(5);
        config
    }

    fn file(&self, name: &str, contents: &[u8]) -> PathBuf {
        let path = self.secrets.join(name);
        std::fs::write(&path, contents).unwrap();
        path
    }

    async fn reset(&self) -> Layout2Operator {
        let root = self.file("root", ROOT_PASSWORD.as_bytes());
        Layout2Operator::reset(self.config(), &root, 128, LAYOUT_ID)
            .await
            .expect("resets etcd")
    }

    /// Provisions node `name`, with its signing key registered unless
    /// `keyless`; returns its password file and its key file.
    async fn provision(
        &self,
        operator: &Layout2Operator,
        name: &str,
        keyless: bool,
    ) -> (PathBuf, PathBuf) {
        let id = ClusterNodeId::new(name).unwrap();
        let pkcs8 = NodeSigningKey::generate_pkcs8().unwrap();
        let key = NodeSigningKey::from_pkcs8(id.clone(), &pkcs8).unwrap();
        let password = format!("{name}-password");
        let public = key.public_key();
        operator
            .provision(&id, &password, (!keyless).then_some(public.as_slice()))
            .await
            .expect("provisions");
        (
            self.file(&format!("{name}.password"), password.as_bytes()),
            self.file(&format!("{name}.key"), &pkcs8),
        )
    }

    /// The cluster settings of a node on this etcd, as in production.
    fn settings(
        &self,
        auth: EtcdAuthMode,
        password: PathBuf,
        key: Option<PathBuf>,
        max_txn_ops: usize,
    ) -> impl FnOnce(ClusterSettings) -> ClusterSettings + Send + 'static {
        let env = self.clone();
        move |settings| {
            let settings = settings
                .without_control_plane_for_test()
                .with_etcd(env.endpoints, env.ca, env.cert, env.key)
                .unwrap()
                .with_etcd_auth(auth, (auth != EtcdAuthMode::None).then_some(password))
                .unwrap()
                .with_etcd_max_txn_ops(max_txn_ops)
                .unwrap();
            match key {
                Some(key) => settings.with_signing_key_file(key).unwrap(),
                None => settings,
            }
        }
    }

    /// A running node `name` on layout 2.
    async fn node(&self, name: &str, password: PathBuf, key: PathBuf) -> Node {
        self.node_on(name, password, key, None).await
    }

    /// A running node `name` on layout 2, on the data directory `dir` (a
    /// new one if `None`).
    async fn node_on(
        &self,
        name: &str,
        password: PathBuf,
        key: PathBuf,
        dir: Option<Arc<TempDir>>,
    ) -> Node {
        let build = Build {
            dir,
            background: true,
            // Moves copy over the internal listener.
            listening: true,
            server: Some(Box::new(|config| config.with_metrics_enabled(true))),
            settings: Some(Box::new(self.settings(
                EtcdAuthMode::Password,
                password,
                Some(key),
                128,
            ))),
            ..Build::default()
        };
        node_built(&MemoryControlPlane::new(), name, build).await
    }

    /// [`Self::node_on`] in a runtime of its own, as a process: shutting
    /// that runtime down stops the node's background tasks, which lets its
    /// data directory go.
    async fn process(
        &self,
        name: &'static str,
        password: PathBuf,
        key: PathBuf,
        dir: Arc<TempDir>,
    ) -> (Node, tokio::runtime::Runtime) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let env = self.clone();
        let node = runtime
            .spawn(async move { env.node_on(name, password, key, Some(dir)).await })
            .await
            .unwrap();
        (node, runtime)
    }

    /// What the startup check of a node `name` built with `settings` says.
    async fn verify(
        &self,
        name: &str,
        settings: impl FnOnce(ClusterSettings) -> ClusterSettings + Send + 'static,
    ) -> Result<(), String> {
        let dir = TempDir::new(name);
        let build = Build {
            settings: Some(Box::new(settings)),
            ..Build::default()
        };
        let (config, _) = config_with(&MemoryControlPlane::new(), name, "127.0.0.1:0", &dir, build);
        config
            .verify_etcd_cluster()
            .await
            .map_err(|error| error.to_string())
    }
}

/// The value of the metric sample `series` in `node`'s exposition.
async fn metric(node: &Node, series: &str) -> Option<f64> {
    use axum::body::{Body, to_bytes};
    use tower::ServiceExt;
    let request = axum::http::Request::builder()
        .uri("/metrics")
        .body(Body::empty())
        .unwrap();
    let response = node.app.clone().oneshot(request).await.unwrap();
    let bytes = to_bytes(response.into_body(), 1 << 22).await.unwrap();
    String::from_utf8(bytes.to_vec())
        .unwrap()
        .lines()
        .find_map(|line| {
            let (name, value) = line.rsplit_once(' ')?;
            (name == series).then(|| value.parse().unwrap())
        })
}

async fn reasons(node: &Node) -> Vec<String> {
    let reply = send(node, "GET", "/ready/cluster", None, None).await;
    reply.body["reasons"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|reason| reason.as_str().map(str::to_owned))
        .collect()
}

// Ignored by default: it needs the three-member etcd of
// scripts/etcd-layout2-check.sh, which runs it with --ignored.
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn layout2_nodes_start_route_and_stop_when_excluded() {
    let Some(env) = Env::read() else {
        return;
    };
    let operator = env.reset().await;
    let (p1, k1) = env.provision(&operator, "n1", false).await;
    let (p2, k2) = env.provision(&operator, "n2", false).await;

    // Startup refusals, each naming what to fix. (A node with no etcd user
    // cannot even sign in, so it never reads the layout: the existing
    // authentication path logs etcd's refusal and the node never joins.)
    let refused = env
        .verify(
            "n1",
            env.settings(EtcdAuthMode::Password, p1.clone(), None, 128),
        )
        .await;
    assert!(
        refused
            .as_ref()
            .is_err_and(|e| e.contains("KNOTREL_CLUSTER_SIGNING_KEY_FILE")),
        "{refused:?}"
    );
    let refused = env
        .verify(
            "n1",
            env.settings(EtcdAuthMode::Password, p1.clone(), Some(k1.clone()), 200),
        )
        .await;
    assert!(
        refused.as_ref().is_err_and(|e| e.contains("below")),
        "{refused:?}"
    );
    // n1 with n2's key: a key that is not registered for it.
    let refused = env
        .verify(
            "n1",
            env.settings(EtcdAuthMode::Password, p1.clone(), Some(k2.clone()), 128),
        )
        .await;
    assert!(refused.is_err(), "{refused:?}");
    let (p4, k4) = env.provision(&operator, "n4", true).await;
    let refused = env
        .verify(
            "n4",
            env.settings(EtcdAuthMode::Password, p4, Some(k4), 128),
        )
        .await;
    assert!(
        refused
            .as_ref()
            .is_err_and(|e| e.contains("not registered")),
        "{refused:?}"
    );
    // Five provisioned nodes (n1, n2, n4 and two more) past a setting of 16,
    // which allows 4.
    for extra in ["n5", "n6"] {
        env.provision(&operator, extra, true).await;
    }
    let refused = env
        .verify(
            "n1",
            env.settings(EtcdAuthMode::Password, p1.clone(), Some(k1.clone()), 16),
        )
        .await;
    assert!(
        refused
            .as_ref()
            .is_err_and(|e| e.contains("more than the 4")),
        "{refused:?}"
    );
    let accepted = env
        .verify(
            "n1",
            env.settings(EtcdAuthMode::Password, p1.clone(), Some(k1.clone()), 128),
        )
        .await;
    assert_eq!(accepted, Ok(()));

    // Two nodes serve; each creates its graphs on itself.
    let n1_dir = Arc::new(TempDir::new("l2-n1"));
    let (n1, n1_runtime) = env.process("n1", p1, k1, Arc::clone(&n1_dir)).await;
    let n2 = env.node("n2", p2, k2).await;
    assert_eq!(n1.cluster().layout_version(), 2);
    assert!(n1.cluster().layout2());
    // Five provisioned nodes (n1, n2, n4, n5, n6) under the limit of 41.
    assert_eq!(
        metric(&n1, "knotrel_cluster_control_plane_layout").await,
        Some(2.0)
    );
    assert_eq!(
        metric(&n1, "knotrel_cluster_layout2_node_limit").await,
        Some(41.0)
    );
    assert_eq!(
        metric(&n1, "knotrel_cluster_layout2_node_margin").await,
        Some(36.0)
    );
    assert_eq!(metric(&n1, "knotrel_cluster_excluded").await, Some(0.0));
    let id = create(&n1, json!({"mode": "durable"})).await;
    let graph = GraphId::new(id.clone()).unwrap();
    let entry = n1
        .cluster()
        .plane()
        .graph(graph.clone())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(entry.value.owner.as_str(), "n1");
    let second = create(&n2, json!({"mode": "durable"})).await;
    let entry = n2
        .cluster()
        .plane()
        .graph(GraphId::new(second).unwrap())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(entry.value.owner.as_str(), "n2");

    // Only the owner changes the catalog entry; only a node drains itself.
    let path = format!("/v1/graphs/{id}");
    let patch = send(&n2, "PATCH", &path, None, Some(json!({"name": "x"}))).await;
    assert_eq!(
        patch.status,
        StatusCode::MISDIRECTED_REQUEST,
        "{:?}",
        patch.body
    );
    assert_eq!(patch.code(), "graph_not_owned");
    assert_eq!(patch.body["owner"]["node"], "n1");
    let patch = send(&n1, "PATCH", &path, None, Some(json!({"name": "x"}))).await;
    assert_eq!(patch.status, StatusCode::OK, "{:?}", patch.body);
    let delete = send(&n2, "DELETE", &path, None, None).await;
    assert_eq!(
        delete.status,
        StatusCode::MISDIRECTED_REQUEST,
        "{:?}",
        delete.body
    );
    let drain = send(&n2, "POST", "/v1/cluster/nodes/n1/drain", None, None).await;
    assert_eq!(
        drain.status,
        StatusCode::MISDIRECTED_REQUEST,
        "{:?}",
        drain.body
    );
    assert_eq!(drain.code(), "wrong_node");
    let moved = send(
        &n2,
        "POST",
        &format!("/v1/cluster/graphs/{id}/move"),
        None,
        Some(json!({"destination": "n2"})),
    )
    .await;
    assert_eq!(
        moved.status,
        StatusCode::MISDIRECTED_REQUEST,
        "{:?}",
        moved.body
    );
    assert_eq!(moved.code(), "wrong_node");
    // n1 may still be claiming the graph it created: wait until it is ready.
    let ready_by = Instant::now() + Duration::from_secs(15);
    loop {
        let causes = reasons(&n1).await;
        if causes.is_empty() {
            break;
        }
        assert!(Instant::now() < ready_by, "n1 not ready: {causes:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // The exclusion: n1 stops serving before the operator's wait ends.
    let started = Instant::now();
    let complete_at = operator
        .exclude(&ClusterNodeId::new("n1").unwrap())
        .await
        .expect("excludes");
    while !n1.cluster().excluded() {
        assert!(
            Instant::now() < complete_at,
            "n1 still serves when its exclusion completes"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let detected = started.elapsed();
    eprintln!(
        "exclusion detected after {detected:?}; the operator's wait ends after {:?}",
        complete_at.duration_since(started)
    );
    assert!(!n1.cluster().has_valid_lease());
    assert!(reasons(&n1).await.contains(&"excluded".to_owned()));
    assert_eq!(metric(&n1, "knotrel_cluster_excluded").await, Some(1.0));
    let ready = send(&n1, "GET", "/ready", None, None).await;
    assert_eq!(ready.status, StatusCode::SERVICE_UNAVAILABLE);
    let data = send(
        &n1,
        "POST",
        &format!("/v1/graphs/{id}/operations"),
        None,
        Some(json!({"op": "link", "source": "1", "target": "2"})),
    )
    .await;
    assert_ne!(data.status, StatusCode::OK, "{:?}", data.body);
    // It never joins again in this process.
    tokio::time::sleep(Duration::from_secs(4)).await;
    assert!(n1.cluster().excluded());
    assert!(!n1.cluster().has_valid_lease());
    // n2 still serves.
    assert!(reasons(&n2).await.is_empty(), "{:?}", reasons(&n2).await);

    // Adoption of the excluded node's graph from its data (ADR 0047): a
    // node started on n1's data directory is refused until the operator
    // assigns it the adoption, and nothing is written meanwhile.
    // n1's process ends: its data directory is free for another node.
    tokio::task::spawn_blocking(move || n1_runtime.shutdown_timeout(Duration::from_secs(10)))
        .await
        .unwrap();
    drop(n1);
    let (p3, k3) = env.provision(&operator, "n3", false).await;
    let n3 = env.node_on("n3", p3, k3, Some(n1_dir)).await;
    let path = format!("/v1/cluster/graphs/{id}/adopt");
    let before = n3.cluster().plane().graph(graph.clone()).await.unwrap();
    let refused = send(&n3, "POST", &path, None, None).await;
    assert_eq!(refused.status, StatusCode::CONFLICT, "{:?}", refused.body);
    assert_eq!(
        refused.code(),
        "adoption_not_assigned",
        "{:?}",
        refused.body
    );
    let message = refused.body["message"].as_str().unwrap_or_default();
    assert!(message.contains("assign"), "{message}");
    let after = n3.cluster().plane().graph(graph.clone()).await.unwrap();
    assert_eq!(after, before, "a refused adoption wrote nothing");
    operator
        .assign_adoption(&graph, &ClusterNodeId::new("n3").unwrap())
        .await
        .expect("assigns the adoption");
    let adopted = send(&n3, "POST", &path, None, None).await;
    assert_eq!(adopted.status, StatusCode::OK, "{:?}", adopted.body);
    assert_eq!(adopted.body["owner"], "n3");
    let entry = n3.cluster().plane().graph(graph).await.unwrap().unwrap();
    assert_eq!(entry.value.owner.as_str(), "n3");
}

/// Runs `knotrel-server cluster <args>` as the operator against this etcd
/// (#409 W4) and returns its output.
async fn cluster_command(env: &Env, args: &[&str]) -> Result<String, String> {
    let root = env.file("root-cli", ROOT_PASSWORD.as_bytes());
    let endpoints = env.endpoints.join(",");
    let lookup = |name: &str| match name {
        "KNOTREL_CLUSTER_ETCD_ENDPOINTS" => Some(endpoints.clone()),
        "KNOTREL_CLUSTER_ETCD_CA_FILE" => Some(env.ca.display().to_string()),
        "KNOTREL_OPERATOR_ETCD_CERT_FILE" => Some(env.cert.display().to_string()),
        "KNOTREL_OPERATOR_ETCD_KEY_FILE" => Some(env.key.display().to_string()),
        "KNOTREL_OPERATOR_ETCD_PASSWORD_FILE" => Some(root.display().to_string()),
        _ => None,
    };
    let args: Vec<String> = args.iter().map(|arg| (*arg).to_owned()).collect();
    let mut out = Vec::new();
    knotrel_cluster::run_operator_command(&args, &lookup, &mut out)
        .await
        .map_err(|error| error.to_string())?;
    let text = String::from_utf8(out).unwrap();
    eprint!("$ cluster {}\n{text}", args.join(" "));
    Ok(text)
}

/// The value of `name: value` in a command's output.
fn field<'a>(text: &'a str, name: &str) -> &'a str {
    text.lines()
        .find_map(|line| line.strip_prefix(&format!("{name}: ")))
        .unwrap_or_else(|| panic!("no {name} in {text}"))
}

/// Provisions node `name` with the operator commands, as an operator
/// would: its key with `generate-key`, then `provision`. Returns its
/// password file and its key file.
async fn provision_with_commands(env: &Env, name: &str) -> (PathBuf, PathBuf) {
    let key = env.secrets.join(format!("cli-{name}.key"));
    let stale = key.clone();
    tokio::task::spawn_blocking(move || std::fs::remove_file(stale))
        .await
        .unwrap()
        .ok();
    let generated = cluster_command(env, &["generate-key", key.to_str().unwrap()])
        .await
        .unwrap();
    let password = env.file(
        &format!("cli-{name}.password"),
        format!("{name}-password").as_bytes(),
    );
    let provisioned = cluster_command(
        env,
        &[
            "provision",
            name,
            "--password-file",
            password.to_str().unwrap(),
            "--public-key",
            field(&generated, "public_key"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(field(&provisioned, "kid"), field(&generated, "kid"));
    (password, key)
}

/// The operator commands with server nodes (#409 W4): `cluster init` on a
/// set-up cluster, nodes provisioned with `generate-key` and `provision`,
/// and the adoption of a lost owner's graph: the node started on the lost
/// owner's data is refused until `cluster assign-adoption` names it, then
/// adopts through the API.
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn operator_commands_set_up_provision_and_assign_an_adoption() {
    let Some(env) = Env::read() else {
        return;
    };
    // Layout 2 set up (a fresh `cluster init` is tested in knotrel-cluster):
    // `cluster init` again changes nothing.
    env.reset().await;
    let set_up = cluster_command(&env, &["init"]).await.unwrap();
    assert_eq!(field(&set_up, "already_set_up"), "true");
    assert_eq!(field(&set_up, "layout_id"), LAYOUT_ID.to_string());
    let (p1, k1) = provision_with_commands(&env, "n1").await;
    let n1_dir = Arc::new(TempDir::new("l2-cli-n1"));
    let (n1, n1_runtime) = env.process("n1", p1, k1, Arc::clone(&n1_dir)).await;
    assert!(n1.cluster().layout2());
    let id = create(&n1, json!({"mode": "durable"})).await;
    let graph = GraphId::new(id.clone()).unwrap();
    // n1 is lost: its process ends, and a node starts on its data.
    tokio::task::spawn_blocking(move || n1_runtime.shutdown_timeout(Duration::from_secs(10)))
        .await
        .unwrap();
    drop(n1);
    let (p3, k3) = provision_with_commands(&env, "n3").await;
    let n3 = env.node_on("n3", p3, k3, Some(n1_dir)).await;
    let path = format!("/v1/cluster/graphs/{id}/adopt");
    // Refused, and nothing written: first while n1's lease still holds its
    // claim (`adoption_refused`), then, once it lapsed, for want of the
    // operator's assignment.
    let before = n3.cluster().plane().graph(graph.clone()).await.unwrap();
    let lapsed_by = Instant::now() + Duration::from_secs(30);
    loop {
        let refused = send(&n3, "POST", &path, None, None).await;
        assert_eq!(refused.status, StatusCode::CONFLICT, "{:?}", refused.body);
        if refused.code() == "adoption_not_assigned" {
            break;
        }
        assert_eq!(refused.code(), "adoption_refused", "{:?}", refused.body);
        assert!(Instant::now() < lapsed_by, "n1's claim never lapsed");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let after = n3.cluster().plane().graph(graph.clone()).await.unwrap();
    assert_eq!(after, before, "a refused adoption wrote nothing");
    // Without --yes the command refuses; its dry run plans the exclusion
    // of n1 and the record, and writes neither.
    let unconfirmed = cluster_command(&env, &["assign-adoption", &id, "n3"])
        .await
        .unwrap_err();
    assert!(unconfirmed.contains("pass --yes"), "{unconfirmed}");
    let plan = cluster_command(&env, &["assign-adoption", &id, "n3", "--dry-run"])
        .await
        .unwrap();
    assert_eq!(field(&plan, "lost_owner"), "n1");
    assert_eq!(field(&plan, "role_to_revoke"), "knotrel-node-n1");
    let refused = send(&n3, "POST", &path, None, None).await;
    assert_eq!(
        refused.code(),
        "adoption_not_assigned",
        "{:?}",
        refused.body
    );
    // The command excludes n1, waits, then names n3.
    let started = Instant::now();
    let assigned = cluster_command(&env, &["assign-adoption", &id, "n3", "--yes"])
        .await
        .unwrap();
    assert!(started.elapsed() >= knotrel_cluster::EXCLUSION_WAIT);
    assert_eq!(field(&assigned, "lost_owner"), "n1");
    assert_eq!(field(&assigned, "excluded"), "complete");
    let adopted = send(&n3, "POST", &path, None, None).await;
    assert_eq!(adopted.status, StatusCode::OK, "{:?}", adopted.body);
    assert_eq!(adopted.body["owner"], "n3");
    let entry = n3.cluster().plane().graph(graph).await.unwrap().unwrap();
    assert_eq!(entry.value.owner.as_str(), "n3");
}

/// The owner and epoch of graph `id` in the catalog, as `node` reads it.
async fn owner(node: &Node, id: &str) -> (String, u64) {
    let graph = GraphId::new(id).unwrap();
    let entry = node.cluster().plane().graph(graph).await.unwrap().unwrap();
    (
        entry.value.owner.as_str().to_owned(),
        entry.value.epoch.get(),
    )
}

/// Waits up to `limit` for graph `id` to be owned by `name` at `epoch`.
async fn owned_by(node: &Node, id: &str, name: &str, epoch: u64, limit: Duration) {
    let deadline = Instant::now() + limit;
    loop {
        let now = owner(node, id).await;
        if now == (name.to_owned(), epoch) {
            return;
        }
        if Instant::now() >= deadline {
            let graph = GraphId::new(id).unwrap();
            let plane = node.cluster().plane();
            let request = plane.move_request(graph.clone()).await;
            let migration = plane.migration(graph).await;
            panic!(
                "{id} still at {now:?}, not ({name}, {epoch}), after {limit:?}; \
                 move request {request:?}; migration {migration:?}"
            );
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Checks that `node` serves graph `id` with the edges `sources` (each
/// `source -> source + 1`), and accepts a new write `extra -> extra + 1`.
async fn serves_with(node: &Node, id: &str, sources: &[u64], extra: u64) {
    let path = format!("/v1/graphs/{id}/operations");
    for &source in sources {
        let query = json!({
            "op": "connected",
            "source": source.to_string(),
            "target": (source + 1).to_string(),
        });
        let (status, body) = post_json(&node.app, &path, query).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(
            body["connected"], true,
            "edge {source} after the move: {body}"
        );
    }
    link(node, id, extra).await;
}

/// The state version (a durable graph's log position) and edge count of
/// graph `id` on its owner `node`.
async fn position(node: &Node, id: &str) -> (u64, u64) {
    let reply = send(node, "GET", &format!("/v1/graphs/{id}/stats"), None, None).await;
    assert_eq!(reply.status, StatusCode::OK, "{:?}", reply.body);
    let version = reply.body["state_version"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    (version, reply.body["edge_count"].as_u64().unwrap())
}

// Ignored by default: it needs the three-member etcd of
// scripts/etcd-layout2-check.sh, which runs it with --ignored.
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn layout2_a_requested_move_and_a_drain_complete() {
    let Some(env) = Env::read() else {
        return;
    };
    let operator = env.reset().await;
    let (p1, k1) = env.provision(&operator, "n1", false).await;
    let (p2, k2) = env.provision(&operator, "n2", false).await;
    let n1 = env.node("n1", p1, k1).await;
    let n2 = env.node("n2", p2, k2).await;
    let id = create(&n1, json!({"mode": "durable"})).await;
    let mut sources: Vec<u64> = (0..5).map(|i| i * 2).collect();
    for &source in &sources {
        link(&n1, &id, source).await;
    }
    assert_eq!(owner(&n1, &id).await, ("n1".to_owned(), 1));
    let before = position(&n1, &id).await;

    // A move requested on the owner, carried out by the destination.
    let moved = send(
        &n1,
        "POST",
        &format!("/v1/cluster/graphs/{id}/move"),
        None,
        Some(json!({"destination": "n2"})),
    )
    .await;
    assert_eq!(moved.status, StatusCode::ACCEPTED, "{:?}", moved.body);
    owned_by(&n1, &id, "n2", 2, Duration::from_secs(60)).await;
    // The new owner continues from P: the same position and content.
    let deadline = Instant::now() + Duration::from_secs(30);
    while send(&n2, "GET", &format!("/v1/graphs/{id}/stats"), None, None)
        .await
        .status
        != StatusCode::OK
    {
        assert!(
            Instant::now() < deadline,
            "n2 does not serve the moved graph"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(position(&n2, &id).await, before);
    serves_with(&n2, &id, &sources, 100).await;
    sources.push(100);
    assert_eq!(position(&n2, &id).await, (before.0 + 1, before.1 + 1));
    let graph = GraphId::new(id.clone()).unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while n2
        .cluster()
        .plane()
        .move_request(graph.clone())
        .await
        .unwrap()
        .is_some()
        || n2
            .cluster()
            .plane()
            .migration(graph.clone())
            .await
            .unwrap()
            .is_some()
    {
        assert!(
            Instant::now() < deadline,
            "the move's records are not cleared"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // A drain of n2, recorded and ended by n2 itself: its graph moves back.
    let drained = send(&n2, "POST", "/v1/cluster/nodes/n2/drain", None, None).await;
    assert_eq!(drained.status, StatusCode::ACCEPTED, "{:?}", drained.body);
    owned_by(&n2, &id, "n1", 3, Duration::from_secs(90)).await;
    let deadline = Instant::now() + Duration::from_secs(30);
    while send(&n1, "GET", &format!("/v1/graphs/{id}/stats"), None, None)
        .await
        .status
        != StatusCode::OK
    {
        assert!(
            Instant::now() < deadline,
            "n1 does not serve the graph again"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert_eq!(position(&n1, &id).await, (before.0 + 1, before.1 + 1));
    serves_with(&n1, &id, &sources, 200).await;
    let ended = send(&n2, "DELETE", "/v1/cluster/nodes/n2/drain", None, None).await;
    assert!(ended.status.is_success(), "{:?}", ended.body);
}
