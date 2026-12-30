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
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use axum::http::StatusCode;
use knotrel_cluster::{
    ClusterNodeId, EtcdConfig, GraphId, Layout2Operator, MemoryControlPlane, NodeSigningKey,
};
use serde_json::json;

use crate::migration::test_support::{
    Build, Mutual, Node, TempDir, config_with, create, internal, link, node_built, post_json,
    presented_headers, send,
};
use crate::{ClusterSettings, EtcdAuthMode};

const ROOT_PASSWORD: &str = "root-test-password";
const LAYOUT_ID: u64 = 9;

/// How a test node runs.
#[derive(Clone, Copy, Debug, Default)]
struct Role {
    /// Runs no background task (no move requests, drains or recovery),
    /// only its lease renewal: a destination whose steps the test sends.
    idle: bool,
    /// Internal mutual TLS with this node's fixture certificate.
    mutual: Option<&'static str>,
}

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
        self.node_with(name, password, key, dir, Role::default())
            .await
    }

    /// A node `name` on layout 2 in role `role`, on the data directory
    /// `dir` (a new one if `None`).
    async fn node_with(
        &self,
        name: &str,
        password: PathBuf,
        key: PathBuf,
        dir: Option<Arc<TempDir>>,
        role: Role,
    ) -> Node {
        let build = Build {
            dir,
            background: !role.idle,
            keep_lease: role.idle,
            mutual: role.mutual.map(Mutual::node),
            // Moves copy over the internal listener.
            listening: true,
            server: Some(Box::new(|config| config.with_metrics_enabled(true))),
            settings: Some({
                let configure = self.settings(EtcdAuthMode::Password, password, Some(key), 128);
                Box::new(move |settings| {
                    let settings = configure(settings);
                    if role.idle {
                        settings.without_background_for_test()
                    } else {
                        settings
                    }
                })
            }),
            ..Build::default()
        };
        node_built(&MemoryControlPlane::new(), name, build).await
    }

    /// A node `name` on layout 2 with no background task and no lease
    /// renewal: it joined once, and the test runs its maintenance steps
    /// ([`crate::cluster::ClusterNode::maintain`]) itself.
    async fn manual_node(&self, name: &str, password: PathBuf, key: PathBuf) -> Node {
        let build = Build {
            background: false,
            keep_lease: false,
            listening: true,
            server: Some(Box::new(|config| config.with_metrics_enabled(true))),
            settings: Some({
                let configure = self.settings(EtcdAuthMode::Password, password, Some(key), 128);
                Box::new(move |settings| configure(settings).without_background_for_test())
            }),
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
        self.process_with(name, password, key, dir, Role::default())
            .await
    }

    /// [`Self::process`] in role `role`.
    async fn process_with(
        &self,
        name: &'static str,
        password: PathBuf,
        key: PathBuf,
        dir: Arc<TempDir>,
        role: Role,
    ) -> (Node, tokio::runtime::Runtime) {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let env = self.clone();
        let node = runtime
            .spawn(async move { env.node_with(name, password, key, Some(dir), role).await })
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

    // A node in mode `none`: etcd answers "user name is empty", so it
    // refuses to start rather than run without ever joining.
    let refused = env
        .verify(
            "n1",
            env.settings(EtcdAuthMode::None, p1.clone(), Some(k1.clone()), 128),
        )
        .await;
    assert!(
        refused
            .as_ref()
            .is_err_and(|e| e.contains("KNOTREL_CLUSTER_ETCD_AUTH=none")
                && e.contains("user name is empty")
                && e.contains("KNOTREL_CLUSTER_ETCD_AUTH=password")),
        "{refused:?}"
    );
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
            .is_err_and(|e| e.starts_with("KNOTREL_CLUSTER_SIGNING_KEY_FILE: ")),
        "{refused:?}"
    );
    let refused = env
        .verify(
            "n1",
            env.settings(EtcdAuthMode::Password, p1.clone(), Some(k1.clone()), 200),
        )
        .await;
    assert!(
        // Two settings, etcd's --max-txn-ops and this node's: none is named first.
        refused
            .as_ref()
            .is_err_and(|e| e.contains("below") && e.starts_with("etcd member ")),
        "{refused:?}"
    );
    // n1 with n2's key: a key that is not registered for it.
    let refused = env
        .verify(
            "n1",
            env.settings(EtcdAuthMode::Password, p1.clone(), Some(k2.clone()), 128),
        )
        .await;
    assert!(
        refused.as_ref().is_err_and(|e| e
            .contains("KNOTREL_CLUSTER_SIGNING_KEY_FILE) is not registered")
            && e.starts_with("KNOTREL_CLUSTER_SIGNING_KEY_FILE: ")
            && e.contains("cluster provision n1")),
        "{refused:?}"
    );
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
            .is_err_and(|e| e.contains("not registered")
                && e.starts_with("KNOTREL_CLUSTER_SIGNING_KEY_FILE: ")),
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
            .is_err_and(|e| e.contains("more than the 4") && e.starts_with("control-plane ")),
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

/// `cluster assign-promotion`: refused while the leader holds the graph and
/// for a replica that may lack writes; then the node it names can take the
/// graph, and only with the consent that the operator gave.
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_operator_command_assigns_a_promotion() {
    use knotrel_cluster::{ReplicaAck, ReplicaSet, ReplicaSetChange};
    let Some(env) = Env::read() else {
        return;
    };
    env.reset().await;
    let (p1, k1) = provision_with_commands(&env, "n1").await;
    let dir = Arc::new(TempDir::new("l2-promotion-n1"));
    let (n1, runtime) = env.process("n1", p1, k1, dir).await;
    let (p2, k2) = provision_with_commands(&env, "n2").await;
    let n2 = env.node_on("n2", p2, k2, None).await;
    let id = create(&n1, json!({"mode": "durable"})).await;
    let graph = GraphId::new(id.clone()).unwrap();
    let node = |name: &str| ClusterNodeId::new(name).unwrap();
    let plane = n1.cluster().plane();
    let entry = plane.graph(graph.clone()).await.unwrap().unwrap();
    let epoch = entry.value.epoch;
    let change = ReplicaSetChange {
        graph: graph.clone(),
        leader: node("n1"),
        epoch,
        expected: entry.revision,
        set: Some(ReplicaSet {
            leaving: std::collections::BTreeSet::new(),
            replicas: [node("n2")].into(),
            in_sync: [node("n1")].into(),
            ack: ReplicaAck::InSync { min_in_sync: 2 },
            epoch,
        }),
    };
    plane.set_replicas(change).await.unwrap();
    let assign = async |more: &[&str]| {
        let args = [&["assign-promotion", id.as_str(), "n2"], more].concat();
        cluster_command(&env, &args).await
    };
    let held = assign(&["--accept-data-loss", "--yes"]).await.unwrap_err();
    assert!(held.contains("node n1 still holds the graph"), "{held}");
    tokio::task::spawn_blocking(move || runtime.shutdown_timeout(Duration::from_secs(10)))
        .await
        .unwrap();
    drop(n1);
    let lapsed_by = Instant::now() + Duration::from_secs(30);
    while n2
        .cluster()
        .plane()
        .claim_of(graph.clone())
        .await
        .unwrap()
        .is_some()
    {
        assert!(Instant::now() < lapsed_by, "n1's claim never lapsed");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    let behind = assign(&["--yes"]).await.unwrap_err();
    assert!(behind.contains("--accept-data-loss"), "{behind}");
    let plan = assign(&["--accept-data-loss", "--dry-run"]).await.unwrap();
    assert_eq!(field(&plan, "lost_leader"), "n1");
    let entry = n2.cluster().entry(graph.clone()).await.unwrap().unwrap();
    let unassigned = n2.cluster().promote(&entry.value, true).await;
    assert!(unassigned.is_err(), "a dry run writes nothing");

    let assigned = assign(&["--accept-data-loss", "--yes"]).await.unwrap();
    assert_eq!(field(&assigned, "record_epoch"), epoch.get().to_string());
    let without = n2.cluster().promote(&entry.value, false).await;
    assert!(without.is_err(), "{without:?}");
    let claim = n2.cluster().promote(&entry.value, true).await.unwrap();
    assert_eq!(claim.value.epoch, epoch.next().unwrap());
}

/// Requests a move of graph `id` from `from` to `to` and waits until `to`
/// owns it at `epoch`.
async fn move_to(from: &Node, id: &str, to: &str, epoch: u64) {
    let moved = send(
        from,
        "POST",
        &format!("/v1/cluster/graphs/{id}/move"),
        None,
        Some(json!({"destination": to})),
    )
    .await;
    assert_eq!(moved.status, StatusCode::ACCEPTED, "{:?}", moved.body);
    owned_by(from, id, to, epoch, Duration::from_secs(60)).await;
}

/// Waits until `node` serves graph `id` and accepts a write.
async fn serving(node: &Node, id: &str, extra: u64) {
    let deadline = Instant::now() + Duration::from_secs(30);
    while send(node, "GET", &format!("/v1/graphs/{id}/stats"), None, None)
        .await
        .status
        != StatusCode::OK
    {
        assert!(Instant::now() < deadline, "{id} is not served");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    link(node, id, extra).await;
}

/// Key rotation, retirement and revocation with the operator commands
/// (ADR 0045 decision 3, ADR 0047 decisions 6 and 8): a node restarted on
/// a new key keeps moving graphs once the old key is retired, and the
/// graphs a receipt under the old key justifies stay with their holders,
/// readable and writable, after its revocation: the confirmed holder by an
/// anchor, while a stopped (excluded) holder's graph waits for an
/// adoption. Each refusal: unknown node or key, the only active key, an
/// unconfirmed holder, and a retired or revoked key registered again.
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn operator_commands_rotate_retire_and_revoke_a_signing_key() {
    let Some(env) = Env::read() else {
        return;
    };
    env.reset().await;
    let (p1, k1) = provision_with_commands(&env, "n1").await;
    let (p2, k2) = provision_with_commands(&env, "n2").await;
    let (p3, k3) = provision_with_commands(&env, "n3").await;
    let old = field(
        &cluster_command(&env, &["list-keys", "n1"]).await.unwrap(),
        "active",
    )
    .to_owned();
    let n1_dir = Arc::new(TempDir::new("l2-keys-n1"));
    let old_file = k1.clone();
    let (n1, n1_runtime) = env.process("n1", p1.clone(), k1, Arc::clone(&n1_dir)).await;
    let n2 = env.node("n2", p2, k2).await;
    let n3 = env.node("n3", p3, k3).await;
    // Two graphs handed over under the old key: g to n2, h to n3.
    let g = create(&n1, json!({"mode": "durable"})).await;
    let h = create(&n1, json!({"mode": "durable"})).await;
    link(&n1, &g, 0).await;
    move_to(&n1, &g, "n2", 2).await;
    move_to(&n1, &h, "n3", 2).await;

    // Refusals before any rotation.
    let unknown = cluster_command(&env, &["list-keys", "zz"])
        .await
        .unwrap_err();
    assert!(unknown.contains("node zz is not provisioned"), "{unknown}");
    let unknown = cluster_command(&env, &["retire-key", "zz", &old, "--yes"])
        .await
        .unwrap_err();
    assert!(unknown.contains("node zz is not provisioned"), "{unknown}");
    let unknown = cluster_command(&env, &["retire-key", "n1", &"0".repeat(32), "--dry-run"])
        .await
        .unwrap_err();
    assert!(unknown.contains("has no registered key"), "{unknown}");
    for command in ["retire-key", "revoke-key"] {
        let only = cluster_command(&env, &[command, "n1", &old, "--yes"])
            .await
            .unwrap_err();
        assert!(only.contains("only active key"), "{only}");
    }

    // Rotation step 1: a new key, registered with `provision`.
    let new_file = env.secrets.join("cli-n1-new.key");
    let stale = new_file.clone();
    tokio::task::spawn_blocking(move || std::fs::remove_file(stale))
        .await
        .unwrap()
        .ok();
    let generated = cluster_command(&env, &["generate-key", new_file.to_str().unwrap()])
        .await
        .unwrap();
    let new = field(&generated, "kid").to_owned();
    let public = field(&generated, "public_key").to_owned();
    let pass = p1.to_str().unwrap().to_owned();
    cluster_command(
        &env,
        &[
            "provision",
            "n1",
            "--password-file",
            &pass,
            "--public-key",
            &public,
        ],
    )
    .await
    .unwrap();
    let keys = cluster_command(&env, &["list-keys", "n1"]).await.unwrap();
    let mut active: Vec<&str> = field(&keys, "active").split(',').collect();
    active.sort_unstable();
    let mut expected = vec![old.as_str(), new.as_str()];
    expected.sort_unstable();
    assert_eq!(active, expected);
    // Step 2: n1 restarts on the new key file (no reload); here its
    // process ends and its registration lapses first.
    crash(n1, n1_runtime, &n2).await;
    let (n1, n1_runtime) = env
        .process("n1", p1.clone(), new_file, Arc::clone(&n1_dir))
        .await;
    // Step 3: the old key retires, once.
    let plan = cluster_command(&env, &["retire-key", "n1", &old, "--dry-run"])
        .await
        .unwrap();
    assert_eq!(field(&plan, "state"), "active");
    assert_eq!(field(&plan, "other_active_keys"), new);
    assert_eq!(field(&plan, "untaken_handovers"), "none");
    let retired = cluster_command(&env, &["retire-key", "n1", &old, "--yes"])
        .await
        .unwrap();
    assert_eq!(field(&retired, "retired"), "true");
    let again = cluster_command(&env, &["retire-key", "n1", &old, "--yes"])
        .await
        .unwrap();
    assert_eq!(field(&again, "already_retired"), "true");
    let keys = cluster_command(&env, &["list-keys", "n1"]).await.unwrap();
    assert_eq!(field(&keys, "active"), new);
    assert_eq!(field(&keys, "retired"), old);
    // A node started on the retired key refuses, naming the key, the
    // setting, the state and what to do.
    let on_old = |state: &'static str| {
        let (env, p1, old_file, old) = (env.clone(), p1.clone(), old_file.clone(), old.clone());
        async move {
            let refused = env
                .verify(
                    "n1",
                    env.settings(EtcdAuthMode::Password, p1, Some(old_file), 128),
                )
                .await
                .unwrap_err();
            for part in [
                old.as_str(),
                "KNOTREL_CLUSTER_SIGNING_KEY_FILE",
                state,
                "generate a new key",
            ] {
                assert!(refused.contains(part), "{part}: {refused}");
            }
        }
    };
    on_old("is retired").await;
    // n1 on its new key hands a graph over; the old receipts still verify.
    let k = create(&n1, json!({"mode": "durable"})).await;
    move_to(&n1, &k, "n2", 2).await;
    serving(&n2, &k, 10).await;
    assert_eq!(owner(&n1, &g).await, ("n2".to_owned(), 2));
    assert_eq!(owner(&n1, &h).await, ("n3".to_owned(), 2));

    // Revocation: n2 and n3 hold graphs under the old key; nobody
    // confirmed them, so the change refuses and writes nothing.
    let plan = cluster_command(&env, &["revoke-key", "n1", &old, "--dry-run"])
        .await
        .unwrap();
    assert_eq!(field(&plan, "state"), "retired");
    let mut unconfirmed: Vec<&str> = field(&plan, "unconfirmed").split(',').collect();
    unconfirmed.sort_unstable();
    let mut expected = vec![format!("{g}=n2"), format!("{h}=n3")];
    expected.sort_unstable();
    assert_eq!(unconfirmed, expected);
    assert_eq!(field(&plan, "to_anchor"), "none");
    let open = cluster_command(&env, &["revoke-key", "n1", &old, "--yes"])
        .await
        .unwrap_err();
    assert!(open.contains("nobody confirmed"), "{open}");
    assert!(open.contains(&format!("{g}=n2")), "{open}");
    // n2 is confirmed; n3 is stopped.
    let confirm = format!("{g}=n2");
    let stopped = cluster_command(&env, &["exclude", "n3", "--yes"])
        .await
        .unwrap();
    assert_eq!(field(&stopped, "excluded"), "complete");
    let plan = cluster_command(
        &env,
        &["revoke-key", "n1", &old, "--confirm", &confirm, "--dry-run"],
    )
    .await
    .unwrap();
    assert_eq!(field(&plan, "confirmed"), confirm);
    assert_eq!(field(&plan, "stopped"), format!("{h}=n3"));
    assert_eq!(field(&plan, "unconfirmed"), "none");
    assert_eq!(field(&plan, "to_anchor"), confirm);
    // The stopped holder's deadline is waited out before the revocation.
    let started = Instant::now();
    let revoked = cluster_command(
        &env,
        &["revoke-key", "n1", &old, "--confirm", &confirm, "--yes"],
    )
    .await
    .unwrap();
    assert!(started.elapsed() >= knotrel_cluster::EXCLUSION_WAIT);
    assert_eq!(field(&revoked, "wait_ms"), "10100");
    assert_eq!(field(&revoked, "anchored"), g);
    on_old("is revoked").await;
    assert_eq!(field(&revoked, "revoked"), "true");
    assert!(field(&revoked, "next").contains("assign-adoption"));
    // n2 keeps g, readable and writable; every reader agrees.
    assert_eq!(owner(&n1, &g).await, ("n2".to_owned(), 2));
    assert_eq!(owner(&n2, &g).await, ("n2".to_owned(), 2));
    serves_with(&n2, &g, &[0], 20).await;
    serving(&n2, &k, 30).await;
    // h's record at n3 lost its justification: readers show the earlier
    // record, at a lower epoch, until an adoption (ADR 0047 decision 3).
    let shown = owner(&n1, &h).await;
    assert!(shown.1 < 2, "{shown:?}");
    drop(n3);
    let again = cluster_command(
        &env,
        &["revoke-key", "n1", &old, "--confirm", &confirm, "--yes"],
    )
    .await
    .unwrap();
    assert_eq!(field(&again, "already_revoked"), "true");
    // A revoked key never comes back.
    let pkcs8 = tokio::task::spawn_blocking(move || std::fs::read(old_file))
        .await
        .unwrap()
        .unwrap();
    let old_key = NodeSigningKey::from_pkcs8(ClusterNodeId::new("n1").unwrap(), &pkcs8).unwrap();
    let old_public: String = old_key
        .public_key()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    let back = cluster_command(
        &env,
        &[
            "provision",
            "n1",
            "--password-file",
            &pass,
            "--public-key",
            &old_public,
        ],
    )
    .await
    .unwrap_err();
    assert!(
        back.contains("is revoked, and a key never becomes active again"),
        "{back}"
    );
    tokio::task::spawn_blocking(move || n1_runtime.shutdown_timeout(Duration::from_secs(10)))
        .await
        .unwrap();
    drop(n1);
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
    move_and_drain(false).await;
}

/// [`layout2_a_requested_move_and_a_drain_complete`] between two nodes with
/// internal mutual TLS: each step carries the destination's signature
/// (ADR 0052) and its certificate.
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn layout2_a_requested_move_and_a_drain_complete_with_mutual_tls() {
    move_and_drain(true).await;
}

/// A move requested on n1 to n2, then a drain of n2 that moves the graph
/// back, with internal mutual TLS on both nodes if `mutual`, else `off`.
async fn move_and_drain(mutual: bool) {
    let Some(env) = Env::read() else {
        return;
    };
    let operator = env.reset().await;
    let (p1, k1) = env.provision(&operator, "n1", false).await;
    let (p2, k2) = env.provision(&operator, "n2", false).await;
    let role = |name| Role {
        mutual: mutual.then_some(name),
        ..Role::default()
    };
    let n1 = env.node_with("n1", p1, k1, None, role("n1")).await;
    let n2 = env.node_with("n2", p2, k2, None, role("n2")).await;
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

/// Sends step `step` (`begin`, `cutover`, `commit`, `abort` or `clear`) of
/// the move `request` names to the internal routes of its source `source`,
/// as its destination `signer` would, expecting the record at `revision`:
/// a step other than `cutover` carries `signer`'s signature of the step
/// (ADR 0052), made by its plane, unless the token is not a token.
async fn step(
    source: &Node,
    signer: &Node,
    step: &str,
    request: &knotrel_cluster::TransferRequest,
    revision: Option<knotrel_cluster::Revision>,
) -> (StatusCode, serde_json::Value) {
    let parsed = step.parse::<knotrel_cluster::TransferStep>();
    let token = knotrel_cluster::TransferToken::from_hex(&request.token);
    let signature = match (parsed, token) {
        (Ok(parsed), Ok(_)) => {
            // A begin signs its pending move request's revision.
            let named = if parsed == knotrel_cluster::TransferStep::Begin {
                pending_request_of(source, request).await
            } else {
                revision
            };
            Some(sign(source, signer, parsed, request, named).await)
        }
        _ => None,
    };
    step_signed(source, step, request, revision, signature.as_ref()).await
}

/// The revision of the pending move request of `request`'s graph, as its
/// source `source` reads it, which a begin signs; `None` without one.
async fn pending_request_of(
    source: &Node,
    request: &knotrel_cluster::TransferRequest,
) -> Option<knotrel_cluster::Revision> {
    let plane = source.cluster().plane();
    let found = plane.move_request(request.graph.clone()).await.unwrap();
    found
        .filter(|found| found.value.state == knotrel_cluster::MoveRequestState::Pending)
        .map(|found| found.revision)
}

/// `signer`'s signature, made by its plane, of step `step` of the move
/// `request` names from `source`, naming `revision` (for a begin, its
/// pending move request's).
async fn sign(
    source: &Node,
    signer: &Node,
    step: knotrel_cluster::TransferStep,
    request: &knotrel_cluster::TransferRequest,
    revision: Option<knotrel_cluster::Revision>,
) -> knotrel_cluster::TransferStepSignature {
    let statement = knotrel_cluster::TransferStepStatement::new(
        step,
        request.graph.clone(),
        request.epoch,
        source.cluster().node_id().clone(),
        request.destination.clone(),
        &knotrel_cluster::TransferToken::from_hex(&request.token).unwrap(),
        revision,
    );
    signer
        .cluster()
        .plane()
        .sign_transfer_step(statement)
        .await
        .expect("the signer signs its step")
}

/// [`step`] with `signature`, or no signature headers for `None`.
async fn step_signed(
    source: &Node,
    step: &str,
    request: &knotrel_cluster::TransferRequest,
    revision: Option<knotrel_cluster::Revision>,
    signature: Option<&knotrel_cluster::TransferStepSignature>,
) -> (StatusCode, serde_json::Value) {
    use crate::migration::listener::{REVISION_HEADER, STEP_KID_HEADER, STEP_SIGNATURE_HEADER};
    let mut headers = presented_headers(request).to_vec();
    if let Some(revision) = revision {
        headers.push((REVISION_HEADER, revision.get().to_string()));
    }
    if let Some(signature) = signature {
        headers.push((STEP_KID_HEADER, signature.kid.clone()));
        headers.push((STEP_SIGNATURE_HEADER, signature.signature_hex()));
    }
    let path = format!("/internal/v1/transfers/{}/{step}", request.graph);
    internal(&source.internal, "POST", &path, &headers).await
}

/// The migration record of graph `id`, as `node` reads it.
async fn migration(
    node: &Node,
    id: &str,
) -> Option<knotrel_cluster::Versioned<knotrel_cluster::MigrationRecord>> {
    let graph = GraphId::new(id).unwrap();
    node.cluster().plane().migration(graph).await.unwrap()
}

/// Waits up to `limit` for graph `id` to have no migration record.
async fn cleared(node: &Node, id: &str, limit: Duration) {
    let deadline = Instant::now() + limit;
    while let Some(record) = migration(node, id).await {
        assert!(
            Instant::now() < deadline,
            "{id} keeps its migration record {record:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Ends the process `runtime` of node `node` and waits until its
/// registration lapsed, as `watcher` reads it, so a node of the same name
/// can join again.
async fn crash(node: Node, runtime: tokio::runtime::Runtime, watcher: &Node) {
    let name = node.cluster().node_id().clone();
    tokio::task::spawn_blocking(move || runtime.shutdown_timeout(Duration::from_secs(10)))
        .await
        .unwrap();
    drop(node);
    let deadline = Instant::now() + Duration::from_secs(30);
    while watcher
        .cluster()
        .plane()
        .node(name.clone())
        .await
        .unwrap()
        .is_some()
    {
        assert!(Instant::now() < deadline, "{name}'s lease never lapsed");
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// Requests the move of `move_path` to n2 on its owner `n1` again, unless
/// a request is still pending.
async fn request_again(n1: &Node, move_path: &str) {
    let requested = send(
        n1,
        "POST",
        move_path,
        None,
        Some(json!({"destination": "n2"})),
    )
    .await;
    assert!(
        requested.status == StatusCode::ACCEPTED || requested.code() == "move_refused",
        "{:?}",
        requested.body
    );
}

/// A conflict's name in the source's refusal.
fn conflict(body: &serde_json::Value) -> &str {
    body["error"]["conflict"].as_str().unwrap_or_default()
}

/// A move from n1 to n2 whose steps the test sends to n1, as n2: the source
/// opens a record only for a pending request it recorded naming the
/// caller, answers a step repeated after a lost answer with the move's
/// outcome, and refuses a wrong token; a restarted destination has the
/// source abort with the token of its intent file; a source restarted
/// before the commit aborts and clears, and one restarted after it never
/// serves the graph again and keeps the committed record until the new
/// owner claims.
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn layout2_the_source_writes_each_step_for_its_requested_destination_only() {
    use knotrel_cluster::{Epoch, MigrationState, TransferRequest, TransferToken};

    let Some(env) = Env::read() else {
        return;
    };
    let operator = env.reset().await;
    let (p1, k1) = env.provision(&operator, "n1", false).await;
    let (p2, k2) = env.provision(&operator, "n2", false).await;
    let n1_dir = Arc::new(TempDir::new("l2-steps-n1"));
    let n2_dir = Arc::new(TempDir::new("l2-steps-n2"));
    let (n1, n1_runtime) = env
        .process("n1", p1.clone(), k1.clone(), Arc::clone(&n1_dir))
        .await;
    let idle = Role {
        idle: true,
        ..Role::default()
    };
    let n2 = env
        .node_with("n2", p2, k2, Some(Arc::clone(&n2_dir)), idle)
        .await;
    let id = create(&n1, json!({"mode": "durable"})).await;
    for source in [0, 2, 4] {
        link(&n1, &id, source).await;
    }
    let graph = GraphId::new(id.clone()).unwrap();
    let request = |epoch: u64, token: &TransferToken| TransferRequest {
        graph: graph.clone(),
        epoch: Epoch::new(epoch),
        destination: ClusterNodeId::new("n2").unwrap(),
        token: token.expose_hex(),
    };
    let move_path = format!("/v1/cluster/graphs/{id}/move");
    let token = TransferToken::generate().unwrap();

    // No request, then one withdrawn by its destination: no record.
    let (status, body) = step(&n1, &n2, "begin", &request(1, &token), None).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(conflict(&body), "move_request_not_found", "{body}");
    let requested = send(
        &n1,
        "POST",
        &move_path,
        None,
        Some(json!({"destination": "n2"})),
    )
    .await;
    assert_eq!(
        requested.status,
        StatusCode::ACCEPTED,
        "{:?}",
        requested.body
    );
    let withdrawn = send(&n2, "DELETE", &move_path, None, None).await;
    assert_eq!(
        withdrawn.status,
        StatusCode::NO_CONTENT,
        "{:?}",
        withdrawn.body
    );
    let (status, body) = step(&n1, &n2, "begin", &request(1, &token), None).await;
    assert_eq!(conflict(&body), "move_request_not_found", "{status} {body}");
    assert_eq!(migration(&n1, &id).await, None);

    // Requested again: a wrong epoch or token is refused, then the source
    // opens the record for n2; a begin repeated after a lost answer
    // changes nothing.
    let requested = send(
        &n1,
        "POST",
        &move_path,
        None,
        Some(json!({"destination": "n2"})),
    )
    .await;
    assert_eq!(
        requested.status,
        StatusCode::ACCEPTED,
        "{:?}",
        requested.body
    );
    let (status, body) = step(&n1, &n2, "begin", &request(2, &token), None).await;
    assert_eq!(conflict(&body), "epoch_mismatch", "{status} {body}");
    let mut malformed = request(1, &token);
    malformed.token = "not hex".to_owned();
    let (status, body) = step(&n1, &n2, "begin", &malformed, None).await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
    let (status, body) = step(&n1, &n2, "begin", &request(1, &token), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let opened = migration(&n1, &id)
        .await
        .expect("the source opened the record");
    assert_eq!(body["revision"], opened.revision.get().to_string());
    assert_eq!(opened.value.source.as_str(), "n1");
    assert_eq!(opened.value.destination.as_str(), "n2");
    assert_eq!(opened.value.state, MigrationState::Copying);
    // Repeated after a lost answer, the same begin answers the open
    // record; another token never replaces it.
    let (status, body) = step(&n1, &n2, "begin", &request(1, &token), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["revision"], opened.revision.get().to_string());
    let (status, body) = step(
        &n1,
        &n2,
        "begin",
        &request(1, &TransferToken::generate().unwrap()),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(migration(&n1, &id).await, Some(opened.clone()));

    // A wrong token, a commit before the cutover and a stale revision
    // change nothing.
    let other = TransferToken::generate().unwrap();
    let at = Some(opened.revision);
    let (status, body) = step(&n1, &n2, "commit", &request(1, &other), at).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let (status, body) = step(&n1, &n2, "abort", &request(1, &other), at).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
    let (status, body) = step(&n1, &n2, "commit", &request(1, &token), at).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let stale = Some(knotrel_cluster::Revision::new(opened.revision.get() - 1));
    let (status, body) = step(&n1, &n2, "abort", &request(1, &token), stale).await;
    assert_eq!(conflict(&body), "revision_mismatch", "{status} {body}");
    assert_eq!(migration(&n1, &id).await, Some(opened.clone()));

    // A restarted destination without the token cannot have the move
    // aborted, and retries; with the token of its intent file, the source
    // aborts and clears, and the intent goes.
    let graphs = crate::graphs::Graphs::new(&n2.config);
    let local = crate::graphs::graph_id(&id).unwrap();
    let intent = crate::migration::transfer::intent_file(&n2_dir.0, &id);
    std::fs::create_dir_all(intent.parent().unwrap()).unwrap();
    std::fs::write(&intent, b"").unwrap();
    let done = crate::migration::destination::recover(&n2.service, &graphs, local.clone()).await;
    assert!(!done, "aborted without the token");
    assert_eq!(migration(&n1, &id).await, Some(opened.clone()));
    std::fs::write(&intent, token.expose_hex()).unwrap();
    let done = crate::migration::destination::recover(&n2.service, &graphs, local.clone()).await;
    assert!(done, "the restarted destination's move is not resolved");
    assert_eq!(migration(&n1, &id).await, None);
    assert!(!intent.exists());
    assert_eq!(owner(&n1, &id).await, ("n1".to_owned(), 1));
    // The abort repeated after a lost answer finds no record of the move.
    let (status, body) = step(&n1, &n2, "abort", &request(1, &token), at).await;
    assert_eq!(conflict(&body), "migration_not_found", "{status} {body}");
    link(&n1, &id, 6).await;

    // The destination is lost after the cutover: the source aborts as
    // itself once its bound passes, clears the record and resumes writes.
    // A late commit of that move is refused, and so is one presented
    // against a newer move between the same nodes at the same epoch: the
    // steps are bound to the token.
    let lost = TransferToken::generate().unwrap();
    let (status, body) = step(&n1, &n2, "begin", &request(1, &lost), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = step(&n1, &n2, "cutover", &request(1, &lost), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let late = migration(&n1, &id).await.unwrap();
    assert!(
        matches!(late.value.state, MigrationState::Cutover { .. }),
        "{late:?}"
    );
    cleared(&n1, &id, Duration::from_secs(30)).await;
    assert_eq!(owner(&n1, &id).await, ("n1".to_owned(), 1));
    link(&n1, &id, 7).await;
    let (status, body) = step(&n1, &n2, "commit", &request(1, &lost), Some(late.revision)).await;
    assert_eq!(conflict(&body), "migration_not_found", "{status} {body}");
    let newer = TransferToken::generate().unwrap();
    let (status, body) = step(&n1, &n2, "begin", &request(1, &newer), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let open = migration(&n1, &id).await.unwrap();
    for name in ["commit", "abort"] {
        let (status, body) = step(&n1, &n2, name, &request(1, &lost), Some(open.revision)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{name}: {body}");
    }
    assert_eq!(migration(&n1, &id).await, Some(open.clone()));
    let (status, body) = step(&n1, &n2, "abort", &request(1, &newer), Some(open.revision)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    cleared(&n1, &id, Duration::from_secs(5)).await;

    // The source restarts before the commit: it aborts and clears the
    // record, and serves the graph again, claimed at a new epoch. The move
    // is requested again unless its request is still pending.
    request_again(&n1, &move_path).await;
    let token = TransferToken::generate().unwrap();
    let (status, body) = step(&n1, &n2, "begin", &request(1, &token), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    crash(n1, n1_runtime, &n2).await;
    let (n1, n1_runtime) = env
        .process("n1", p1.clone(), k1.clone(), Arc::clone(&n1_dir))
        .await;
    cleared(&n1, &id, Duration::from_secs(30)).await;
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
    serves_with(&n1, &id, &[0, 2, 4, 6, 7], 9).await;
    assert_eq!(owner(&n1, &id).await, ("n1".to_owned(), 2));
    let e = 2;

    // Cut over and committed by the source; the steps repeated after lost
    // answers answer the commit.
    request_again(&n1, &move_path).await;
    let token = TransferToken::generate().unwrap();
    let (status, body) = step(&n1, &n2, "begin", &request(e, &token), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, body) = step(&n1, &n2, "cutover", &request(e, &token), None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let cut = migration(&n1, &id).await.unwrap();
    assert!(
        matches!(cut.value.state, MigrationState::Cutover { .. }),
        "{cut:?}"
    );
    let (status, body) = step(&n1, &n2, "commit", &request(e, &token), Some(cut.revision)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let committed = migration(&n1, &id).await.unwrap();
    assert!(matches!(
        committed.value.state,
        MigrationState::Committed { .. }
    ));
    for name in ["commit", "abort"] {
        let (status, body) = step(&n1, &n2, name, &request(e, &token), Some(cut.revision)).await;
        assert_eq!(
            conflict(&body),
            "migration_committed",
            "{name}: {status} {body}"
        );
    }
    // A clear before the new owner's claim leaves the record.
    let (status, body) = step(
        &n1,
        &n2,
        "clear",
        &request(e, &token),
        Some(committed.revision),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(migration(&n1, &id).await.is_some());

    // The source restarts after the commit: it never serves the graph
    // again, and keeps the committed record while the new owner has not
    // claimed it, so a restarted destination still finds its move.
    crash(n1, n1_runtime, &n2).await;
    let (n1, n1_runtime) = env.process("n1", p1, k1, Arc::clone(&n1_dir)).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    let reply = send(&n1, "GET", &format!("/v1/graphs/{id}/stats"), None, None).await;
    assert_ne!(reply.status, StatusCode::OK, "{:?}", reply.body);
    let kept = migration(&n1, &id)
        .await
        .expect("the committed record stays");
    assert!(matches!(kept.value.state, MigrationState::Committed { .. }));
    assert_eq!(owner(&n1, &id).await.0, "n2");
    crash(n1, n1_runtime, &n2).await;
}

/// `POST /v1/graphs/{id}/import` on `node` with an NDJSON body.
async fn import(node: &Node, id: &str, body: &str) -> (StatusCode, serde_json::Value) {
    use tower::ServiceExt as _;
    let request = axum::http::Request::builder()
        .method("POST")
        .uri(format!("/v1/graphs/{id}/import"))
        .header("content-type", "application/x-ndjson")
        .body(axum::body::Body::from(body.to_owned()))
        .unwrap();
    let response = node.app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null),
    )
}

/// The bulk import (#464) and the source's migration steps agree on layout
/// 2: a move that the source opened for its destination, through the begin
/// step, refuses an import of the graph (503 `graph_moving`) and changes
/// nothing; once the move is aborted and cleared, the import goes ahead.
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn layout2_an_import_waits_for_a_move_the_source_opened() {
    use knotrel_cluster::{Epoch, TransferRequest, TransferToken};

    let Some(env) = Env::read() else {
        return;
    };
    let operator = env.reset().await;
    let (p1, k1) = env.provision(&operator, "n1", false).await;
    let (p2, k2) = env.provision(&operator, "n2", false).await;
    let n1_dir = Arc::new(TempDir::new("l2-import-n1"));
    let n2_dir = Arc::new(TempDir::new("l2-import-n2"));
    let (n1, n1_runtime) = env.process("n1", p1, k1, Arc::clone(&n1_dir)).await;
    let idle = Role {
        idle: true,
        ..Role::default()
    };
    let n2 = env
        .node_with("n2", p2, k2, Some(Arc::clone(&n2_dir)), idle)
        .await;
    let id = create(&n1, json!({"mode": "durable"})).await;
    let token = TransferToken::generate().unwrap();
    let request = TransferRequest {
        graph: GraphId::new(id.clone()).unwrap(),
        epoch: Epoch::new(1),
        destination: ClusterNodeId::new("n2").unwrap(),
        token: token.expose_hex(),
    };
    let move_path = format!("/v1/cluster/graphs/{id}/move");
    let requested = send(
        &n1,
        "POST",
        &move_path,
        None,
        Some(json!({"destination": "n2"})),
    )
    .await;
    assert_eq!(
        requested.status,
        StatusCode::ACCEPTED,
        "{:?}",
        requested.body
    );
    let (status, body) = step(&n1, &n2, "begin", &request, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let opened = migration(&n1, &id).await.expect("open");

    let ndjson = "[\"1\"]\n[\"2\"]\n[\"1\",\"2\"]\n";
    let (status, refused) = import(&n1, &id, ndjson).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{refused}");
    assert_eq!(refused["code"], "graph_moving", "{refused}");
    assert_eq!(position(&n1, &id).await, (0, 0));
    assert_eq!(migration(&n1, &id).await, Some(opened.clone()));

    let (status, body) = step(&n1, &n2, "abort", &request, Some(opened.revision)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    cleared(&n1, &id, Duration::from_secs(30)).await;
    let (status, body) = import(&n1, &id, ndjson).await;
    assert!(status.is_success(), "{status} {body}");
    assert_eq!(position(&n1, &id).await.1, 1, "the imported edge");
    crash(n1, n1_runtime, &n2).await;
}

/// Signed steps (ADR 0052) with `off`: while n1 holds a move request
/// naming n2, a step without n2's signature, with a damaged one, another
/// node's (n3's), another step's, or one signed for another revision is
/// refused with 403 `transfer_refused` and writes nothing, and so is a
/// begin not signed for the pending request; n2's own signature opens and
/// aborts the move. The captured begin then opens nothing: while the
/// request is still pending (the destination did not learn the abort's
/// outcome), once the destination failed it, and once the same move is
/// requested again, when the real destination's new begin succeeds.
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn layout2_a_step_without_the_destinations_signature_writes_nothing() {
    use knotrel_cluster::{Epoch, MoveRequestState, TransferRequest, TransferStep, TransferToken};

    let Some(env) = Env::read() else {
        return;
    };
    let operator = env.reset().await;
    let (p1, k1) = env.provision(&operator, "n1", false).await;
    let (p2, k2) = env.provision(&operator, "n2", false).await;
    let (p3, k3) = env.provision(&operator, "n3", false).await;
    let n1_dir = Arc::new(TempDir::new("l2-signed-n1"));
    let (n1, n1_runtime) = env.process("n1", p1, k1, Arc::clone(&n1_dir)).await;
    let idle = || Role {
        idle: true,
        ..Role::default()
    };
    let n2 = env.node_with("n2", p2, k2, None, idle()).await;
    let n3 = env.node_with("n3", p3, k3, None, idle()).await;
    let id = create(&n1, json!({"mode": "durable"})).await;
    let graph = GraphId::new(id.clone()).unwrap();
    let token = TransferToken::generate().unwrap();
    let request = |destination: &str| TransferRequest {
        graph: graph.clone(),
        epoch: Epoch::new(1),
        destination: ClusterNodeId::new(destination).unwrap(),
        token: token.expose_hex(),
    };
    let to_n2 = request("n2");
    let move_path = format!("/v1/cluster/graphs/{id}/move");
    let requested = send(
        &n1,
        "POST",
        &move_path,
        None,
        Some(json!({"destination": "n2"})),
    )
    .await;
    assert_eq!(
        requested.status,
        StatusCode::ACCEPTED,
        "{:?}",
        requested.body
    );
    let refused = |(status, body): (StatusCode, serde_json::Value)| {
        assert_eq!(status, StatusCode::FORBIDDEN, "{body}");
        assert_eq!(body["error"]["code"], "transfer_refused", "{body}");
    };

    // begin: missing, damaged, n3's, n2's signature of another step, and
    // n2's begin signed without the pending request.
    let first = pending_request_of(&n1, &to_n2).await.expect("pending");
    let begin = sign(&n1, &n2, TransferStep::Begin, &to_n2, Some(first)).await;
    let unbound = sign(&n1, &n2, TransferStep::Begin, &to_n2, None).await;
    refused(step_signed(&n1, "begin", &to_n2, None, Some(&unbound)).await);
    refused(step_signed(&n1, "begin", &to_n2, None, None).await);
    let mut damaged = begin.clone();
    damaged.signature[10] ^= 0x40;
    refused(step_signed(&n1, "begin", &to_n2, None, Some(&damaged)).await);
    let by_n3 = sign(&n1, &n3, TransferStep::Begin, &request("n3"), Some(first)).await;
    refused(step_signed(&n1, "begin", &to_n2, None, Some(&by_n3)).await);
    let clear = sign(&n1, &n2, TransferStep::Clear, &to_n2, None).await;
    refused(step_signed(&n1, "begin", &to_n2, None, Some(&clear)).await);
    assert_eq!(migration(&n1, &id).await, None);

    // n2's own signature opens the record.
    let (status, body) = step_signed(&n1, "begin", &to_n2, None, Some(&begin)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let opened = migration(&n1, &id).await.expect("open");
    let at = Some(opened.revision);

    // abort and commit: unsigned, the begin's signature, and a signature
    // for another revision change nothing.
    refused(step_signed(&n1, "abort", &to_n2, at, None).await);
    refused(step_signed(&n1, "abort", &to_n2, at, Some(&begin)).await);
    let next = Some(knotrel_cluster::Revision::new(opened.revision.get() + 1));
    let elsewhere = sign(&n1, &n2, TransferStep::Abort, &to_n2, next).await;
    refused(step_signed(&n1, "abort", &to_n2, at, Some(&elsewhere)).await);
    let abort = sign(&n1, &n2, TransferStep::Abort, &to_n2, at).await;
    refused(step_signed(&n1, "commit", &to_n2, at, Some(&abort)).await);
    assert_eq!(migration(&n1, &id).await, Some(opened.clone()));

    // n2's abort. While the request is still pending, as when n2 did not
    // learn the abort's outcome, the captured begin opens nothing.
    let (status, body) = step_signed(&n1, "abort", &to_n2, at, Some(&abort)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    cleared(&n1, &id, Duration::from_secs(30)).await;
    let (status, body) = step_signed(&n1, "begin", &to_n2, None, Some(&begin)).await;
    assert_eq!(conflict(&body), "migration_aborted", "{status} {body}");
    assert_eq!(migration(&n1, &id).await, None);

    // n2 fails the request, as a destination does after an abort: the
    // captured begin opens nothing.
    let pending = n2
        .cluster()
        .plane()
        .move_request(graph.clone())
        .await
        .unwrap()
        .expect("still pending");
    assert_eq!(pending.value.state, MoveRequestState::Pending);
    n2.cluster()
        .plane()
        .fail_move(graph.clone(), pending.revision, "aborted".to_owned())
        .await
        .expect("fails the request");
    let (status, body) = step_signed(&n1, "begin", &to_n2, None, Some(&begin)).await;
    assert_eq!(conflict(&body), "move_request_not_found", "{status} {body}");
    assert_eq!(migration(&n1, &id).await, None);

    // The same move requested again, at the same epoch: the captured
    // begin names the old request and is refused; n2's new begin, with a
    // new token, opens the record.
    let again = send(
        &n1,
        "POST",
        &move_path,
        None,
        Some(json!({"destination": "n2"})),
    )
    .await;
    assert_eq!(again.status, StatusCode::ACCEPTED, "{:?}", again.body);
    let second = pending_request_of(&n1, &to_n2)
        .await
        .expect("pending again");
    assert_ne!(second, first);
    refused(step_signed(&n1, "begin", &to_n2, None, Some(&begin)).await);
    assert_eq!(migration(&n1, &id).await, None);
    let fresh = TransferToken::generate().unwrap();
    let real = TransferRequest {
        token: fresh.expose_hex(),
        ..to_n2.clone()
    };
    let (status, body) = step(&n1, &n2, "begin", &real, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let reopened = migration(&n1, &id).await.expect("open");
    assert_eq!(reopened.value.epoch, Epoch::new(1));
    let real_abort = Some(reopened.revision);
    let (status, body) = step(&n1, &n2, "abort", &real, real_abort).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    crash(n1, n1_runtime, &n2).await;
}

/// A begin whose connection closes during the source's control-plane
/// write, after etcd applied it, still counts as begun (ADR 0052): the
/// destination aborts the move, the request stays pending (as when the
/// destination does not learn the abort's outcome), and the captured begin
/// replayed then opens nothing (409 `migration_aborted`, no record).
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn layout2_a_begin_dropped_during_its_write_is_not_replayed() {
    use crate::migration::listener::PAUSE_AFTER_BEGIN;
    use knotrel_cluster::{Epoch, MoveRequestState, TransferRequest, TransferToken};

    let Some(env) = Env::read() else {
        return;
    };
    let operator = env.reset().await;
    let (p1, k1) = env.provision(&operator, "n1", false).await;
    let (p2, k2) = env.provision(&operator, "n2", false).await;
    let n1_dir = Arc::new(TempDir::new("l2-dropped-n1"));
    let (n1, n1_runtime) = env.process("n1", p1, k1, Arc::clone(&n1_dir)).await;
    let idle = Role {
        idle: true,
        ..Role::default()
    };
    let n2 = env.node_with("n2", p2, k2, None, idle).await;
    let id = create(&n1, json!({"mode": "durable"})).await;
    let graph = GraphId::new(id.clone()).unwrap();
    let token = TransferToken::generate().unwrap();
    let to_n2 = TransferRequest {
        graph: graph.clone(),
        epoch: Epoch::new(1),
        destination: ClusterNodeId::new("n2").unwrap(),
        token: token.expose_hex(),
    };
    let requested = send(
        &n1,
        "POST",
        &format!("/v1/cluster/graphs/{id}/move"),
        None,
        Some(json!({"destination": "n2"})),
    )
    .await;
    assert_eq!(
        requested.status,
        StatusCode::ACCEPTED,
        "{:?}",
        requested.body
    );

    // The begin's handler is dropped once its write returned.
    PAUSE_AFTER_BEGIN.lock().push(id.clone());
    let dropped = tokio::time::timeout(
        Duration::from_secs(5),
        step(&n1, &n2, "begin", &to_n2, None),
    )
    .await;
    PAUSE_AFTER_BEGIN.lock().retain(|g| *g != id);
    assert!(dropped.is_err(), "the begin was answered: {dropped:?}");
    let opened = migration(&n1, &id).await.expect("etcd applied the begin");

    // The destination aborts; the request stays pending.
    let (status, body) = step(&n1, &n2, "abort", &to_n2, Some(opened.revision)).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    cleared(&n1, &id, Duration::from_secs(30)).await;
    let pending = n2.cluster().plane().move_request(graph.clone()).await;
    let pending = pending.unwrap().expect("still requested");
    assert_eq!(pending.value.state, MoveRequestState::Pending);

    // The captured begin opens nothing.
    let (status, body) = step(&n1, &n2, "begin", &to_n2, None).await;
    assert_eq!(conflict(&body), "migration_aborted", "{status} {body}");
    assert_eq!(migration(&n1, &id).await, None);
    crash(n1, n1_runtime, &n2).await;
}

/// Internal mutual TLS on layout 2: a requested move between two nodes
/// with mutual TLS completes, the source's steps identifying the
/// destination by its certificate; a move request between a node with
/// mutual TLS and one with `off` is refused before any record is written.
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn layout2_moves_with_mutual_tls_complete_and_mixed_ones_are_refused() {
    let Some(env) = Env::read() else {
        return;
    };
    let operator = env.reset().await;
    let (p1, k1) = env.provision(&operator, "n1", false).await;
    let (p2, k2) = env.provision(&operator, "n2", false).await;
    let (p3, k3) = env.provision(&operator, "n3", false).await;
    let mutual = |name| Role {
        mutual: Some(name),
        ..Role::default()
    };
    let n1 = env.node_with("n1", p1, k1, None, mutual("n1")).await;
    let n2 = env.node_with("n2", p2, k2, None, mutual("n2")).await;
    let n3 = env.node("n3", p3, k3).await;
    let id = create(&n1, json!({"mode": "durable"})).await;
    link(&n1, &id, 0).await;
    let move_path = format!("/v1/cluster/graphs/{id}/move");
    let moved = send(
        &n1,
        "POST",
        &move_path,
        None,
        Some(json!({"destination": "n2"})),
    )
    .await;
    assert_eq!(moved.status, StatusCode::ACCEPTED, "{:?}", moved.body);
    owned_by(&n1, &id, "n2", 2, Duration::from_secs(60)).await;
    cleared(&n2, &id, Duration::from_secs(30)).await;

    // n2 (mutual) to n3 (off): refused when requested, before any record.
    let deadline = Instant::now() + Duration::from_secs(30);
    let refused = loop {
        let refused = send(
            &n2,
            "POST",
            &move_path,
            None,
            Some(json!({"destination": "n3"})),
        )
        .await;
        // n2 may not serve the graph yet.
        if refused.status == StatusCode::CONFLICT || Instant::now() >= deadline {
            break refused;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(refused.code(), "move_refused", "{:?}", refused.body);
    let reason = refused.body["message"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    assert!(reason.contains("TLS"), "{reason}");
    assert_eq!(migration(&n3, &id).await, None);
    assert_eq!(owner(&n3, &id).await, ("n2".to_owned(), 2));
}

/// The source of a move is lost for good before the cutover: its record
/// stays open under its prefix, and the destination cannot have it aborted.
/// The operator's adoption of the graph still succeeds, and the
/// destination then drops its move (intent, copy and reserved place)
/// instead of waiting for ever.
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn layout2_a_source_lost_before_the_cutover_leaves_the_graph_adoptable() {
    source_lost(false).await;
}

/// A source lost for good during the cutover: once the operator's
/// exclusion of it is complete, the adoption ignores its open cutover
/// (ADR 0051), and the destination drops its move.
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn layout2_a_source_lost_during_the_cutover_leaves_the_graph_adoptable() {
    source_lost(true).await;
}

/// n2 opens a move of n1's graph through n1 (and its cutover when
/// `in_cutover`), then n1 is lost for good; n3, started on n1's data,
/// adopts the graph.
async fn source_lost(in_cutover: bool) {
    use knotrel_cluster::{Epoch, MigrationState, TransferRequest, TransferToken};

    let Some(env) = Env::read() else {
        return;
    };
    let operator = env.reset().await;
    let (p1, k1) = env.provision(&operator, "n1", false).await;
    let (p2, k2) = env.provision(&operator, "n2", false).await;
    let n1_dir = Arc::new(TempDir::new("l2-lost-n1"));
    let n2_dir = Arc::new(TempDir::new("l2-lost-n2"));
    let (n1, n1_runtime) = env.process("n1", p1, k1, Arc::clone(&n1_dir)).await;
    let idle = Role {
        idle: true,
        ..Role::default()
    };
    let n2 = env
        .node_with("n2", p2, k2, Some(Arc::clone(&n2_dir)), idle)
        .await;
    let id = create(&n1, json!({"mode": "durable"})).await;
    link(&n1, &id, 0).await;
    let graph = GraphId::new(id.clone()).unwrap();
    let moved = send(
        &n1,
        "POST",
        &format!("/v1/cluster/graphs/{id}/move"),
        None,
        Some(json!({"destination": "n2"})),
    )
    .await;
    assert_eq!(moved.status, StatusCode::ACCEPTED, "{:?}", moved.body);
    // n2 opened the move through n1 and recorded its token, then n1 is lost.
    let token = TransferToken::generate().unwrap();
    let request = TransferRequest {
        graph: graph.clone(),
        epoch: Epoch::new(1),
        destination: ClusterNodeId::new("n2").unwrap(),
        token: token.expose_hex(),
    };
    let (status, body) = step(&n1, &n2, "begin", &request, None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    if in_cutover {
        // On n1's runtime, so the cutover's task ends with n1.
        let (router, headers) = (n1.internal.clone(), presented_headers(&request).to_vec());
        let path = format!("/internal/v1/transfers/{id}/cutover");
        let (status, body) = n1_runtime
            .spawn(async move { internal(&router, "POST", &path, &headers).await })
            .await
            .unwrap();
        assert_eq!(status, StatusCode::OK, "{body}");
    }
    let intent = crate::migration::transfer::intent_file(&n2_dir.0, &id);
    let (hex, file) = (token.expose_hex(), intent.clone());
    tokio::task::spawn_blocking(move || {
        std::fs::create_dir_all(file.parent().unwrap())?;
        std::fs::write(&file, hex)
    })
    .await
    .unwrap()
    .unwrap();
    crash(n1, n1_runtime, &n2).await;
    let open = migration(&n2, &id).await.expect("the record stays open");
    assert_eq!(
        matches!(open.value.state, MigrationState::Cutover { .. }),
        in_cutover,
        "{:?}",
        open.value.state
    );

    // Meanwhile the destination cannot settle the move, and keeps it.
    let graphs = crate::graphs::Graphs::new(&n2.config);
    let local = crate::graphs::graph_id(&id).unwrap();
    let done = crate::migration::destination::recover(&n2.service, &graphs, local.clone()).await;
    assert!(!done, "settled without the source");
    assert!(intent.exists());

    // The operator assigns the adoption to a node started on n1's data.
    let (p3, k3) = provision_with_commands(&env, "n3").await;
    let n3 = env.node_on("n3", p3, k3, Some(n1_dir)).await;
    cluster_command(&env, &["assign-adoption", &id, "n3", "--yes"])
        .await
        .expect("assigns the adoption");
    let path = format!("/v1/cluster/graphs/{id}/adopt");
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let adopted = send(&n3, "POST", &path, None, None).await;
        if adopted.status == StatusCode::OK {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the adoption is refused: {:?}",
            adopted.body
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert_eq!(owner(&n3, &id).await.0, "n3");
    assert_eq!(
        migration(&n3, &id).await,
        None,
        "the lost move is not shown"
    );

    // The destination's next round drops its move.
    let done = crate::migration::destination::recover(&n2.service, &graphs, local).await;
    assert!(done, "the destination keeps a move whose graph was adopted");
    assert!(!intent.exists());
    assert!(!crate::migration::transfer::copy_dir(&n2_dir.0, &id).exists());
}

/// A restarted owner removes its lost `standalone` graphs on layout 2 (ADR
/// 0031 decision 5): it writes only its own keys, as its etcd role allows,
/// and leaves the tombstone that keeps the identifier from being used
/// again (ADR 0045 decision 6).
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_owner_removes_its_standalone_graphs() {
    let Some(env) = Env::read() else {
        return;
    };
    let operator = env.reset().await;
    let (p1, k1) = env.provision(&operator, "n1", false).await;
    let (p2, k2) = env.provision(&operator, "n2", false).await;
    let n1_dir = Arc::new(TempDir::new("l2-leftovers-n1"));
    let (n1, runtime) = env
        .process("n1", p1.clone(), k1.clone(), Arc::clone(&n1_dir))
        .await;
    let n2 = env.node("n2", p2, k2).await;
    let unpersisted = json!({"mode": "source_managed", "persistence": "none"});
    let mut lost = Vec::new();
    for _ in 0..2 {
        lost.push(create(&n1, json!({"mode": "standalone"})).await);
    }
    let durable = create(&n1, json!({"mode": "durable"})).await;
    let managed = create(&n1, unpersisted).await;
    let other = create(&n2, json!({"mode": "standalone"})).await;
    let plane = Arc::clone(n2.cluster().plane());
    let read = async |id: &str| plane.graph(GraphId::new(id).unwrap()).await.unwrap();
    let others = read(&other).await;

    // A graceful stop revokes the lease, so the restart need not wait for
    // its expiry.
    n1.cluster().leave().await;
    tokio::task::spawn_blocking(move || runtime.shutdown_timeout(Duration::from_secs(10)))
        .await
        .unwrap();
    drop(n1);
    for id in &lost {
        assert!(read(id).await.is_some(), "the entry outlives the process");
    }
    let (n1, runtime) = env.process("n1", p1, k1, n1_dir).await;
    let gone_by = Instant::now() + Duration::from_secs(30);
    for id in &lost {
        while read(id).await.is_some() {
            assert!(Instant::now() < gone_by, "{id} is still catalogued");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        for node in [&n1, &n2] {
            let reply = send(node, "GET", &format!("/v1/graphs/{id}"), None, None).await;
            assert_eq!(reply.status, StatusCode::NOT_FOUND, "{:?}", reply.body);
        }
        // The tombstone refuses a creation under the same identifier, as a
        // deleted graph; an identifier never used would be created.
        let n1_id = ClusterNodeId::new("n1").unwrap();
        let registration = plane.node(n1_id.clone()).await.unwrap().unwrap();
        let record = read(&durable).await.unwrap().value.record;
        let again = n1
            .cluster()
            .plane()
            .create_graph(knotrel_cluster::NewGraph {
                graph: GraphId::new(id.as_str()).unwrap(),
                tenant: knotrel_cluster::TenantId::local_default(),
                record,
                owner: n1_id,
                creation: None,
                tenant_max_graphs: None,
                reservation: knotrel_cluster::ReservationRequest {
                    bytes: 0,
                    registration: registration.revision,
                    room: knotrel_cluster::Room::UNBOUNDED,
                },
                replica_set: None,
                now_ms: 0,
            });
        let refused = again.await.unwrap_err();
        assert!(
            matches!(
                refused,
                knotrel_cluster::ControlPlaneError::Conflict(
                    knotrel_cluster::Conflict::GraphNotFound
                )
            ),
            "{refused:?}"
        );
    }
    // The other graphs of n1 come back, and n2's is untouched.
    for id in [&durable, &managed] {
        while read(id).await.unwrap().value.epoch.get() < 2 {
            assert!(Instant::now() < gone_by, "{id} is not claimed again");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    assert_eq!(read(&other).await, others);
    drop(n1);
    runtime.shutdown_background();
}

// ----- The write-role check and the lease renewal ------------------------------

/// The node's layout plane, for its test faults.
fn layout(node: &Node) -> &crate::cluster::layout::LayoutPlane {
    node.cluster().layout_plane().expect("a layout-2 node")
}

/// Waits until `node` holds a lease and has renewed it at least once.
async fn renewing(node: &Node) {
    let by = Instant::now() + Duration::from_secs(30);
    while !(node.cluster().has_valid_lease() && !layout(node).faults.renewals.lock().is_empty()) {
        assert!(Instant::now() < by, "the node never renewed its lease");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The longest time between two successive renewals since `from`.
fn longest_gap(node: &Node, from: Instant) -> (Duration, usize) {
    let renewals = layout(node).faults.renewals.lock().clone();
    let since: Vec<Instant> = renewals.into_iter().filter(|at| *at >= from).collect();
    let longest = since
        .windows(2)
        .map(|pair| pair[1] - pair[0])
        .max()
        .unwrap_or_default();
    (longest, since.len())
}

/// How long a held write-role check waits: the request timeout of the
/// node's etcd client, as a member that never answers would hold it.
const HELD_PROBE: Duration = Duration::from_secs(5);

/// A write-role check that a member holds does not delay the lease renewals
/// (#409). Every check hangs for the whole request timeout while the
/// renewals reach etcd. The node's own background loop must still renew at
/// the cadence of layout 1, every 3 s. In 1.8.0 before the fix, the check
/// ran inside the maintenance step, so each renewal came 8 s after the
/// previous one (3 s pause plus 5 s check), whichever came first within the
/// step, against a lease deadline 9 s after the last renewal.
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn layout2_a_held_write_role_check_keeps_the_renewal_cadence() {
    let Some(env) = Env::read() else {
        return;
    };
    let operator = env.reset().await;
    let (password, key) = env.provision(&operator, "n1", false).await;
    let n1 = env.node("n1", password, key).await;
    renewing(&n1).await;

    *layout(&n1).faults.probe_hangs.lock() = Some(HELD_PROBE);
    let from = Instant::now();
    let probes = layout(&n1).faults.probes.load(Ordering::Acquire);
    tokio::time::sleep(Duration::from_secs(20)).await;
    let (longest, renewals) = longest_gap(&n1, from);
    let held = layout(&n1).faults.probes.load(Ordering::Acquire) - probes;
    eprintln!("{renewals} renewals in 20 s, {held} held checks; longest gap {longest:?}");
    assert!(held >= 2, "the write-role check ran {held} times in 20 s");
    assert!(
        longest <= Duration::from_millis(3_500),
        "{longest:?} between two renewals while the write-role check was held"
    );
    assert!(renewals >= 6, "{renewals} renewals in 20 s");
    assert!(n1.cluster().has_valid_lease());
}

/// The harder case: every write-role check is held, and one renewal gets no
/// answer. The lease must stay valid. The failed renewal ends after the
/// keep-alive limit (a third of the request timeout); the loop retries a
/// second later, well before the deadline. In 1.8.0 before the fix, the
/// failed renewal was sent 8 s after the last good one and failed at about
/// 9.67 s, after the 9 s deadline.
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn layout2_a_held_write_role_check_and_a_lost_renewal_keep_the_lease() {
    let Some(env) = Env::read() else {
        return;
    };
    let operator = env.reset().await;
    let (password, key) = env.provision(&operator, "n1", false).await;
    let n1 = env.node("n1", password, key).await;
    renewing(&n1).await;

    *layout(&n1).faults.probe_hangs.lock() = Some(HELD_PROBE);
    // Arm the lost renewal right after a renewal, so the next one is lost.
    let seen = layout(&n1).faults.renewals.lock().len();
    let by = Instant::now() + Duration::from_secs(15);
    while layout(&n1).faults.renewals.lock().len() == seen {
        assert!(Instant::now() < by, "no renewal");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    layout(&n1)
        .faults
        .unanswered_renewals
        .store(1, Ordering::Release);
    let from = Instant::now();
    while from.elapsed() < Duration::from_secs(20) {
        assert!(
            n1.cluster().has_valid_lease(),
            "the lease lapsed {:?} after the renewal before the lost one",
            from.elapsed()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        layout(&n1)
            .faults
            .unanswered_renewals
            .load(Ordering::Acquire),
        0,
        "the lost renewal never happened"
    );
    let (longest, renewals) = longest_gap(&n1, from);
    eprintln!("{renewals} renewals in 20 s; longest gap {longest:?}");
}

/// An exclusion is still noticed by the write-role check now that it runs
/// on its own task (gate section 9.1, step b; the deployment guide: "its
/// write-role check"). Every renewal gets no answer, so neither a renewal
/// nor a join can notice the revocation: only the check can. It must do so
/// within one interval plus one request, and before the operator's wait
/// ends.
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn layout2_the_write_role_check_notices_an_exclusion_on_its_own() {
    let Some(env) = Env::read() else {
        return;
    };
    let operator = env.reset().await;
    let (password, key) = env.provision(&operator, "n1", false).await;
    let n1 = env.node("n1", password, key).await;
    renewing(&n1).await;
    layout(&n1)
        .faults
        .unanswered_renewals
        .store(usize::MAX, Ordering::Release);

    let started = Instant::now();
    let complete_at = operator
        .exclude(&ClusterNodeId::new("n1").unwrap())
        .await
        .expect("excludes");
    let revoked = started.elapsed();
    while !n1.cluster().excluded() {
        assert!(
            Instant::now() < complete_at,
            "n1 did not notice its exclusion before the operator's wait ended"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let detected = started.elapsed();
    eprintln!("revocations applied after {revoked:?}; exclusion noticed after {detected:?}");
    // One interval (3 s) plus one check (well under its 5 s timeout here).
    assert!(
        detected <= revoked + Duration::from_secs(8),
        "noticed {detected:?} after the exclusion started"
    );
    assert!(!n1.cluster().has_valid_lease());
    assert!(reasons(&n1).await.contains(&"excluded".to_owned()));
}

/// One write-role check notices an exclusion while the node still holds its
/// lease locally, with no renewal or join in between: the check alone does
/// it ([`crate::cluster::ClusterNode::check_write_role`]).
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn layout2_one_write_role_check_notices_an_exclusion() {
    let Some(env) = Env::read() else {
        return;
    };
    let operator = env.reset().await;
    let (password, key) = env.provision(&operator, "n1", false).await;
    let n1 = env.manual_node("n1", password, key).await;
    let cluster = n1.cluster();
    cluster.check_write_role().await;
    assert!(!cluster.excluded());
    assert!(cluster.has_valid_lease());

    operator
        .exclude(&ClusterNodeId::new("n1").unwrap())
        .await
        .expect("excludes");
    assert!(cluster.has_valid_lease(), "nothing noticed yet");
    cluster.check_write_role().await;
    assert!(cluster.excluded());
    assert!(!cluster.has_valid_lease());
    assert!(reasons(&n1).await.contains(&"excluded".to_owned()));
}

/// Runs `knotrel-server cluster <args>` on the stopped node `name`, whose
/// data directory is `dir`, with that node's settings for this etcd.
async fn node_command(
    env: &Env,
    name: &str,
    dir: &TempDir,
    args: &[&str],
) -> Result<String, String> {
    let password = env.file(
        &format!("{name}.password"),
        format!("{name}-password").as_bytes(),
    );
    let endpoints = env.endpoints.join(",");
    let lookup = |setting: &str| match setting {
        "KNOTREL_DATA_DIR" => Some(dir.0.display().to_string()),
        "KNOTREL_CLUSTER_NODE_ID" => Some(name.to_owned()),
        "KNOTREL_CLUSTER_ETCD_ENDPOINTS" => Some(endpoints.clone()),
        "KNOTREL_CLUSTER_ETCD_CA_FILE" => Some(env.ca.display().to_string()),
        "KNOTREL_CLUSTER_ETCD_CERT_FILE" => Some(env.cert.display().to_string()),
        "KNOTREL_CLUSTER_ETCD_KEY_FILE" => Some(env.key.display().to_string()),
        "KNOTREL_CLUSTER_ETCD_AUTH" => Some("password".to_owned()),
        "KNOTREL_CLUSTER_ETCD_PASSWORD_FILE" => Some(password.display().to_string()),
        _ => None,
    };
    let args: Vec<String> = args.iter().map(|arg| (*arg).to_owned()).collect();
    let mut out = Vec::new();
    crate::run_operator_command(&args, &lookup, &mut out)
        .await
        .map_err(|error| error.to_string())?;
    let text = String::from_utf8(out).unwrap();
    eprint!("{name}$ cluster {}\n{text}", args.join(" "));
    Ok(text)
}

/// The etcd cluster ID this environment's endpoints reach.
async fn etcd_id(env: &Env) -> String {
    let root = env.file("root", ROOT_PASSWORD.as_bytes());
    let auth = knotrel_cluster::EtcdAuth::password("root", root);
    let any = ClusterNodeId::new("any").unwrap();
    let read = knotrel_cluster::read_catalog_rebuild(&env.config(), &auth, &any, 128);
    read.await.unwrap().0.to_string()
}

/// Asserts that `result` was refused with a message containing `text`.
#[track_caller]
fn refused_with(result: Result<String, String>, text: &str) {
    let message = result.expect_err("a refusal");
    assert!(message.contains(text), "expected {text:?}: {message}");
}

/// Publishes the local catalog of `dir` with every recorded epoch changed
/// by `change`, as a server that ran in between would have.
fn change_epochs(dir: &TempDir, change: impl Fn(u64) -> u64) {
    use knotrel_storage::catalog::{Catalog, CatalogStore, LocalCatalogStore};
    let store = LocalCatalogStore::open_for_rebuild(&dir.0, Default::default()).unwrap();
    let old = store.load().unwrap();
    let graphs = old.graphs().cloned().map(|mut graph| {
        if let Some(stamp) = &mut graph.ownership {
            stamp.epoch = change(stamp.epoch);
        }
        graph
    });
    let mut catalog = Catalog::from_parts(graphs, old.creations().to_vec()).unwrap();
    catalog
        .set_etcd_cluster_id(old.etcd_cluster_id().unwrap())
        .unwrap();
    store.publish(&catalog).unwrap();
}

/// The recovery of a lost etcd (ADR 0053 part A) end to end. A graph moves
/// from n1 to n2 after the last etcd snapshot, then etcd is lost. The
/// restored snapshot, which names n1 as the owner, is refused by the nodes
/// and by the rebuild; on a new, empty etcd the rebuild finds every graph
/// where it was, and the nodes serve every acknowledged write.
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn layout2_a_lost_etcd_is_rebuilt_from_the_nodes_inventories() {
    let Some(env) = Env::read() else {
        return;
    };
    let operator = env.reset().await;
    let (p1, k1) = env.provision(&operator, "n1", false).await;
    let (p2, k2) = env.provision(&operator, "n2", false).await;
    let dirs = [
        Arc::new(TempDir::new("l2-rebuild-n1")),
        Arc::new(TempDir::new("l2-rebuild-n2")),
    ];
    let (n1, r1) = env.process("n1", p1, k1, Arc::clone(&dirs[0])).await;
    let (n2, r2) = env.process("n2", p2, k2, Arc::clone(&dirs[1])).await;
    let moved = create(&n1, json!({"mode": "durable"})).await;
    let stays = create(&n2, json!({"mode": "durable"})).await;
    link(&n1, &moved, 0).await;
    link(&n2, &stays, 0).await;
    let managed = crate::migration::test_support::fed(&n1, 2).await;
    let path = format!("/v1/graphs/{managed}/snapshots");
    let (status, body) = post_json(&n1.app, &path, json!({})).await;
    assert!(status.is_success(), "{body}");
    let managed_at = position(&n1, &managed).await;

    // The last etcd snapshot, restored later; then the graph moves and
    // accepts a write the snapshot knows nothing of.
    let hook = PathBuf::from(std::env::var("KNOTREL_TEST_L2_HOOKS").unwrap()).join("restore.sh");
    let restored =
        tokio::task::spawn_blocking(move || std::process::Command::new(hook).status().unwrap());
    assert!(restored.await.unwrap().success());
    move_to(&n1, &moved, "n2", 2).await;
    serving(&n2, &moved, 10).await;
    let moved_at = position(&n2, &moved).await;
    // n1 deletes its copy; kept, it would refuse a later move back.
    let deadline = Instant::now() + Duration::from_secs(30);
    let kept = || n1.cluster().data_dir().catalog().snapshot();
    while kept().graph(&moved).is_some() {
        assert!(Instant::now() < deadline, "n1 keeps the moved graph");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    for (node, runtime) in [(n1, r1), (n2, r2)] {
        tokio::task::spawn_blocking(move || runtime.shutdown_timeout(Duration::from_secs(10)))
            .await
            .unwrap();
        drop(node);
    }

    let lost = etcd_id(&env).await;
    let new = Env {
        endpoints: vec![std::env::var("KNOTREL_TEST_L2_RESTORE").unwrap()],
        ..env.clone()
    };
    let id = etcd_id(&new).await;
    assert_ne!(id, lost);
    let files = ["n1", "n2"].map(|name| new.secrets.join(format!("{name}.inventory")));
    for ((name, dir), file) in ["n1", "n2"].into_iter().zip(&dirs).zip(&files) {
        std::fs::remove_file(file).ok();
        let out = file.to_str().unwrap();
        let taken = node_command(&new, name, dir, &["inventory", "--out", out]).await;
        assert_eq!(field(&taken.unwrap(), "unusable_copies"), "0");
    }
    let [f1, f2] = files.each_ref().map(|file| file.to_str().unwrap());
    let rebuild = |last: &'static str| {
        let args = ["rebuild-catalog", "--nodes", "n1,n2", "--inventory", f1];
        [&args[..], &["--inventory", f2, "--disks-intact", last]].concat()
    };
    // The restored snapshot is no base for a rebuild, and no node joins it.
    refused_with(
        cluster_command(&new, &rebuild("--yes")).await,
        "holds more than",
    );
    refused_with(
        node_command(&new, "n1", &dirs[0], &["repin", &id, "--yes"]).await,
        "holds no rebuilt catalog",
    );

    // A new, empty etcd, provisioned.
    let operator = new.reset().await;
    let (p1, k1) = new.provision(&operator, "n1", false).await;
    let (p2, k2) = new.provision(&operator, "n2", false).await;
    let without_n2 = &rebuild("--yes")[..5];
    let without_n2 = [without_n2, &["--disks-intact", "--yes"]].concat();
    refused_with(cluster_command(&new, &without_n2).await, "n2");
    refused_with(
        cluster_command(&env, &rebuild("--yes")).await,
        "already belong to",
    );
    let done = cluster_command(&new, &rebuild("--yes")).await.unwrap();
    assert_eq!(field(&done, "graphs"), "3");
    assert!(
        done.contains(&format!("{moved} owner n2 epoch 2")),
        "{done}"
    );

    refused_with(
        node_command(&new, "n1", &dirs[0], &["repin", &lost, "--yes"]).await,
        "reach etcd cluster",
    );
    refused_with(
        node_command(&env, "n1", &dirs[0], &["repin", &id, "--yes"]).await,
        "reach etcd cluster",
    );
    change_epochs(&dirs[0], |epoch| epoch + 1);
    refused_with(
        node_command(&new, "n1", &dirs[0], &["repin", &id, "--yes"]).await,
        "changed after the inventory",
    );
    change_epochs(&dirs[0], |epoch| epoch - 1);
    for (name, dir) in ["n1", "n2"].into_iter().zip(&dirs) {
        for expected in ["next: start the node", "already_repinned: true"] {
            let text = node_command(&new, name, dir, &["repin", &id, "--yes"])
                .await
                .unwrap();
            assert!(text.contains(expected), "{text}");
        }
    }

    let limit = Duration::from_secs(60);
    let n1 = new.node_on("n1", p1, k1, Some(Arc::clone(&dirs[0]))).await;
    let n2 = new.node_on("n2", p2, k2, Some(Arc::clone(&dirs[1]))).await;
    owned_by(&n1, &managed, "n1", 2, limit).await;
    owned_by(&n1, &moved, "n2", 3, limit).await;
    owned_by(&n1, &stays, "n2", 2, limit).await;
    assert_eq!(position(&n2, &moved).await, moved_at);
    // Restored from its snapshot, as after any restart: a new generation,
    // not ready before its feeder's next barrier.
    let restored = send(
        &n1,
        "GET",
        &format!("/v1/graphs/{managed}/stats"),
        None,
        None,
    )
    .await;
    assert_eq!(restored.body["edge_count"], managed_at.1);
    assert_ne!(restored.body["sync_status"], "ready");
    serves_with(&n2, &moved, &[0, 10], 20).await;
    serves_with(&n2, &stays, &[0], 20).await;
    // The new cluster works as any other: the graph moves again.
    move_to(&n2, &moved, "n1", 4).await;
    serving(&n1, &moved, 30).await;
    // A copy kept in quarantine comes back as a new graph, which the node
    // enters in the catalog with its own etcd role.
    let tenant = knotrel_runtime::TenantId::local_default();
    n2.cluster().quarantine_durably(&tenant, &stays).await;
    let path = format!("/v1/cluster/copies/{stays}/release");
    let released = send(&n2, "POST", &path, None, None).await;
    assert_eq!(released.status, StatusCode::CREATED, "{}", released.body);
    let new_id = released.body["id"].as_str().unwrap();
    owned_by(&n1, new_id, "n2", 1, limit).await;
    serves_with(&n2, new_id, &[0], 20).await;
}
