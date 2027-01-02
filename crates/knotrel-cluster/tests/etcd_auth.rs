//! Per-node etcd authentication against a real etcd ([ADR 0035]).
//!
//! - **Per-node roles** (decision 3): two nodes, each with its own etcd user
//!   and the roles `knotrel-read`, `knotrel-write` and `knotrel-node-<id>`,
//!   run every write operation of the control plane under `/knotrel/`. etcd
//!   checks the permission of every operation of a transaction, the branch
//!   it does not execute included, so a run that succeeds shows that no
//!   code path needs to write another node's registration. A node's attempt
//!   to take another node's registration or to revoke its lease is refused.
//! - **Rolling enablement:** nodes in `transition` work without a token
//!   while authentication is off, authenticate once root turns it on, and
//!   move to `password`. An unexpected disable then stops every write, and
//!   turning authentication on again lets them continue.
//! - **Revocation:** root revokes a node's roles and its lease. Writes are
//!   refused at once; lease keep-alives are not, because etcd does not
//!   authorize them (threat model T8.19), so the procedure ends with root
//!   revoking the lease.
//!
//! These tests turn authentication on and off, so they need an etcd of
//! their own: `KNOTREL_TEST_ETCD_AUTH_ENDPOINTS`, with
//! `KNOTREL_TEST_ETCD_CA` and a client certificate without a common name in
//! `KNOTREL_TEST_ETCD_AUTH_CERT` and `KNOTREL_TEST_ETCD_AUTH_KEY`.
//! `scripts/start-test-etcd.sh` starts one. Without these settings each
//! test returns at once; with `KNOTREL_TEST_ETCD_REQUIRED=1` a missing
//! setting fails instead. The tests use the ADR's prefix `/knotrel/` and
//! run one at a time; each starts from an empty store with authentication
//! off and only root defined. Root's administration requests go through
//! `curl`, as an operator's would go through `etcdctl`.
//!
//! [ADR 0035]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0035-per-node-etcd-authentication.md

use std::path::PathBuf;
use std::process::Command;
use std::time::Duration;

use knotrel_cluster::{
    AuthProbe, ClaimRequest, ClusterNodeId, Conflict, ControlPlane, ControlPlaneError,
    CutoverPosition, Drain, Epoch, EtcdAuth, EtcdConfig, EtcdControlPlane, GraphId, LeaseId,
    LeaseTtl, MigrationState, NewGraph, NewMigration, NewMoveRequest, NodeRegistration,
    ReservationRequest, Room, TenantId, TransferRequest, TransferToken, WatchScope,
};
use serde_json::{Value, json};

/// The key prefix of decision 3.
const PREFIX: &str = "/knotrel/";
const ROOT_PASSWORD: &str = "root-test-password";
const TTL: u64 = 60;
const NOW: u64 = 1_700_000_000_000;

/// One test at a time: they share the store and its authentication state.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn setting(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

/// The settings of the authentication etcd, or `None` when it is not
/// configured.
struct Settings {
    endpoints: Vec<String>,
    ca: String,
    cert: String,
    key: String,
}

impl Settings {
    fn read() -> Option<Self> {
        let settings = [
            "KNOTREL_TEST_ETCD_AUTH_ENDPOINTS",
            "KNOTREL_TEST_ETCD_CA",
            "KNOTREL_TEST_ETCD_AUTH_CERT",
            "KNOTREL_TEST_ETCD_AUTH_KEY",
        ]
        .map(setting);
        let configured = settings.iter().all(Option::is_some);
        assert!(
            configured || setting("KNOTREL_TEST_ETCD_REQUIRED").is_none(),
            "KNOTREL_TEST_ETCD_REQUIRED is set but the etcd authentication settings are missing"
        );
        let [endpoints, ca, cert, key] = settings;
        Some(Self {
            endpoints: endpoints?.split(',').map(str::to_owned).collect(),
            ca: ca?,
            cert: cert?,
            key: key?,
        })
    }

    fn config(&self) -> EtcdConfig {
        let mut config = EtcdConfig::new(
            self.endpoints.clone(),
            self.ca.clone(),
            self.cert.clone(),
            self.key.clone(),
        );
        config.prefix = PREFIX.to_owned();
        config
    }
}

fn b64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let n = chunk
            .iter()
            .enumerate()
            .fold(0_u32, |n, (i, &byte)| n | u32::from(byte) << (16 - 8 * i));
        for i in 0..4 {
            if i <= chunk.len() {
                out.push(char::from(ALPHABET[(n >> (18 - 6 * i) & 63) as usize]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

/// The end of the range of keys starting with `prefix`.
fn prefix_end(prefix: &str) -> String {
    let mut bytes = prefix.as_bytes().to_vec();
    *bytes.last_mut().unwrap() += 1;
    String::from_utf8(bytes).unwrap()
}

/// Root, administering the store through etcd's JSON gateway.
struct Root<'a> {
    settings: &'a Settings,
    token: Option<String>,
}

impl<'a> Root<'a> {
    /// Root on a store reset to: authentication off, no key under
    /// `/knotrel/`, no lease, no user or role but root.
    fn reset(settings: &'a Settings) -> Self {
        let mut root = Self {
            settings,
            token: None,
        };
        if root.auth_enabled() {
            root.authenticate();
            root.call("/v3/auth/disable", &json!({}));
            root.token = None;
        }
        // With authentication off, root itself can go: it comes back with
        // the password of these tests.
        for user in root.names("/v3/auth/user/list", "users") {
            root.call("/v3/auth/user/delete", &json!({"name": user}));
        }
        for role in root.names("/v3/auth/role/list", "roles") {
            root.call("/v3/auth/role/delete", &json!({"role": role}));
        }
        root.call(
            "/v3/auth/user/add",
            &json!({"name": "root", "password": ROOT_PASSWORD}),
        );
        root.call("/v3/auth/role/add", &json!({"name": "root"}));
        root.call(
            "/v3/auth/user/grant",
            &json!({"user": "root", "role": "root"}),
        );
        let leases = root.call("/v3/lease/leases", &json!({}));
        for lease in leases["leases"].as_array().into_iter().flatten() {
            let _ = root.try_call("/v3/lease/revoke", &json!({"ID": lease["ID"]}));
        }
        root.call(
            "/v3/kv/deleterange",
            &json!({"key": b64(PREFIX.as_bytes()), "range_end": b64(prefix_end(PREFIX).as_bytes())}),
        );
        root
    }

    fn curl(&self, path: &str, body: &Value, token: Option<&str>) -> Value {
        let url = format!("{}{path}", self.settings.endpoints[0]);
        let mut command = Command::new("curl");
        command
            .args(["-s", "--max-time", "10", "--cacert", &self.settings.ca])
            .args(["--cert", &self.settings.cert, "--key", &self.settings.key])
            .args(["-X", "POST", &url, "-d", &body.to_string()]);
        if let Some(token) = token {
            command.args(["-H", &format!("Authorization: {token}")]);
        }
        let output = command.output().expect("curl runs");
        assert!(output.status.success(), "curl {path}: {output:?}");
        serde_json::from_slice(&output.stdout).unwrap_or_else(|error| {
            panic!(
                "{path}: {error}: {}",
                String::from_utf8_lossy(&output.stdout)
            )
        })
    }

    fn try_call(&self, path: &str, body: &Value) -> Result<Value, String> {
        let answer = self.curl(path, body, self.token.as_deref());
        match answer.get("code").and_then(Value::as_u64) {
            Some(code) if code != 0 => Err(answer["message"].as_str().unwrap_or("").to_owned()),
            _ => Ok(answer),
        }
    }

    fn call(&self, path: &str, body: &Value) -> Value {
        self.try_call(path, body)
            .unwrap_or_else(|error| panic!("{path} {body}: {error}"))
    }

    fn names(&self, path: &str, field: &str) -> Vec<String> {
        let answer = self.call(path, &json!({}));
        answer[field]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|name| name.as_str().map(str::to_owned))
            .collect()
    }

    /// Whether etcd refuses a request without a token.
    fn auth_enabled(&self) -> bool {
        let answer = self.curl(
            "/v3/kv/range",
            &json!({"key": b64(b"/"), "count_only": true}),
            None,
        );
        answer["message"]
            .as_str()
            .is_some_and(|message| message.contains("user name is empty"))
    }

    fn authenticate(&mut self) {
        let answer = self.curl(
            "/v3/auth/authenticate",
            &json!({"name": "root", "password": ROOT_PASSWORD}),
            None,
        );
        let token = answer["token"].as_str().expect("root authenticates");
        self.token = Some(token.to_owned());
    }

    /// `etcdctl auth enable`.
    fn enable(&mut self) {
        self.call("/v3/auth/enable", &json!({}));
        self.authenticate();
    }

    /// `etcdctl auth disable`.
    fn disable(&mut self) {
        self.call("/v3/auth/disable", &json!({}));
        self.token = None;
    }

    fn grant(&self, role: &str, perm: &str, key: &str, end: Option<&str>) {
        let mut perm = json!({"permType": perm, "key": b64(key.as_bytes())});
        if let Some(end) = end {
            perm["range_end"] = json!(b64(end.as_bytes()));
        }
        self.call("/v3/auth/role/grant", &json!({"name": role, "perm": perm}));
    }

    /// The shared roles of decision 3.
    fn shared_roles(&self) {
        let p = PREFIX;
        self.call("/v3/auth/role/add", &json!({"name": "knotrel-read"}));
        self.grant("knotrel-read", "READ", p, Some(&prefix_end(p)));
        self.call("/v3/auth/role/add", &json!({"name": "knotrel-write"}));
        let admin = format!("{p}admin/");
        let nodes = format!("{p}nodes/");
        self.grant("knotrel-write", "WRITE", p, Some(&admin));
        self.grant("knotrel-write", "WRITE", &prefix_end(&admin), Some(&nodes));
        self.grant(
            "knotrel-write",
            "WRITE",
            &prefix_end(&nodes),
            Some(&prefix_end(p)),
        );
    }

    /// Node `id`'s user, with the three roles of decision 3.
    fn add_node(&self, id: &str, password: &str) {
        let role = format!("knotrel-node-{id}");
        self.call(
            "/v3/auth/user/add",
            &json!({"name": id, "password": password}),
        );
        self.call("/v3/auth/role/add", &json!({"name": role}));
        self.grant(&role, "WRITE", &format!("{PREFIX}nodes/{id}"), None);
        for role in ["knotrel-read", "knotrel-write", role.as_str()] {
            self.call("/v3/auth/user/grant", &json!({"user": id, "role": role}));
        }
    }

    /// `etcdctl user revoke-role`.
    fn revoke_role(&self, user: &str, role: &str) {
        self.call("/v3/auth/user/revoke", &json!({"name": user, "role": role}));
    }

    /// `etcdctl put`.
    fn put(&self, key: &str, value: &str) {
        self.call(
            "/v3/kv/put",
            &json!({"key": b64(key.as_bytes()), "value": b64(value.as_bytes())}),
        );
    }

    /// `etcdctl lease revoke`.
    fn revoke_lease(&self, lease: LeaseId) {
        self.call("/v3/lease/revoke", &json!({"ID": lease.get().to_string()}));
    }

    /// Whether `key` exists.
    fn exists(&self, key: &str) -> bool {
        let answer = self.call(
            "/v3/kv/range",
            &json!({"key": b64(key.as_bytes()), "count_only": true}),
        );
        answer["count"].as_str().is_some_and(|count| count != "0")
    }
}

/// A password file for node `id`.
fn password_file(id: &str, password: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!("knotrel-etcd-auth-{id}-{}", std::process::id()));
    std::fs::write(&path, format!("{password}\n")).unwrap();
    path
}

fn node_id(id: &str) -> ClusterNodeId {
    ClusterNodeId::new(id).unwrap()
}

fn graph(id: &str) -> GraphId {
    GraphId::new(id).unwrap()
}

/// A node on the authentication etcd: its connection, identifier and lease.
struct Node {
    cp: EtcdControlPlane,
    id: ClusterNodeId,
    lease: LeaseId,
}

impl Node {
    fn connect(settings: &Settings, auth: EtcdAuth) -> EtcdControlPlane {
        EtcdControlPlane::connect_with_auth(settings.config(), auth).expect("valid etcd settings")
    }

    async fn join(cp: EtcdControlPlane, id: &str) -> Self {
        let id = node_id(id);
        let lease = cp
            .grant_lease(LeaseTtl::from_secs(TTL).unwrap())
            .await
            .unwrap()
            .lease;
        cp.register_node(registration(&id, lease)).await.unwrap();
        Self { cp, id, lease }
    }

    fn claim(&self, graph: &GraphId, expected: u64) -> ClaimRequest {
        ClaimRequest {
            graph: graph.clone(),
            node: self.id.clone(),
            lease: self.lease,
            expected_epoch: Epoch::new(expected),
        }
    }

    fn reservation_at(&self, registration: knotrel_cluster::Revision) -> ReservationRequest {
        ReservationRequest {
            bytes: 1,
            registration,
            room: Room::UNBOUNDED,
        }
    }

    /// Creates `graph` on this node, claims it at epoch 1 and activates it.
    async fn create(&self, graph: &GraphId) -> Result<(), ControlPlaneError> {
        let registration = self.cp.node(self.id.clone()).await?.unwrap().revision;
        self.cp
            .create_graph(NewGraph {
                graph: graph.clone(),
                tenant: TenantId::named("acme").unwrap(),
                record: "{}".into(),
                owner: self.id.clone(),
                creation: None,
                tenant_max_graphs: None,
                reservation: self.reservation_at(registration),
                replica_set: None,
                now_ms: NOW,
            })
            .await?;
        let claim = self.cp.claim(self.claim(graph, 0)).await?;
        self.cp
            .activate_graph(graph.clone(), self.id.clone(), claim.value.epoch)
            .await?;
        Ok(())
    }
}

fn registration(id: &ClusterNodeId, lease: LeaseId) -> NodeRegistration {
    NodeRegistration {
        node: id.clone(),
        lease,
        client_url: format!("https://{id}.example"),
        internal_url: format!("http://{id}.internal"),
        advertised: String::new(),
    }
}

#[track_caller]
fn denied<T: std::fmt::Debug>(result: Result<T, ControlPlaneError>) {
    match result {
        Err(ControlPlaneError::Unavailable(message)) if message.contains("permission denied") => {}
        other => panic!("expected a permission refusal, got {other:?}"),
    }
}

#[tokio::test]
async fn per_node_roles_allow_every_node_operation_and_isolate_registrations() {
    let Some(settings) = Settings::read() else {
        return;
    };
    let _serial = SERIAL.lock().await;
    let mut root = Root::reset(&settings);
    root.shared_roles();
    root.add_node("n0", "n0-secret");
    root.add_node("n1", "n1-secret");
    root.enable();
    let n0_file = password_file("n0", "n0-secret");
    let n1_file = password_file("n1", "n1-secret");
    let n0 = Node::join(
        Node::connect(&settings, EtcdAuth::password("n0", &n0_file)),
        "n0",
    )
    .await;
    let n1 = Node::join(
        Node::connect(&settings, EtcdAuth::password("n1", &n1_file)),
        "n1",
    )
    .await;
    assert_eq!(
        n0.cp.probe_auth().await.unwrap(),
        AuthProbe::Enabled { rollback: false }
    );
    assert!(n0.cp.keep_alive(n0.lease).await.unwrap().as_secs() > 0);
    let mut watcher = n1
        .cp
        .watch(WatchScope::Catalog, n1.cp.current_revision().await.unwrap())
        .await
        .unwrap();

    // Creation, record update, deletion.
    let g = graph("g_roles");
    n0.create(&g).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), watcher.next())
        .await
        .expect("the watch sees the creation")
        .unwrap();
    let entry = n0.cp.graph(g.clone()).await.unwrap().unwrap();
    let entry = n0
        .cp
        .update_record(g.clone(), entry.revision, "{\"name\":\"h\"}".into())
        .await
        .unwrap();

    // Drain, marked by another node and cleared.
    let drain = Drain {
        node: n0.id.clone(),
        force: false,
        requested_at_ms: NOW,
    };
    n1.cp.mark_drain(drain).await.unwrap();
    n1.cp.clear_drain(n0.id.clone()).await.unwrap();

    // A move request reserving on n1, failed and removed.
    let n1_registration = n1.cp.node(n1.id.clone()).await.unwrap().unwrap().revision;
    let request = n0
        .cp
        .request_move(NewMoveRequest {
            graph: g.clone(),
            destination: n1.id.clone(),
            reservation: n1.reservation_at(n1_registration),
            now_ms: NOW,
        })
        .await
        .unwrap();
    let failed = n1
        .cp
        .fail_move(g.clone(), request.revision, "no copy".into())
        .await
        .unwrap();
    n0.cp.remove_move(g.clone(), failed.revision).await.unwrap();

    // A move from n0 to n1: begun by the destination, cut over by the
    // source, committed, released and claimed at the next epoch.
    let token = TransferToken::generate().unwrap();
    let record = n1
        .cp
        .begin_migration(NewMigration {
            graph: g.clone(),
            source: n0.id.clone(),
            destination: n1.id.clone(),
            token: token.clone(),
        })
        .await
        .unwrap();
    let verified = n0
        .cp
        .verify_transfer(TransferRequest {
            graph: g.clone(),
            epoch: Epoch::new(1),
            destination: n1.id.clone(),
            token: token.expose_hex(),
        })
        .await
        .unwrap();
    assert_eq!(verified.revision, record.revision);
    let cutover = n0
        .cp
        .enter_cutover(g.clone(), record.revision, CutoverPosition(1))
        .await
        .unwrap();
    let committed = n1
        .cp
        .commit_migration(g.clone(), cutover.revision)
        .await
        .unwrap();
    assert!(matches!(
        committed.value.state,
        MigrationState::Committed { .. }
    ));
    n0.cp
        .release(g.clone(), n0.id.clone(), Epoch::new(1))
        .await
        .unwrap();
    let claim = n1.cp.claim(n1.claim(&g, 1)).await.unwrap();
    assert_eq!(claim.value.epoch, Epoch::new(2));
    n1.cp
        .clear_migration(g.clone(), committed.revision)
        .await
        .unwrap();

    // A second move, aborted.
    let record = n0
        .cp
        .begin_migration(NewMigration {
            graph: g.clone(),
            source: n1.id.clone(),
            destination: n0.id.clone(),
            token: TransferToken::generate().unwrap(),
        })
        .await
        .unwrap();
    let aborted = n1
        .cp
        .abort_migration(g.clone(), record.revision)
        .await
        .unwrap();
    n1.cp
        .clear_migration(g.clone(), aborted.revision)
        .await
        .unwrap();

    // Adoption of another node's graph, then deletion.
    let adopted_graph = graph("g_adopted");
    n0.create(&adopted_graph).await.unwrap();
    n0.cp.revoke_lease(n0.lease).await.unwrap();
    let adopted = n1
        .cp
        .adopt(n1.claim(&adopted_graph, 1), n0.id.clone())
        .await
        .unwrap();
    assert_eq!(adopted.value.epoch, Epoch::new(2));
    // While n0 is not registered, n1 cannot register in its place: the
    // write passes n1's own checks and etcd refuses it.
    denied(n1.cp.register_node(registration(&n0.id, n1.lease)).await);
    assert!(n1.cp.node(n0.id.clone()).await.unwrap().is_none());
    let n0 = Node::join(n0.cp, "n0").await;
    for id in [&g, &adopted_graph] {
        let entry = n1.cp.graph(id.clone()).await.unwrap().unwrap();
        let deleting = n1
            .cp
            .mark_deleting(id.clone(), entry.revision)
            .await
            .unwrap();
        n1.cp
            .remove_graph(id.clone(), deleting.revision, n1.id.clone())
            .await
            .unwrap();
    }
    let _ = entry;

    // Nor revoke n0's lease, which holds n0's registration.
    denied(n1.cp.revoke_lease(n0.lease).await);
    let current = n1.cp.node(n0.id.clone()).await.unwrap().unwrap();
    assert_eq!(current.value.lease, n0.lease);
    assert!(n0.cp.keep_alive(n0.lease).await.is_ok());
    // Nor write an operator record.
    assert!(!root.exists(&format!("{PREFIX}admin/etcd-auth")));

    n0.cp.revoke_lease(n0.lease).await.unwrap();
    n1.cp.revoke_lease(n1.lease).await.unwrap();
    root.disable();
    for file in [n0_file, n1_file] {
        let _ = std::fs::remove_file(file);
    }
}

#[tokio::test]
async fn a_rolling_enablement_moves_nodes_from_none_through_transition_to_password() {
    let Some(settings) = Settings::read() else {
        return;
    };
    let _serial = SERIAL.lock().await;
    let mut root = Root::reset(&settings);
    // Step 1: users and roles while authentication is off.
    root.shared_roles();
    root.add_node("n0", "n0-secret");
    root.add_node("n1", "n1-secret");
    let files = [
        password_file("n0", "n0-secret"),
        password_file("n1", "n1-secret"),
    ];

    // Step 2: a node in `none` and one in `transition` both work without
    // a token while authentication is off.
    let n0 = Node::join(Node::connect(&settings, EtcdAuth::none()), "n0").await;
    let n1 = Node::join(
        Node::connect(&settings, EtcdAuth::transition("n1", &files[1], false)),
        "n1",
    )
    .await;
    assert_eq!(n0.cp.probe_auth().await.unwrap(), AuthProbe::NotUsed);
    assert_eq!(n1.cp.probe_auth().await.unwrap(), AuthProbe::Migrating);
    n0.create(&graph("g_none")).await.unwrap();
    n1.create(&graph("g_transition")).await.unwrap();
    // A rolling restart of n0 into `transition`.
    n0.cp.revoke_lease(n0.lease).await.unwrap();
    let n0 = Node::join(
        Node::connect(&settings, EtcdAuth::transition("n0", &files[0], false)),
        "n0",
    )
    .await;

    // Step 3: root turns authentication on. Both nodes authenticate and
    // continue: the refusal of a request without a token applied nothing,
    // and the retry carries a token.
    root.enable();
    for node in [&n0, &n1] {
        assert!(node.cp.keep_alive(node.lease).await.unwrap().as_secs() > 0);
        assert_eq!(
            node.cp.probe_auth().await.unwrap(),
            AuthProbe::Enabled { rollback: false }
        );
    }
    n0.create(&graph("g_enabled")).await.unwrap();
    // A node in `none` now gets a definite refusal from its probe, not a
    // lost answer: it can do nothing without credentials.
    let none = Node::connect(&settings, EtcdAuth::none());
    assert!(matches!(
        none.probe_auth().await,
        Err(ControlPlaneError::Invalid(message)) if message.contains("user name is empty")
    ));

    // Step 4: a rolling restart into `password`.
    let mut nodes = Vec::new();
    for (node, file) in [n0, n1].into_iter().zip(&files) {
        node.cp.revoke_lease(node.lease).await.unwrap();
        let cp = Node::connect(&settings, EtcdAuth::password(node.id.as_str(), file));
        nodes.push(Node::join(cp, node.id.as_str()).await);
    }
    let (n1, n0) = (nodes.pop().unwrap(), nodes.pop().unwrap());
    n1.create(&graph("g_password")).await.unwrap();

    // An unexpected disable: the next probe finds it and every request
    // fails before it is sent, keep-alives included.
    root.disable();
    for node in [&n0, &n1] {
        let probe = node.cp.probe_auth().await.unwrap();
        assert_eq!(probe, AuthProbe::Disabled);
        assert!(probe.stops_the_node());
        assert!(matches!(
            node.cp.keep_alive(node.lease).await,
            Err(ControlPlaneError::Unavailable(_))
        ));
    }
    assert!(n1.create(&graph("g_refused")).await.is_err());
    assert!(!root.exists(&format!("{PREFIX}graphs/g_refused")));

    // Authentication on again: the nodes continue.
    root.enable();
    for node in [&n0, &n1] {
        assert_eq!(
            node.cp.probe_auth().await.unwrap(),
            AuthProbe::Enabled { rollback: false }
        );
        assert!(node.cp.keep_alive(node.lease).await.is_ok());
    }

    // An intended rollback: root's record, read while authentication is
    // on, lets the nodes continue without a token once it is off.
    root.put(&format!("{PREFIX}admin/etcd-auth"), "rollback");
    for node in [&n0, &n1] {
        assert_eq!(
            node.cp.probe_auth().await.unwrap(),
            AuthProbe::Enabled { rollback: true }
        );
    }
    root.disable();
    for node in [&n0, &n1] {
        let probe = node.cp.probe_auth().await.unwrap();
        assert_eq!(probe, AuthProbe::RolledBack);
        assert!(!probe.stops_the_node());
        assert!(node.cp.keep_alive(node.lease).await.is_ok());
    }
    n0.create(&graph("g_rolled_back")).await.unwrap();

    for file in files {
        let _ = std::fs::remove_file(file);
    }
}

#[tokio::test]
async fn revoking_a_node_refuses_its_writes_and_root_ends_its_lease() {
    let Some(settings) = Settings::read() else {
        return;
    };
    let _serial = SERIAL.lock().await;
    let mut root = Root::reset(&settings);
    root.shared_roles();
    root.add_node("n0", "n0-secret");
    root.add_node("n1", "n1-secret");
    root.enable();
    let files = [
        password_file("n0", "n0-secret"),
        password_file("n1", "n1-secret"),
    ];
    let n0 = Node::join(
        Node::connect(&settings, EtcdAuth::password("n0", &files[0])),
        "n0",
    )
    .await;
    let n1 = Node::join(
        Node::connect(&settings, EtcdAuth::password("n1", &files[1])),
        "n1",
    )
    .await;
    n0.create(&graph("g_before")).await.unwrap();

    // Revoke n0: its write roles, then its registration role.
    root.revoke_role("n0", "knotrel-write");
    root.revoke_role("n0", &format!("knotrel-node-{}", n0.id));
    // Each refusal is a refusal, never an unknown outcome, and applies
    // nothing.
    denied(n0.create(&graph("g_after")).await);
    assert!(!root.exists(&format!("{PREFIX}graphs/g_after")));
    denied(n0.cp.register_node(registration(&n0.id, n0.lease)).await);
    // The other node is unaffected.
    n1.create(&graph("g_other")).await.unwrap();

    // Residual (T8.19): etcd does not authorize keep-alives, so a revoked
    // node keeps its lease alive until root revokes the lease.
    assert!(n0.cp.keep_alive(n0.lease).await.is_ok());
    root.revoke_lease(n0.lease);
    assert!(n0.cp.keep_alive(n0.lease).await.is_err());
    assert!(n1.cp.node(n0.id.clone()).await.unwrap().is_none());
    assert!(n1.cp.claim_of(graph("g_before")).await.unwrap().is_none());

    // Without its write roles the node cannot take its graph back.
    let lease = n0
        .cp
        .grant_lease(LeaseTtl::from_secs(TTL).unwrap())
        .await
        .unwrap()
        .lease;
    denied(n0.cp.register_node(registration(&n0.id, lease)).await);
    // Unregistered, it cannot claim either.
    let claim = n0
        .cp
        .claim(ClaimRequest {
            lease,
            ..n0.claim(&graph("g_before"), 1)
        })
        .await;
    assert!(
        matches!(
            claim,
            Err(ControlPlaneError::Conflict(Conflict::NodeNotRegistered))
        ),
        "{claim:?}"
    );

    // Deleting the user refuses its token and its password: the probe
    // reports it, and nothing else changes.
    root.call("/v3/auth/user/delete", &json!({"name": "n0"}));
    assert_eq!(n0.cp.probe_auth().await.unwrap(), AuthProbe::Refused);
    assert_eq!(
        n1.cp.probe_auth().await.unwrap(),
        AuthProbe::Enabled { rollback: false }
    );

    root.disable();
    for file in files {
        let _ = std::fs::remove_file(file);
    }
}
