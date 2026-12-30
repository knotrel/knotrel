//! The layout upgrade (#409 W4, ADR 0037 decision 9) against the
//! three-member etcd of `scripts/etcd-layout2-check.sh`: a layout-1 cluster
//! with the ADR 0035 roles, its history (creations, a handover, a deletion,
//! an unconfirmed creation, creation keys, a named tenant), the upgrade,
//! layout-2 nodes on the result, the rollback, the finalization, every
//! refusal, an interruption before every write, lost answers, a corrupted
//! rewrite, leader changes and a partition during the upgrade, and the
//! verified backup restored into a throwaway member.

mod rebuild;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering::SeqCst;

use super::*;
use crate::etcd::layout2::upgrade::{
    self, CRASHED, NodeKey, PlanStep, Prepared, UPGRADE_NAME, Upgrade, WRITE_ROLE,
};
use crate::ids::{CreationKey, RequestDigest};
use crate::model::{CatalogEntry, CreationRequest, Drain};

const PREFIX: &str = EtcdConfig::DEFAULT_PREFIX;
const NAMES: [&str; 3] = ["n1", "n2", "n3"];

fn password(name: &str) -> String {
    format!("{name}-password")
}

fn root(env: &Env) -> EtcdControlPlane {
    env.client("root", ROOT_PASSWORD)
}

async fn call(etcd: &EtcdControlPlane, path: &str, body: serde_json::Value) -> serde_json::Value {
    etcd.call(path, &body)
        .await
        .unwrap_or_else(|failure| panic!("{path} {body}: {failure:?}"))
}

fn perm(kind: &str, key: &[u8], end: Option<&[u8]>) -> serde_json::Value {
    let mut perm = json!({"permType": kind, "key": base64_encode(key)});
    if let Some(end) = end {
        perm["range_end"] = json!(base64_encode(end));
    }
    perm
}

/// A layout-1 cluster: etcd wiped, authentication on, the three roles of
/// ADR 0035 decision 3 for every node of `names`. Returns each node's
/// signing key (PKCS#8) and its [`NodeKey`].
async fn layout1(env: &Env, names: &[&str]) -> Vec<(Vec<u8>, NodeKey)> {
    wipe(env).await;
    let root = root(env);
    let p = PREFIX;
    let admin = format!("{p}admin/");
    let nodes = format!("{p}nodes/");
    call(&root, "/v3/auth/role/add", json!({"name": "knotrel-read"})).await;
    call(
        &root,
        "/v3/auth/role/grant",
        json!({"name": "knotrel-read", "perm": perm("READ", p.as_bytes(), Some(&prefix_end(p)))}),
    )
    .await;
    call(&root, "/v3/auth/role/add", json!({"name": WRITE_ROLE})).await;
    for (start, end) in [
        (p.as_bytes().to_vec(), admin.as_bytes().to_vec()),
        (prefix_end(&admin), nodes.as_bytes().to_vec()),
        (prefix_end(&nodes), prefix_end(p)),
    ] {
        call(
            &root,
            "/v3/auth/role/grant",
            json!({"name": WRITE_ROLE, "perm": perm("WRITE", &start, Some(&end))}),
        )
        .await;
    }
    let mut keys = Vec::new();
    for name in names {
        let role = node_role(&id(name));
        call(
            &root,
            "/v3/auth/user/add",
            json!({"name": name, "password": password(name)}),
        )
        .await;
        call(&root, "/v3/auth/role/add", json!({"name": role})).await;
        let key = format!("{p}nodes/{name}");
        call(
            &root,
            "/v3/auth/role/grant",
            json!({"name": role, "perm": perm("WRITE", key.as_bytes(), None)}),
        )
        .await;
        for role in ["knotrel-read", WRITE_ROLE, role.as_str()] {
            call(
                &root,
                "/v3/auth/user/grant",
                json!({"user": name, "role": role}),
            )
            .await;
        }
        let (pkcs8, _, _) = new_key();
        let signer = Signer::ed25519_from_pkcs8(&id(name), &pkcs8).expect("parses");
        keys.push((
            pkcs8,
            NodeKey {
                node: id(name),
                public_key: signer.public_key().expect("ed25519"),
            },
        ));
    }
    keys
}

/// A running node on either layout: its client and its lease, renewed every
/// second until a renewal fails (the lease revoked).
struct Running<C> {
    id: ClusterNodeId,
    cp: Arc<C>,
    lease: LeaseId,
}

async fn start<C: ControlPlane + Send + Sync + 'static>(cp: C, name: &str) -> Running<C> {
    let cp = Arc::new(cp);
    let grant = cp
        .grant_lease(LeaseTtl::from_secs(TTL_SECS).unwrap())
        .await
        .expect("grants");
    cp.register_node(NodeRegistration {
        node: id(name),
        lease: grant.lease,
        client_url: format!("https://{name}.internal:8443"),
        internal_url: format!("https://{name}.internal:9443"),
        advertised: String::new(),
    })
    .await
    .expect("registers");
    let renewing = Arc::clone(&cp);
    let lease = grant.lease;
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if renewing.keep_alive(lease).await.is_err() {
                return;
            }
        }
    });
    Running {
        id: id(name),
        cp,
        lease: grant.lease,
    }
}

impl<C: ControlPlane> Running<C> {
    /// A graceful stop: the lease, its claims and its registration go.
    async fn stop(self) {
        self.cp.revoke_lease(self.lease).await.expect("revokes");
    }

    async fn create(&self, g: &GraphId, tenant: TenantId, key: Option<&str>) -> CreateOutcome {
        let registration = self
            .cp
            .node(self.id.clone())
            .await
            .unwrap()
            .expect("registered");
        self.cp
            .create_graph(NewGraph {
                graph: g.clone(),
                tenant,
                record: format!("record of {g}"),
                owner: self.id.clone(),
                creation: key.map(|key| CreationRequest {
                    key: CreationKey::new(key).unwrap(),
                    digest: RequestDigest::new([7; 32]).unwrap(),
                }),
                tenant_max_graphs: None,
                reservation: ReservationRequest {
                    bytes: 1,
                    registration: registration.revision,
                    room: Room::UNBOUNDED,
                },
                replica_set: None,
                now_ms: 0,
            })
            .await
            .expect("creation answers")
    }

    async fn claim(&self, g: &GraphId) -> Epoch {
        let expected = self
            .cp
            .graph(g.clone())
            .await
            .unwrap()
            .expect("entry")
            .value
            .epoch;
        self.cp
            .claim(ClaimRequest {
                graph: g.clone(),
                node: self.id.clone(),
                lease: self.lease,
                expected_epoch: expected,
            })
            .await
            .expect("claims")
            .value
            .epoch
    }

    async fn create_active(&self, g: &GraphId, tenant: TenantId, key: Option<&str>) -> Epoch {
        assert!(matches!(
            self.create(g, tenant, key).await,
            CreateOutcome::Created(_)
        ));
        let epoch = self.claim(g).await;
        self.cp
            .activate_graph(g.clone(), self.id.clone(), epoch)
            .await
            .expect("activates");
        epoch
    }

    /// Hands `g` over to `to`, which takes it; the migration record is
    /// cleared afterwards.
    async fn hand_over<D: ControlPlane>(&self, to: &Running<D>, g: &GraphId) {
        let held = self
            .cp
            .claim_of(g.clone())
            .await
            .unwrap()
            .expect("claimed")
            .value
            .epoch;
        let record = self
            .cp
            .begin_migration(NewMigration {
                graph: g.clone(),
                source: self.id.clone(),
                destination: to.id.clone(),
                token: TransferToken::generate().expect("token"),
            })
            .await
            .expect("begins");
        let record = self
            .cp
            .enter_cutover(g.clone(), record.revision, CutoverPosition(0))
            .await
            .expect("cuts over");
        self.cp
            .commit_migration(g.clone(), record.revision)
            .await
            .expect("commits");
        self.cp
            .release(g.clone(), self.id.clone(), held)
            .await
            .expect("releases");
        to.claim(g).await;
        let record = self.cp.migration(g.clone()).await.unwrap().expect("record");
        self.cp
            .clear_migration(g.clone(), record.revision)
            .await
            .expect("clears");
    }

    async fn delete(&self, g: &GraphId) {
        let entry = self.cp.graph(g.clone()).await.unwrap().expect("entry");
        let entry = self
            .cp
            .mark_deleting(g.clone(), entry.revision)
            .await
            .expect("marks");
        self.cp
            .remove_graph(g.clone(), entry.revision, self.id.clone())
            .await
            .expect("removes");
    }
}

fn layout2_client(env: &Env, name: &str, pkcs8: &[u8]) -> EtcdLayout2 {
    let x = id(name);
    let signer = Signer::ed25519_from_pkcs8(&x, pkcs8).expect("parses");
    EtcdLayout2::new(
        Store {
            etcd: env.client(name, &password(name)),
            max_txn_ops: 128,
        },
        x,
        Some(signer),
    )
}

fn acme() -> TenantId {
    TenantId::named("acme").unwrap()
}

/// The graphs of the layout-1 history, in order.
fn history_graphs() -> Vec<GraphId> {
    ["g1", "g2", "g3", "g5", "a/b é"].map(gid).to_vec()
}

/// A layout-1 history, then every node stopped: g1 created by n1 and handed
/// to n2 (epoch 2); g2 in tenant acme with a creation key, released and
/// claimed again (epoch 2); g3 created by n3 and never confirmed (`Loading`,
/// with its reservation); g4 created with a key and deleted; g5 and
/// `a/b é` created by n1. Returns the catalog as layout 1 shows it.
async fn history(env: &Env) -> BTreeMap<GraphId, CatalogEntry> {
    let nodes = [
        start(env.client("n1", &password("n1")), "n1").await,
        start(env.client("n2", &password("n2")), "n2").await,
        start(env.client("n3", &password("n3")), "n3").await,
    ];
    let [n1, n2, n3] = &nodes;
    n1.create_active(&gid("g1"), TenantId::local_default(), None)
        .await;
    n1.hand_over(n2, &gid("g1")).await;
    let e = n2.create_active(&gid("g2"), acme(), Some("k2")).await;
    n2.cp
        .release(gid("g2"), n2.id.clone(), e)
        .await
        .expect("releases");
    n2.claim(&gid("g2")).await;
    assert!(matches!(
        n3.create(&gid("g3"), TenantId::local_default(), None).await,
        CreateOutcome::Created(_)
    ));
    n3.claim(&gid("g3")).await;
    n1.create_active(&gid("g4"), acme(), Some("k4")).await;
    n1.delete(&gid("g4")).await;
    n1.create_active(&gid("g5"), TenantId::local_default(), None)
        .await;
    n1.create_active(&gid("a/b é"), TenantId::local_default(), None)
        .await;
    let catalog = catalog(&*n1.cp, &history_graphs()).await;
    assert_eq!(catalog[&gid("g1")].owner, id("n2"));
    assert_eq!(catalog[&gid("g1")].epoch, Epoch::new(2));
    assert_eq!(catalog[&gid("g2")].epoch, Epoch::new(2));
    assert_eq!(catalog[&gid("g3")].state, GraphState::Loading);
    for node in nodes {
        node.stop().await;
    }
    catalog
}

async fn catalog<C: ControlPlane>(cp: &C, graphs: &[GraphId]) -> BTreeMap<GraphId, CatalogEntry> {
    let mut out = BTreeMap::new();
    for g in graphs {
        if let Some(entry) = cp.graph(g.clone()).await.unwrap() {
            out.insert(g.clone(), entry.value);
        }
    }
    out
}

fn tool(env: &Env, ttl: Duration) -> Upgrade {
    tool_with(env, ttl, 128)
}

fn tool_with(env: &Env, ttl: Duration, max_txn_ops: usize) -> Upgrade {
    Upgrade::new(
        Store {
            etcd: root(env),
            max_txn_ops,
        },
        ttl,
        0.01,
    )
}

fn node_keys(keys: &[(Vec<u8>, NodeKey)]) -> Vec<NodeKey> {
    keys.iter().map(|(_, key)| key.clone()).collect()
}

/// A put by `client` under the prefix, expected refused for lack of
/// permission.
async fn refused_put(client: &EtcdControlPlane, name: &str) {
    let key = format!("{PREFIX}{name}");
    let answer = client
        .call(
            "/v3/kv/put",
            &json!({"key": base64_encode(key.as_bytes()), "value": base64_encode(b"x")}),
        )
        .await;
    assert!(
        matches!(&answer, Err(failure) if super::super::is_permission_denied(failure)),
        "{name}: {answer:?}"
    );
}

async fn put_raw(env: &Env, name: &str, value: &[u8]) {
    let key = format!("{PREFIX}{name}");
    call(
        &root(env),
        "/v3/kv/put",
        json!({"key": base64_encode(key.as_bytes()), "value": base64_encode(value)}),
    )
    .await;
}

async fn delete_raw(env: &Env, name: &str) {
    let key = format!("{PREFIX}{name}");
    call(
        &root(env),
        "/v3/kv/deleterange",
        json!({"key": base64_encode(key.as_bytes())}),
    )
    .await;
}

async fn get_raw(env: &Env, name: &str) -> Option<Vec<u8>> {
    let key = format!("{PREFIX}{name}");
    let (_, found) = root(env)
        .range(json!({"key": base64_encode(key.as_bytes())}))
        .await
        .expect("reads");
    found.into_iter().next().map(|kv| kv.value)
}

async fn roles_of(env: &Env, user: &str) -> Vec<String> {
    let answer = call(&root(env), "/v3/auth/user/get", json!({"name": user})).await;
    let mut roles: Vec<String> = answer["roles"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|role| role.as_str().map(str::to_owned))
        .collect();
    roles.sort();
    roles
}

/// `names`, sorted as etcd lists roles.
fn sorted_roles(names: &[&str]) -> Vec<String> {
    let mut out: Vec<String> = names.iter().map(|name| (*name).to_owned()).collect();
    out.sort();
    out
}

fn invalid<T: std::fmt::Debug>(result: ControlPlaneResult<T>, text: &str) {
    match result {
        Err(ControlPlaneError::Invalid(message)) if message.contains(text) => {}
        other => panic!("expected a refusal containing {text:?}, got {other:?}"),
    }
}

/// Every check of a completed upgrade: the catalog, the roles, layout-2
/// nodes on the result (claims at the next epoch, an activation, a handover
/// with a receipt, creation keys and tenant counts carried over), and write
/// isolation. Leaves every node stopped; returns the catalog after the
/// layout-2 work.
async fn check_upgraded(
    env: &Env,
    keys: &[(Vec<u8>, NodeKey)],
    before: &BTreeMap<GraphId, CatalogEntry>,
) -> BTreeMap<GraphId, CatalogEntry> {
    for name in NAMES {
        assert_eq!(
            roles_of(env, name).await,
            sorted_roles(&["knotrel-read", &node_role(&id(name))]),
            "{name}"
        );
    }
    let mut nodes = Vec::new();
    for (name, (pkcs8, _)) in NAMES.iter().zip(keys) {
        nodes.push(start(layout2_client(env, name, pkcs8), name).await);
    }
    let [n1, n2, n3] = &nodes[..] else {
        unreachable!()
    };
    // The same catalog, owners and epochs included.
    assert_eq!(&catalog(&*n1.cp, &history_graphs()).await, before);
    // A claim takes the next epoch.
    assert_eq!(n2.claim(&gid("g1")).await, Epoch::new(3));
    // The unconfirmed creation completes on layout 2.
    let e = n3.claim(&gid("g3")).await;
    assert_eq!(e, Epoch::new(2));
    n3.cp
        .activate_graph(gid("g3"), n3.id.clone(), e)
        .await
        .expect("activates");
    // A handover with a signed receipt.
    n2.hand_over(n3, &gid("g1")).await;
    // Creation keys and tenant counts carried over: k2 replays g2, k4 names
    // the deleted g4, and acme holds one graph, so the limit of 3 allows two
    // more.
    assert!(matches!(
        n2.create(&gid("g2"), acme(), Some("k2")).await,
        CreateOutcome::Replay(entry) if entry.value.graph == gid("g2")
    ));
    assert!(matches!(
        n1.create(&gid("g4"), acme(), Some("k4")).await,
        CreateOutcome::Deleted { graph, .. } if graph == gid("g4")
    ));
    n1.create_active(&gid("g6"), acme(), None).await;
    n1.create_active(&gid("g7"), acme(), None).await;
    let full = n1
        .cp
        .create_graph(NewGraph {
            graph: gid("g8"),
            tenant: acme(),
            record: "r".to_owned(),
            owner: n1.id.clone(),
            creation: None,
            tenant_max_graphs: Some(3),
            reservation: ReservationRequest {
                bytes: 1,
                registration: n1.cp.node(n1.id.clone()).await.unwrap().unwrap().revision,
                room: Room::UNBOUNDED,
            },
            replica_set: None,
            now_ms: 0,
        })
        .await;
    assert!(full.is_err(), "acme is full: {full:?}");
    // Write isolation (ADR 0037): n1 writes only n/n1/; its layout-1 rights
    // are gone.
    let n1_client = env.client("n1", &password("n1"));
    for name in [
        "n/n2/graphs/g5",
        "admin/layout",
        "graphs/g9",
        "nodes/n1",
        "claims/g5",
    ] {
        refused_put(&n1_client, name).await;
    }
    let mut graphs = history_graphs();
    graphs.extend(["g6", "g7"].map(gid));
    let after = catalog(&*n1.cp, &graphs).await;
    assert_eq!(after[&gid("g1")].owner, id("n3"));
    for node in nodes {
        node.stop().await;
    }
    after
}

/// Upgrades the cluster left by [`history`] with a fresh tool.
async fn upgrade_now(env: &Env, keys: &[(Vec<u8>, NodeKey)], ttl: Duration) -> Prepared {
    let tool = tool(env, ttl);
    let prepared = tool.prepare(&node_keys(keys)).await.expect("prepares");
    let upgraded = tool
        .upgrade(&node_keys(keys), &prepared.backup_digest)
        .await
        .expect("upgrades");
    assert_eq!(upgraded.manifest_digest, prepared.manifest_digest);
    assert_eq!(upgraded.graphs, history_graphs().len());
    assert!(!upgraded.already);
    prepared
}

#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn upgrade_then_layout2_then_rollback_then_upgrade_again() {
    let env = env();
    let keys = layout1(&env, &NAMES).await;
    let before = history(&env).await;
    // The real wait: TTL × (1 + ρ) after the freeze, before the roles.
    let started = Instant::now();
    let prepared = upgrade_now(&env, &keys, Duration::from_secs(TTL_SECS)).await;
    assert!(started.elapsed() >= Duration::from_secs(TTL_SECS));
    // The layout record names the identifier the tool chose.
    let layout = get_raw(&env, "admin/layout").await.expect("written");
    let (version, layout_id) = super::super::codec::decode_layout("admin/layout", &layout).unwrap();
    assert_eq!((version, layout_id), (2, prepared.layout_id));
    // Running the upgrade again changes nothing.
    let again = tool(&env, Duration::ZERO)
        .upgrade(&node_keys(&keys), &prepared.backup_digest)
        .await
        .expect("idempotent");
    assert!(again.already);
    assert!(
        get_raw(&env, UPGRADE_NAME).await.is_some(),
        "kept until finalized"
    );
    let after = check_upgraded(&env, &keys, &before).await;

    // Rollback: refused while a node runs, then layout 1 as layout 2 left it.
    let running = start(layout2_client(&env, "n1", &keys[0].0), "n1").await;
    invalid(
        tool(&env, Duration::ZERO).rollback().await,
        "nodes are running",
    );
    running.stop().await;
    let rolled = tool(&env, Duration::from_millis(200))
        .rollback()
        .await
        .expect("rolls back");
    assert_eq!(rolled.graphs, after.len());
    assert!(rolled.dropped.is_empty());
    assert!(get_raw(&env, "admin/layout").await.is_none());
    assert!(get_raw(&env, UPGRADE_NAME).await.is_none());
    assert!(get_raw(&env, "admin/members").await.is_none());
    for name in NAMES {
        assert_eq!(
            roles_of(&env, name).await,
            sorted_roles(&["knotrel-read", WRITE_ROLE, &node_role(&id(name))])
        );
    }
    // Layout-1 nodes see layout 2's last state and claim above its epochs.
    let n3 = start(env.client("n3", &password("n3")), "n3").await;
    let mut graphs = history_graphs();
    graphs.extend(["g6", "g7"].map(gid));
    assert_eq!(catalog(&*n3.cp, &graphs).await, after);
    let held = after[&gid("g1")].epoch;
    assert_eq!(n3.claim(&gid("g1")).await, held.next().unwrap());
    assert!(matches!(
        n3.create(&gid("g4"), acme(), Some("k4")).await,
        CreateOutcome::Deleted { .. }
    ));
    let current = catalog(&*n3.cp, &graphs).await;
    n3.stop().await;

    // And upgrade again: the layout-2 keys of the first upgrade are gone.
    let tool = tool(&env, Duration::from_millis(200));
    let prepared = tool.prepare(&node_keys(&keys)).await.expect("prepares");
    let upgraded = tool
        .upgrade(&node_keys(&keys), &prepared.backup_digest)
        .await
        .expect("upgrades again");
    assert_eq!(upgraded.graphs, graphs.len());
    let n1 = start(layout2_client(&env, "n1", &keys[0].0), "n1").await;
    assert_eq!(catalog(&*n1.cp, &graphs).await, current);

    // Layout 1 holds no replica set: a replicated graph stops a rollback
    // until its replication is off.
    set_replicated(&n1, &gid("g6"), true).await;
    n1.stop().await;
    invalid(tool.rollback().await, "replicated graphs");
    let n1 = start(layout2_client(&env, "n1", &keys[0].0), "n1").await;
    set_replicated(&n1, &gid("g6"), false).await;
    n1.stop().await;
    tool.rollback().await.expect("rolls back");
}

/// `node` claims g and turns its replication on, with no replica yet, or
/// off.
async fn set_replicated(node: &Running<EtcdLayout2>, g: &GraphId, on: bool) {
    let epoch = node.claim(g).await;
    let entry = node.cp.graph(g.clone()).await.unwrap().expect("entry");
    node.cp
        .set_replicas(crate::ReplicaSetChange {
            graph: g.clone(),
            leader: node.id.clone(),
            epoch,
            expected: entry.revision,
            set: on.then(|| crate::ReplicaSet {
                leaving: BTreeSet::new(),
                replicas: BTreeSet::new(),
                in_sync: BTreeSet::from([node.id.clone()]),
                ack: crate::ReplicaAck::Leader,
                epoch,
            }),
        })
        .await
        .expect("written");
}

#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn finalize_deletes_layout1_after_a_verified_backup() {
    let env = env();
    let keys = layout1(&env, &NAMES).await;
    let before = history(&env).await;
    upgrade_now(&env, &keys, Duration::from_millis(200)).await;
    let tool = tool(&env, Duration::ZERO);
    invalid(
        tool.finalize("0".repeat(64).as_str()).await,
        "backup digest",
    );
    let digest = upgrade::layout1_digest(&tool.store).await.expect("digest");
    assert!(!tool.finalize(&digest).await.expect("finalizes"));
    // No layout-1 key and no layout-1 write role remain.
    let (_, left) = root(&env)
        .range(json!({
            "key": base64_encode(format!("{PREFIX}graphs/").as_bytes()),
            "range_end": base64_encode(&prefix_end(&format!("{PREFIX}graphs/"))),
        }))
        .await
        .unwrap();
    assert!(left.is_empty());
    assert!(get_raw(&env, "tenants/l").await.is_none());
    assert!(get_raw(&env, UPGRADE_NAME).await.is_none());
    let roles = call(&root(&env), "/v3/auth/role/list", json!({})).await;
    assert!(!roles.to_string().contains(WRITE_ROLE), "{roles}");
    invalid(tool.rollback().await, "no upgrade to roll back");
    // Layout 2 is unaffected.
    check_upgraded(&env, &keys, &before).await;
}

#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn the_verified_backup_gives_the_prepared_digest() {
    let env = env();
    let keys = layout1(&env, &NAMES).await;
    history(&env).await;
    let tool = tool(&env, Duration::from_millis(200));
    let prepared = tool.prepare(&node_keys(&keys)).await.expect("prepares");
    // ADR 0037 decision 9 step 2: snapshot, restore into a throwaway member,
    // compare there.
    env.hook("restore.sh", &[]);
    let restored = std::env::var("KNOTREL_TEST_L2_RESTORE").expect("the script sets it");
    let mut config = env.config();
    config.endpoints = vec![restored];
    let throwaway = Store {
        etcd: EtcdControlPlane::connect_with_auth(
            config,
            EtcdAuth::password("root", env.password_file("root", ROOT_PASSWORD)),
        )
        .expect("connects"),
        max_txn_ops: 128,
    };
    assert_eq!(
        upgrade::layout1_digest(&throwaway).await.expect("digest"),
        prepared.backup_digest
    );
    tool.upgrade(&node_keys(&keys), &prepared.backup_digest)
        .await
        .expect("upgrades");
    // The digest of the layout-1 keys did not change with the rewrite.
    assert_eq!(
        upgrade::layout1_digest(&tool.store).await.unwrap(),
        prepared.backup_digest
    );
}

#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn refusals_before_anything_is_written() {
    let env = env();
    let keys = layout1(&env, &NAMES).await;
    history(&env).await;
    let nodes = node_keys(&keys);
    let fresh = || tool(&env, Duration::ZERO);

    // A running node.
    let running = start(env.client("n1", &password("n1")), "n1").await;
    invalid(fresh().prepare(&nodes).await, "nodes are running");
    assert!(get_raw(&env, UPGRADE_NAME).await.is_none());
    // A drain left by it.
    running
        .cp
        .mark_drain(Drain {
            node: id("n1"),
            force: false,
            requested_at_ms: 0,
        })
        .await
        .expect("drains");
    running.stop().await;
    invalid(fresh().prepare(&nodes).await, "drains/n1");
    // Prepare froze the roles: abort gives them back.
    assert_eq!(roles_of(&env, "n1").await, vec!["knotrel-read".to_owned()]);
    fresh().abort().await.expect("aborts");
    assert_eq!(roles_of(&env, "n1").await.len(), 3);
    let running = start(env.client("n1", &password("n1")), "n1").await;
    running.cp.clear_drain(id("n1")).await.expect("clears");
    // A migration not cleared.
    let n2 = start(env.client("n2", &password("n2")), "n2").await;
    n2.claim(&gid("g2")).await;
    n2.cp
        .begin_migration(NewMigration {
            graph: gid("g2"),
            source: id("n2"),
            destination: id("n1"),
            token: TransferToken::generate().unwrap(),
        })
        .await
        .expect("begins");
    let record = n2.cp.migration(gid("g2")).await.unwrap().unwrap();
    running.stop().await;
    let held = n2
        .cp
        .claim_of(gid("g2"))
        .await
        .unwrap()
        .unwrap()
        .value
        .epoch;
    n2.cp.release(gid("g2"), id("n2"), held).await.unwrap();
    n2.stop().await;
    invalid(fresh().prepare(&nodes).await, "migrations/g2");
    fresh().abort().await.expect("aborts");
    let n2 = start(env.client("n2", &password("n2")), "n2").await;
    let record = n2
        .cp
        .abort_migration(gid("g2"), record.revision)
        .await
        .expect("aborts the move");
    n2.cp
        .clear_migration(gid("g2"), record.revision)
        .await
        .unwrap();
    n2.stop().await;

    // A node missing from the list (its user still holds the write role).
    invalid(fresh().prepare(&nodes[..2]).await, "not in the node list");
    // The list exceeds what --max-txn-ops allows (5 nodes at 20).
    let mut many = nodes.clone();
    for i in 0..ops::max_nodes_on_etcd(20) {
        many.push(NodeKey {
            node: id(&format!("x{i}")),
            public_key: vec![1; 32],
        });
    }
    invalid(
        tool_with(&env, Duration::ZERO, 20).prepare(&many).await,
        "allows at most",
    );
    // A node without an etcd user, a duplicate, a bad key.
    let mut stranger = nodes.clone();
    stranger.push(NodeKey {
        node: id("n9"),
        public_key: vec![1; 32],
    });
    invalid(fresh().prepare(&stranger).await, "n9 has no etcd user");
    let mut twice = nodes.clone();
    twice.push(nodes[0].clone());
    invalid(fresh().prepare(&twice).await, "twice");
    let mut bad = nodes.clone();
    bad[0].public_key.pop();
    invalid(fresh().prepare(&bad).await, "32-byte");

    // Integrity: a tenant count off, an index entry missing.
    let tenant = get_raw(&env, "tenants/l").await.unwrap();
    put_raw(&env, "tenants/l", br#"{"v":1,"graphs":9,"creations":[]}"#).await;
    invalid(fresh().prepare(&nodes).await, "counts 9 graphs");
    fresh().abort().await.expect("aborts");
    put_raw(&env, "tenants/l", &tenant).await;
    let index = format!("index/l/{}", crate::etcd::codec::hex(b"g5"));
    delete_raw(&env, &index).await;
    invalid(fresh().prepare(&nodes).await, "graph g5 has no index entry");
    fresh().abort().await.expect("aborts");
    put_raw(&env, &index, b"").await;
    put_raw(&env, "stray/key", b"x").await;
    invalid(fresh().prepare(&nodes).await, "unknown key");
    fresh().abort().await.expect("aborts");
    delete_raw(&env, "stray/key").await;

    // Unknown and undecodable layout versions, and a mixed layout.
    put_raw(
        &env,
        "admin/layout",
        br#"{"v":1,"kind":"layout","version":3,"id":"5"}"#,
    )
    .await;
    invalid(fresh().prepare(&nodes).await, "layout version 3");
    invalid(fresh().upgrade(&nodes, "x").await, "layout version 3");
    invalid(fresh().rollback().await, "layout version 3");
    put_raw(&env, "admin/layout", b"garbage").await;
    invalid(fresh().prepare(&nodes).await, "unknown layout");
    delete_raw(&env, "admin/layout").await;
    put_raw(&env, "n/n1/graphs/zz", b"{}").await;
    invalid(fresh().prepare(&nodes).await, "mixed layout");
    delete_raw(&env, "n/n1/graphs/zz").await;
    // A user outside the list with the layout-1 write role.
    let root = root(&env);
    call(
        &root,
        "/v3/auth/user/add",
        json!({"name": "intruder", "password": "p"}),
    )
    .await;
    call(
        &root,
        "/v3/auth/user/grant",
        json!({"user": "intruder", "role": WRITE_ROLE}),
    )
    .await;
    invalid(
        fresh().prepare(&nodes).await,
        "intruder holds knotrel-write",
    );
    call(&root, "/v3/auth/user/delete", json!({"name": "intruder"})).await;

    // Rollback and abort with no upgrade on layout 1 find nothing to do;
    // finalize is wrong use there.
    assert!(fresh().rollback().await.expect("nothing to do").already);
    assert!(fresh().abort().await.expect("nothing to do"));
    invalid(fresh().finalize("0").await, "not on layout 2");
    // A wrong backup digest (the upgrade froze layout 1 before checking).
    invalid(fresh().upgrade(&nodes, "0").await, "backup digest");
    // Prepare with another node list while one is in progress.
    invalid(fresh().prepare(&nodes[1..]).await, "in progress");
    fresh().abort().await.expect("aborts");
    // Nothing was written but what the abort removed.
    assert!(get_raw(&env, UPGRADE_NAME).await.is_none());
    assert!(get_raw(&env, "admin/members").await.is_none());
}

#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn a_corrupted_rewrite_is_refused_before_the_switch() {
    let env = env();
    let keys = layout1(&env, &NAMES).await;
    let before = history(&env).await;
    let nodes = node_keys(&keys);
    let tool = tool(&env, Duration::ZERO);
    let prepared = tool.prepare(&nodes).await.expect("prepares");
    *tool.faults.corrupt.lock().unwrap() = Some("n/n2/graphs/g1".to_owned());
    invalid(
        tool.upgrade(&nodes, &prepared.backup_digest).await,
        "does not match the manifest",
    );
    assert!(
        get_raw(&env, "admin/layout").await.is_none(),
        "not switched"
    );
    // A new run sees the corrupted key as a mixed layout.
    let again = self::tool(&env, Duration::ZERO);
    invalid(
        again.upgrade(&nodes, &prepared.backup_digest).await,
        "n/n2/graphs/g1",
    );
    // The abort restores layout 1, usable at once.
    again.abort().await.expect("aborts");
    let n2 = start(env.client("n2", &password("n2")), "n2").await;
    assert_eq!(catalog(&*n2.cp, &history_graphs()).await, before);
    assert_eq!(n2.claim(&gid("g1")).await, Epoch::new(3));
    n2.stop().await;
}

/// The writes of a complete upgrade of the [`history`] cluster, counted.
async fn writes_of_a_run(env: &Env, keys: &[(Vec<u8>, NodeKey)]) -> usize {
    let tool = tool(env, Duration::ZERO);
    let prepared = tool.prepare(&node_keys(keys)).await.expect("prepares");
    tool.upgrade(&node_keys(keys), &prepared.backup_digest)
        .await
        .expect("upgrades");
    tool.faults.writes.load(SeqCst)
}

/// Brings a cluster upgraded from [`history`] back to that layout-1 state.
async fn back_to_layout1(env: &Env) {
    tool(env, Duration::ZERO)
        .rollback()
        .await
        .expect("rolls back");
}

#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn an_upgrade_stopped_before_any_write_completes_when_run_again() {
    let env = env();
    let keys = layout1(&env, &NAMES).await;
    let before = history(&env).await;
    let nodes = node_keys(&keys);
    let total = writes_of_a_run(&env, &keys).await;
    eprintln!("a complete upgrade sends {total} writes");
    back_to_layout1(&env).await;
    for crash in 0..total {
        // The first tool stops before write `crash`; the second runs from
        // scratch with the same input.
        let first = tool(&env, Duration::ZERO);
        first.faults.crash_after.store(crash, SeqCst);
        let digest = match first.prepare(&nodes).await {
            Ok(prepared) => {
                let result = first.upgrade(&nodes, &prepared.backup_digest).await;
                assert!(
                    matches!(&result, Err(ControlPlaneError::Invalid(m)) if m.contains(CRASHED)),
                    "crash {crash}: {result:?}"
                );
                prepared.backup_digest
            }
            Err(ControlPlaneError::Invalid(message)) if message.contains(CRASHED) => {
                upgrade::layout1_digest(&first.store).await.unwrap()
            }
            Err(error) => panic!("crash {crash}: {error:?}"),
        };
        let second = tool(&env, Duration::ZERO);
        let upgraded = second
            .upgrade(&nodes, &digest)
            .await
            .unwrap_or_else(|error| panic!("crash {crash}: the re-run failed: {error:?}"));
        assert!(!upgraded.already || crash == total, "crash {crash}");
        let n1 = start(layout2_client(&env, "n1", &keys[0].0), "n1").await;
        assert_eq!(
            catalog(&*n1.cp, &history_graphs()).await,
            before,
            "crash {crash}"
        );
        n1.stop().await;
        back_to_layout1(&env).await;
    }
}

/// The `(name, value)` lines of a dry run, as a map.
async fn plan_of(tool: &Upgrade, step: PlanStep<'_>) -> BTreeMap<&'static str, String> {
    tool.plan(step).await.expect("plans").into_iter().collect()
}

/// Abort, rollback and finalize run again after their last write, and
/// after a lost answer to it, find the step done: no change, status 0
/// (`already`), and dry runs that say so. Wrong use stays refused:
/// finalize on layout 1, abort or rollback after finalize, and any step
/// while another is in progress. For each step, a first run counts its
/// writes; a second, from the same start, loses the answer to its last
/// write; the third is the rerun.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn each_finished_step_finds_itself_done_when_run_again() {
    let env = env();
    let keys = layout1(&env, &NAMES).await;
    history(&env).await;
    let nodes = node_keys(&keys);
    let nothing_l1 = "nothing: no upgrade is in progress and layout 1 is in force";

    // Abort.
    let mut total = 0;
    for lose_last in [false, true] {
        let tool = tool(&env, Duration::ZERO);
        tool.prepare(&nodes).await.expect("prepares");
        // Another step while the upgrade is frozen is refused.
        invalid(tool.finalize("0").await, "not on layout 2");
        invalid(tool.rollback().await, "cannot roll back in stage frozen");
        let before = tool.faults.writes.load(SeqCst);
        if lose_last {
            tool.faults.lose_at.store(before + total - 1, SeqCst);
        }
        assert!(!tool.abort().await.expect("aborts"), "lose {lose_last}");
        total = tool.faults.writes.load(SeqCst) - before;
        let again = self::tool(&env, Duration::ZERO);
        assert_eq!(plan_of(&again, PlanStep::Abort).await["would"], nothing_l1);
        assert!(again.abort().await.expect("finds it done"));
        assert_eq!(again.faults.writes.load(SeqCst), 0, "writes nothing");
        assert!(get_raw(&env, UPGRADE_NAME).await.is_none());
    }

    // Rollback, which also leaves layout 1 with no upgrade recorded.
    let mut total = 0;
    for lose_last in [false, true] {
        upgrade_now(&env, &keys, Duration::from_millis(200)).await;
        let tool = tool(&env, Duration::from_millis(200));
        invalid(tool.abort().await, "roll it back instead");
        if lose_last {
            tool.faults.lose_at.store(total - 1, SeqCst);
        }
        let rolled = tool.rollback().await.expect("rolls back");
        assert!(!rolled.already, "lose {lose_last}");
        total = tool.faults.writes.load(SeqCst);
        let again = self::tool(&env, Duration::ZERO);
        assert_eq!(
            plan_of(&again, PlanStep::Rollback).await["would"],
            nothing_l1
        );
        let rerun = again.rollback().await.expect("finds it done");
        assert!(rerun.already && rerun.graphs == 0 && rerun.dropped.is_empty());
        assert!(again.abort().await.expect("nothing in progress"));
        invalid(again.finalize("0").await, "not on layout 2");
        assert_eq!(again.faults.writes.load(SeqCst), 0, "writes nothing");
    }

    // Finalize. Each round starts from layout 1 again.
    let mut total = 0;
    for lose_last in [false, true] {
        let keys = layout1(&env, &NAMES).await;
        history(&env).await;
        upgrade_now(&env, &keys, Duration::from_millis(200)).await;
        let tool = tool(&env, Duration::ZERO);
        let digest = upgrade::layout1_digest(&tool.store).await.expect("digest");
        if lose_last {
            tool.faults.lose_at.store(total - 1, SeqCst);
        }
        assert!(
            !tool.finalize(&digest).await.expect("finalizes"),
            "lose {lose_last}"
        );
        total = tool.faults.writes.load(SeqCst);
        let again = self::tool(&env, Duration::ZERO);
        let plan = plan_of(&again, PlanStep::Finalize(&digest)).await;
        assert_eq!(plan["operation"], "none");
        assert!(plan["would"].contains("layout 2 is in force"), "{plan:?}");
        // Any digest: none can be checked once layout 1 is gone.
        assert!(
            again
                .finalize(&"0".repeat(64))
                .await
                .expect("finds it done")
        );
        invalid(again.rollback().await, "no upgrade to roll back");
        invalid(again.abort().await, "roll it back instead");
        assert_eq!(again.faults.writes.load(SeqCst), 0, "writes nothing");
    }
}

#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn lost_answers_at_every_write_change_nothing() {
    let env = env();
    let keys = layout1(&env, &NAMES).await;
    let before = history(&env).await;
    let nodes = node_keys(&keys);
    let total = writes_of_a_run(&env, &keys).await;
    back_to_layout1(&env).await;
    for lose in 0..total {
        let tool = tool(&env, Duration::ZERO);
        tool.faults.lose_at.store(lose, SeqCst);
        let prepared = tool
            .prepare(&nodes)
            .await
            .unwrap_or_else(|error| panic!("lose {lose}: {error:?}"));
        tool.upgrade(&nodes, &prepared.backup_digest)
            .await
            .unwrap_or_else(|error| panic!("lose {lose}: {error:?}"));
        let n2 = start(layout2_client(&env, "n2", &keys[1].0), "n2").await;
        assert_eq!(
            catalog(&*n2.cp, &history_graphs()).await,
            before,
            "lose {lose}"
        );
        n2.stop().await;
        back_to_layout1(&env).await;
    }
}

#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn a_rollback_stopped_before_any_write_completes_when_run_again() {
    let env = env();
    let keys = layout1(&env, &NAMES).await;
    history(&env).await;
    let mut graphs = history_graphs();
    let mut total = usize::MAX;
    let mut crash = 0;
    let mut round = 0;
    while crash < total {
        // Upgrade, then change layout 2 (a creation and a handover), so the
        // rollback has layout 1 to rewrite every time.
        let digest = upgrade::layout1_digest(&tool(&env, Duration::ZERO).store)
            .await
            .unwrap();
        tool(&env, Duration::ZERO)
            .upgrade(&node_keys(&keys), &digest)
            .await
            .expect("upgrades");
        let n1 = start(layout2_client(&env, "n1", &keys[0].0), "n1").await;
        let n2 = start(layout2_client(&env, "n2", &keys[1].0), "n2").await;
        let g = gid(&format!("r{round}"));
        round += 1;
        n1.create_active(&g, acme(), None).await;
        n1.hand_over(&n2, &g).await;
        graphs.push(g);
        let after = catalog(&*n1.cp, &graphs).await;
        n1.stop().await;
        n2.stop().await;
        let first = tool(&env, Duration::ZERO);
        if total == usize::MAX {
            // The first round counts the writes of a whole rollback.
            first.rollback().await.expect("rolls back");
            total = first.faults.writes.load(SeqCst);
            eprintln!("a rollback sends {total} writes");
        } else {
            first.faults.crash_after.store(crash, SeqCst);
            let result = first.rollback().await;
            assert!(
                matches!(&result, Err(ControlPlaneError::Invalid(m)) if m.contains(CRASHED)),
                "crash {crash}: {result:?}"
            );
            tool(&env, Duration::ZERO)
                .rollback()
                .await
                .unwrap_or_else(|error| panic!("crash {crash}: the re-run failed: {error:?}"));
            crash += 1;
        }
        let n1 = start(env.client("n1", &password("n1")), "n1").await;
        assert_eq!(catalog(&*n1.cp, &graphs).await, after, "crash {crash}");
        n1.stop().await;
    }
}

#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn two_tools_at_once_upgrade_once() {
    let env = env();
    let keys = layout1(&env, &NAMES).await;
    let before = history(&env).await;
    let nodes = node_keys(&keys);
    let digest = tool(&env, Duration::ZERO)
        .prepare(&nodes)
        .await
        .expect("prepares")
        .backup_digest;
    let (a, b) = (tool(&env, Duration::ZERO), tool(&env, Duration::ZERO));
    let (ra, rb) = tokio::join!(a.upgrade(&nodes, &digest), b.upgrade(&nodes, &digest));
    eprintln!("tool a: {ra:?}\ntool b: {rb:?}");
    assert!(ra.is_ok() || rb.is_ok(), "one tool completes");
    // Whatever the other found, a new run completes it.
    tool(&env, Duration::ZERO)
        .upgrade(&nodes, &digest)
        .await
        .expect("complete");
    check_upgraded(&env, &keys, &before).await;
}

#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn the_upgrade_rides_out_leader_changes_and_a_partition() {
    let env = env();
    let keys = layout1(&env, &NAMES).await;
    let before = history(&env).await;
    // More graphs, so the rewrite spans several transactions.
    let n1 = start(env.client("n1", &password("n1")), "n1").await;
    let mut extra = Vec::new();
    for i in 0..300 {
        let g = gid(&format!("bulk-{i:03}"));
        n1.create_active(&g, TenantId::named(format!("t{}", i % 7)).unwrap(), None)
            .await;
        extra.push(g);
    }
    n1.stop().await;
    let nodes = node_keys(&keys);
    let _reconnect = Reconnect(&env, "2");
    for hook in [
        vec!["leader-kill.sh"],
        vec!["leader-move.sh"],
        vec!["partition.sh", "2"],
    ] {
        let tool = tool(&env, Duration::ZERO);
        let prepared = tool.prepare(&nodes).await.expect("prepares");
        let hooks = env.clone();
        let fault: Vec<String> = hook.iter().map(|s| (*s).to_owned()).collect();
        let thread = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(30));
            let args: Vec<&str> = fault[1..].iter().map(String::as_str).collect();
            if fault[0] == "partition.sh" {
                hooks.hook("partition.sh", &[args[0], "on"]);
                std::thread::sleep(Duration::from_secs(2));
                hooks.hook("partition.sh", &[args[0], "off"]);
            } else {
                hooks.hook(&fault[0], &args);
            }
        });
        let result = tool.upgrade(&nodes, &prepared.backup_digest).await;
        thread.join().expect("hook thread");
        eprintln!("{hook:?}: {result:?}");
        if result.is_err() {
            // An answer etcd never gave: the re-run decides.
            tool.upgrade(&nodes, &prepared.backup_digest)
                .await
                .expect("the re-run completes");
        }
        let n2 = start(layout2_client(&env, "n2", &keys[1].0), "n2").await;
        assert_eq!(catalog(&*n2.cp, &history_graphs()).await, before);
        assert_eq!(catalog(&*n2.cp, &extra).await.len(), extra.len());
        n2.stop().await;
        back_to_layout1(&env).await;
    }
}

#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn batches_stay_within_max_txn_ops() {
    let env = env();
    let keys = layout1(&env, &NAMES).await;
    let n1 = start(env.client("n1", &password("n1")), "n1").await;
    let mut graphs = Vec::new();
    for i in 0..200 {
        let g = gid(&format!("g{i:03}"));
        n1.create_active(&g, TenantId::local_default(), None).await;
        graphs.push(g);
    }
    let before = catalog(&*n1.cp, &graphs).await;
    n1.stop().await;
    let nodes = node_keys(&keys);
    // At the etcd flag's own value (128 compares per transaction), and at
    // the smallest setting that admits three nodes.
    let smallest = (8..).find(|l| ops::max_nodes_on_etcd(*l) >= 3).unwrap();
    for max_txn_ops in [128, smallest] {
        let tool = tool_with(&env, Duration::ZERO, max_txn_ops);
        let prepared = tool.prepare(&nodes).await.expect("prepares");
        let upgraded = tool
            .upgrade(&nodes, &prepared.backup_digest)
            .await
            .expect("upgrades");
        assert_eq!(upgraded.graphs, graphs.len());
        // Marks and records of 200 graphs, tenants, keys and members.
        assert!(upgraded.written >= 400, "{upgraded:?}");
        let n1 = start(layout2_client(&env, "n1", &keys[0].0), "n1").await;
        assert_eq!(catalog(&*n1.cp, &graphs).await, before);
        n1.stop().await;
        tool_with(&env, Duration::ZERO, max_txn_ops)
            .rollback()
            .await
            .expect("rolls back");
    }
}

/// The upgrade's duration against the number of graphs (ADR 0037 decision
/// 9 asks for the downtime it costs). Layout 1 is written directly, three
/// nodes own the graphs in turn. Runs only with `KNOTREL_TEST_L2_MEASURE=1`.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn upgrade_duration_by_graph_count() {
    if std::env::var("KNOTREL_TEST_L2_MEASURE").as_deref() != Ok("1") {
        eprintln!("skipped: set KNOTREL_TEST_L2_MEASURE=1");
        return;
    }
    let env = env();
    for count in [1_000_usize, 10_000] {
        let keys = layout1(&env, &NAMES).await;
        let layout = crate::etcd::codec::Layout::new(PREFIX);
        let mut puts = Vec::new();
        for i in 0..count {
            let g = gid(&format!("g{i:06}"));
            let entry = CatalogEntry {
                graph: g.clone(),
                tenant: TenantId::local_default(),
                record: "r".repeat(64),
                owner: id(NAMES[i % 3]),
                epoch: Epoch::new(1 + (i % 5) as u64),
                state: GraphState::Active,
                created_at_ms: 0,
                replica_set: None,
            };
            puts.push((
                layout.key(&crate::etcd::codec::Key::Entry(g.clone())),
                crate::etcd::codec::encode_entry(&entry),
            ));
            puts.push((
                layout.key(&crate::etcd::codec::Key::Index(
                    TenantId::local_default(),
                    g,
                )),
                Vec::new(),
            ));
        }
        puts.push((
            layout.key(&crate::etcd::codec::Key::Tenant(TenantId::local_default())),
            crate::etcd::codec::encode_tenant(&crate::rules::TenantState {
                graphs: count as u64,
                creations: Vec::new(),
            }),
        ));
        for chunk in puts.chunks(128) {
            let success: Vec<serde_json::Value> = chunk
                .iter()
                .map(|(key, value)| {
                    json!({"request_put": {"key": base64_encode(key.as_bytes()), "value": base64_encode(value)}})
                })
                .collect();
            call(&root(&env), "/v3/kv/txn", json!({"success": success})).await;
        }
        let tool = tool(&env, Duration::ZERO);
        let nodes = node_keys(&keys);
        let started = Instant::now();
        let prepared = tool.prepare(&nodes).await.expect("prepares");
        let prepare = started.elapsed();
        let started = Instant::now();
        let upgraded = tool
            .upgrade(&nodes, &prepared.backup_digest)
            .await
            .expect("upgrades");
        let upgrade = started.elapsed();
        assert_eq!(upgraded.graphs, count);
        let started = Instant::now();
        self::tool(&env, Duration::ZERO)
            .rollback()
            .await
            .expect("rolls back");
        let rollback = started.elapsed();
        println!(
            "measure: etcd {} graphs {count} prepare_ms {} upgrade_ms {} (without the TTL × (1 + ρ) wait) rollback_ms {} written {}",
            std::env::var("KNOTREL_TEST_L2_TAG").unwrap_or_default(),
            prepare.as_millis(),
            upgrade.as_millis(),
            rollback.as_millis(),
            upgraded.written,
        );
    }
}

/// Runs `knotrel-server cluster <args>` as the operator, with the
/// environment of the test etcd.
async fn cli(env: &Env, args: &[&str]) -> Result<String, crate::OperatorCommandError> {
    cli_with(env, &[], args).await
}

/// [`cli`] with some settings replaced (`None` removes one).
async fn cli_with(
    env: &Env,
    changed: &[(&str, Option<String>)],
    args: &[&str],
) -> Result<String, crate::OperatorCommandError> {
    let root_password = env.password_file("root-cli", ROOT_PASSWORD);
    let mut settings: BTreeMap<&str, String> = [
        ("KNOTREL_CLUSTER_ETCD_ENDPOINTS", env.endpoints.join(",")),
        ("KNOTREL_CLUSTER_ETCD_CA_FILE", env.ca.display().to_string()),
        (
            "KNOTREL_OPERATOR_ETCD_CERT_FILE",
            env.cert.display().to_string(),
        ),
        (
            "KNOTREL_OPERATOR_ETCD_KEY_FILE",
            env.key.display().to_string(),
        ),
        (
            "KNOTREL_OPERATOR_ETCD_PASSWORD_FILE",
            root_password.display().to_string(),
        ),
    ]
    .into();
    for (name, value) in changed {
        match value {
            Some(value) => settings.insert(name, value.clone()),
            None => settings.remove(name),
        };
    }
    let lookup = |name: &str| settings.get(name).cloned();
    let args: Vec<String> = args.iter().map(|arg| (*arg).to_owned()).collect();
    let mut out = Vec::new();
    crate::run_operator_command(&args, &lookup, &mut out).await?;
    let text = String::from_utf8(out).expect("UTF-8");
    eprint!("$ cluster {}\n{text}", args.join(" "));
    Ok(text)
}

/// Checks that an operator command was refused (exit status 1) with a
/// message containing `text`.
fn refused<T: std::fmt::Debug>(result: Result<T, crate::OperatorCommandError>, text: &str) {
    match result {
        Err(error)
            if error.kind() == crate::OperatorErrorKind::Refused
                && error.to_string().contains(text) => {}
        other => panic!("expected a refusal containing {text:?}, got {other:?}"),
    }
}

/// Removes a file a previous run left, off the async task.
async fn remove_stale(path: &std::path::Path) {
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || std::fs::remove_file(path))
        .await
        .expect("the removal finishes")
        .ok();
}

/// Reads a file, off the async task.
async fn read_file(path: &std::path::Path) -> Vec<u8> {
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || std::fs::read(path))
        .await
        .expect("the read finishes")
        .expect("the file reads")
}

/// The value of `name: value` in a command's output.
fn field<'a>(text: &'a str, name: &str) -> &'a str {
    text.lines()
        .find_map(|line| line.strip_prefix(&format!("{name}: ")))
        .unwrap_or_else(|| panic!("no {name} in {text}"))
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The operator commands end to end, as `knotrel-server cluster` runs
/// them: status, prepare, run, provision, generate-key, exclude, finalize.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn the_operator_commands_upgrade_provision_exclude_and_finalize() {
    let env = env();
    let keys = layout1(&env, &NAMES).await;
    let before = history(&env).await;
    let status = cli(&env, &["upgrade-layout", "status"]).await.unwrap();
    assert_eq!(field(&status, "layout"), "1");
    assert_eq!(field(&status, "operation"), "none");
    let node_args: Vec<String> = keys
        .iter()
        .map(|(_, key)| format!("{}={}", key.node, hex(&key.public_key)))
        .collect();
    let mut prepare = vec!["upgrade-layout", "prepare", "--yes"];
    for arg in &node_args {
        prepare.extend(["--node", arg.as_str()]);
    }
    let prepared = cli(&env, &prepare).await.unwrap();
    let backup = field(&prepared, "backup_digest").to_owned();
    assert_eq!(field(&prepared, "manifest_digest").len(), 64);
    assert_eq!(field(&prepared, "graphs"), before.len().to_string());
    // The digest a restored backup's status prints is the one to pass.
    let status = cli(&env, &["upgrade-layout", "status"]).await.unwrap();
    assert_eq!(field(&status, "operation"), "frozen");
    assert_eq!(field(&status, "backup_digest"), backup);
    let mut run = prepare.clone();
    run[1] = "run";
    let wrong = "0".repeat(64);
    let mut wrong_run = run.clone();
    wrong_run.extend(["--backup-digest", wrong.as_str()]);
    refused(cli(&env, &wrong_run).await, "backup digest");
    run.extend(["--backup-digest", backup.as_str()]);
    let upgraded = cli(&env, &run).await.unwrap();
    assert_eq!(field(&upgraded, "operation"), "live");
    let status = cli(&env, &["upgrade-layout", "status"]).await.unwrap();
    assert_eq!(field(&status, "layout"), "2");
    assert_eq!(field(&status, "operation"), "live");
    check_upgraded(&env, &keys, &before).await;
    // A fourth node: its key, then its provisioning.
    let key_file = env.secrets.join("n4.pk8");
    remove_stale(&key_file).await;
    let generated = cli(&env, &["generate-key", key_file.to_str().unwrap()])
        .await
        .unwrap();
    let password_file = env.password_file("n4", &password("n4"));
    let provisioned = cli(
        &env,
        &[
            "provision",
            "n4",
            "--password-file",
            password_file.to_str().unwrap(),
            "--public-key",
            field(&generated, "public_key"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(field(&provisioned, "members"), "4");
    assert_eq!(field(&provisioned, "kid"), field(&generated, "kid"));
    let pkcs8 = read_file(&key_file).await;
    let n4 = start(layout2_client(&env, "n4", &pkcs8), "n4").await;
    n4.create_active(&gid("n4-graph"), TenantId::local_default(), None)
        .await;
    n4.stop().await;
    // Its exclusion: the write role goes, and the command returns once
    // TTL × (1 + ρ) has passed.
    let started = std::time::Instant::now();
    let excluded = cli(&env, &["exclude", "n4", "--yes"]).await.unwrap();
    assert_eq!(field(&excluded, "excluded"), "complete");
    assert!(started.elapsed() >= Duration::from_secs(10));
    assert_eq!(roles_of(&env, "n4").await, sorted_roles(&["knotrel-read"]));
    // Finalization with the backup digest.
    refused(
        cli(
            &env,
            &[
                "upgrade-layout",
                "finalize",
                "--backup-digest",
                &wrong,
                "--yes",
            ],
        )
        .await,
        "backup digest",
    );
    let finalize = |mode: &'static str| {
        let backup = backup.clone();
        let env = &env;
        async move {
            cli(
                env,
                &[
                    "upgrade-layout",
                    "finalize",
                    "--backup-digest",
                    &backup,
                    mode,
                ],
            )
            .await
            .unwrap()
        }
    };
    let plan = finalize("--dry-run").await;
    assert_eq!(field(&plan, "operation"), "live");
    let finalized = finalize("--yes").await;
    assert_eq!(field(&finalized, "already_finalized"), "false");
    let status = cli(&env, &["upgrade-layout", "status"]).await.unwrap();
    assert_eq!(field(&status, "layout"), "2");
    assert_eq!(field(&status, "operation"), "none");
    assert_eq!(field(&status, "layout1_graphs"), "0");
    // Run again (an operator who lost the answer): done, status 0.
    let plan = finalize("--dry-run").await;
    assert_eq!(field(&plan, "operation"), "none");
    let again = finalize("--yes").await;
    assert_eq!(field(&again, "already_finalized"), "true");
    assert_eq!(field(&again, "operation"), "none");
    refused(
        cli(&env, &["upgrade-layout", "rollback", "--yes"]).await,
        "no upgrade to roll back",
    );
    refused(
        cli(&env, &["upgrade-layout", "abort", "--yes"]).await,
        "roll it back instead",
    );
}

/// `cluster init` on a new cluster: layout 2 set up once, a node
/// provisioned and serving on it; a second run changes nothing; a
/// layout-1 cluster is refused and left as it was.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn init_sets_up_a_fresh_cluster_and_refuses_layout1() {
    let env = env();
    wipe(&env).await;
    let first = cli(&env, &["init"]).await.unwrap();
    assert_eq!(field(&first, "already_set_up"), "false");
    let layout_id = field(&first, "layout_id").to_owned();
    let again = cli(&env, &["init"]).await.unwrap();
    assert_eq!(field(&again, "already_set_up"), "true");
    assert_eq!(field(&again, "layout_id"), layout_id);
    let status = cli(&env, &["upgrade-layout", "status"]).await.unwrap();
    assert_eq!(field(&status, "layout"), "2");
    assert_eq!(field(&status, "layout_id"), layout_id);
    // A node on it, provisioned with its key.
    let key_file = env.secrets.join("init-n1.pk8");
    remove_stale(&key_file).await;
    let generated = cli(&env, &["generate-key", key_file.to_str().unwrap()])
        .await
        .unwrap();
    let password_file = env.password_file("n1", &password("n1"));
    cli(
        &env,
        &[
            "provision",
            "n1",
            "--password-file",
            password_file.to_str().unwrap(),
            "--public-key",
            field(&generated, "public_key"),
        ],
    )
    .await
    .unwrap();
    let pkcs8 = read_file(&key_file).await;
    let n1 = start(layout2_client(&env, "n1", &pkcs8), "n1").await;
    assert_eq!(
        n1.create_active(&gid("fresh"), TenantId::local_default(), None)
            .await,
        Epoch::new(1)
    );
    n1.stop().await;
    // A layout-1 cluster moves with the upgrade instead.
    layout1(&env, &NAMES).await;
    history(&env).await;
    let digest = upgrade::layout1_digest(&tool(&env, Duration::ZERO).store)
        .await
        .unwrap();
    refused(cli(&env, &["init"]).await, "layout-1 keys");
    assert_eq!(
        upgrade::layout1_digest(&tool(&env, Duration::ZERO).store)
            .await
            .unwrap(),
        digest
    );
    assert!(
        get_raw(&env, crate::layout2::values::LAYOUT_KEY)
            .await
            .is_none()
    );
}

/// `cluster assign-adoption`: the lost owner a is excluded and the wait
/// has passed before the record names b; b then adopts the graph and a's
/// late write is refused.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn assign_adoption_excludes_the_owner_then_names_the_candidate() {
    let env = env();
    wipe(&env).await;
    cli(&env, &["init"]).await.unwrap();
    let mut nodes = Vec::new();
    for name in ["a", "b"] {
        let key_file = env.secrets.join(format!("adopt-{name}.pk8"));
        remove_stale(&key_file).await;
        let generated = cli(&env, &["generate-key", key_file.to_str().unwrap()])
            .await
            .unwrap();
        let password_file = env.password_file(name, &password(name));
        cli(
            &env,
            &[
                "provision",
                name,
                "--password-file",
                password_file.to_str().unwrap(),
                "--public-key",
                field(&generated, "public_key"),
            ],
        )
        .await
        .unwrap();
        let pkcs8 = read_file(&key_file).await;
        nodes.push(start(layout2_client(&env, name, &pkcs8), name).await);
    }
    let [a, b] = &nodes[..] else { unreachable!() };
    let g = gid("lost");
    let epoch = a.create_active(&g, TenantId::local_default(), None).await;
    // The candidate cannot adopt without the record: a still holds g.
    refused(
        cli(&env, &["assign-adoption", "lost", "a", "--yes"]).await,
        "owns graph lost already",
    );
    let started = std::time::Instant::now();
    let assigned = cli(&env, &["assign-adoption", "lost", "b", "--yes"])
        .await
        .unwrap();
    assert!(started.elapsed() >= crate::EXCLUSION_WAIT);
    assert_eq!(field(&assigned, "lost_owner"), "a");
    assert_eq!(field(&assigned, "excluded"), "complete");
    assert_eq!(
        field(&assigned, "leases_revoked"),
        a.lease.get().to_string()
    );
    assert_eq!(field(&assigned, "record_epoch"), epoch.get().to_string());
    assert_eq!(roles_of(&env, "a").await, sorted_roles(&["knotrel-read"]));
    // b adopts, at an epoch above a's.
    let entry = b.cp.graph(g.clone()).await.unwrap().expect("entry");
    let claim =
        b.cp.adopt(
            ClaimRequest {
                graph: g.clone(),
                node: b.id.clone(),
                lease: b.lease,
                expected_epoch: entry.value.epoch,
            },
            a.id.clone(),
        )
        .await
        .expect("b adopts");
    assert_eq!(claim.value.owner, b.id);
    assert!(claim.value.epoch > epoch);
    // a's late write is refused: it stopped.
    let entry = a.cp.graph(g.clone()).await.unwrap().expect("entry");
    assert!(
        a.cp.update_record(g.clone(), entry.revision, "late".to_owned())
            .await
            .is_err()
    );
}

/// Every `--dry-run` makes the command's checks, prints the plan the
/// change then follows and leaves etcd's revision as it was; the
/// operator's credentials never fall back to a node's; no secret reaches
/// an output or an error.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn dry_runs_write_nothing_and_credentials_stay_the_operators() {
    const SENTINEL: &str = "SENTINEL-5e1f-operator-secret";
    let env = env();
    let keys = layout1(&env, &NAMES).await;
    history(&env).await;
    let mut shown = String::new();
    let revision = |text: &str| field(text, "revision").to_owned();
    let status = cli(&env, &["upgrade-layout", "status"]).await.unwrap();
    let mut at = revision(&status);
    let unchanged = |shown: &mut String, text: String| {
        shown.push_str(&text);
        assert_eq!(field(&text, "dry_run"), "true");
        assert!(text.contains("next: nothing was written"));
        text
    };
    let node_args: Vec<String> = keys
        .iter()
        .map(|(_, key)| format!("{}={}", key.node, hex(&key.public_key)))
        .collect();
    let with_nodes = |step: &str, rest: &[&str]| {
        let mut args = vec!["upgrade-layout".to_owned(), step.to_owned()];
        for arg in &node_args {
            args.extend(["--node".to_owned(), arg.clone()]);
        }
        args.extend(rest.iter().map(|word| (*word).to_owned()));
        args
    };
    fn words(args: &[String]) -> Vec<&str> {
        args.iter().map(String::as_str).collect()
    }
    // prepare: the plan's digests are the change's.
    let plan = unchanged(
        &mut shown,
        cli(&env, &words(&with_nodes("prepare", &["--dry-run"])))
            .await
            .unwrap(),
    );
    let status = cli(&env, &["upgrade-layout", "status"]).await.unwrap();
    assert_eq!(revision(&status), at, "a dry run wrote");
    assert_eq!(field(&status, "operation"), "none");
    let prepared = cli(&env, &words(&with_nodes("prepare", &["--yes"])))
        .await
        .unwrap();
    assert_eq!(
        field(&prepared, "manifest_digest"),
        field(&plan, "manifest_digest")
    );
    let backup = field(&prepared, "backup_digest").to_owned();
    assert_eq!(field(&plan, "backup_digest"), backup);
    at = revision(&cli(&env, &["upgrade-layout", "status"]).await.unwrap());
    // abort and run, planned on the frozen cluster.
    let plan = unchanged(
        &mut shown,
        cli(&env, &["upgrade-layout", "abort", "--dry-run"])
            .await
            .unwrap(),
    );
    assert_eq!(field(&plan, "operation"), "frozen");
    let backup_flag = backup.as_str();
    let plan = unchanged(
        &mut shown,
        cli(
            &env,
            &words(&with_nodes(
                "run",
                &["--backup-digest", backup_flag, "--dry-run"],
            )),
        )
        .await
        .unwrap(),
    );
    assert_eq!(
        field(&plan, "manifest_digest"),
        field(&prepared, "manifest_digest")
    );
    let wrong = "0".repeat(64);
    refused(
        cli(
            &env,
            &words(&with_nodes(
                "run",
                &["--backup-digest", &wrong, "--dry-run"],
            )),
        )
        .await,
        "backup digest",
    );
    let status = cli(&env, &["upgrade-layout", "status"]).await.unwrap();
    assert_eq!(revision(&status), at, "a dry run wrote");
    assert_eq!(field(&status, "operation"), "frozen");
    // The change, then rollback and finalize planned on layout 2.
    cli(
        &env,
        &words(&with_nodes(
            "run",
            &["--backup-digest", backup_flag, "--yes"],
        )),
    )
    .await
    .unwrap();
    let status = cli(&env, &["upgrade-layout", "status"]).await.unwrap();
    at = revision(&status);
    let plan = unchanged(
        &mut shown,
        cli(&env, &["upgrade-layout", "rollback", "--dry-run"])
            .await
            .unwrap(),
    );
    assert_eq!(field(&plan, "layout"), "2");
    assert_eq!(field(&plan, "would_drop"), "");
    unchanged(
        &mut shown,
        cli(
            &env,
            &[
                "upgrade-layout",
                "finalize",
                "--backup-digest",
                &backup,
                "--dry-run",
            ],
        )
        .await
        .unwrap(),
    );
    let plan = unchanged(&mut shown, cli(&env, &["init", "--dry-run"]).await.unwrap());
    assert_eq!(field(&plan, "already_set_up"), "true");
    // A provisioning, planned then applied, with a password the outputs
    // never show.
    let password_file = env.password_file("n4-sentinel", SENTINEL);
    let password_text = password_file.to_str().unwrap();
    let plan = unchanged(
        &mut shown,
        cli(
            &env,
            &[
                "provision",
                "n4",
                "--password-file",
                password_text,
                "--dry-run",
            ],
        )
        .await
        .unwrap(),
    );
    assert_eq!(field(&plan, "already_provisioned"), "false");
    assert_eq!(field(&plan, "members"), "4");
    let status = cli(&env, &["upgrade-layout", "status"]).await.unwrap();
    assert_eq!(revision(&status), at, "a dry run wrote");
    shown.push_str(
        &cli(&env, &["provision", "n4", "--password-file", password_text])
            .await
            .unwrap(),
    );
    let plan = unchanged(
        &mut shown,
        cli(&env, &["exclude", "n4", "--dry-run"]).await.unwrap(),
    );
    assert_eq!(field(&plan, "role_to_revoke"), "knotrel-node-n4");
    assert_eq!(field(&plan, "leases_to_revoke"), "none");
    assert_eq!(
        roles_of(&env, "n4").await,
        sorted_roles(&["knotrel-read", "knotrel-node-n4"])
    );
    // A node's credentials never run a command.
    let as_node: [(&str, Option<String>); 2] = [
        ("KNOTREL_OPERATOR_ETCD_PASSWORD_FILE", None),
        (
            "KNOTREL_CLUSTER_ETCD_PASSWORD_FILE",
            Some(password_text.to_owned()),
        ),
    ];
    refused(
        cli_with(&env, &as_node, &["upgrade-layout", "status"]).await,
        "never use a node's credentials",
    );
    let node_user: [(&str, Option<String>); 2] = [
        ("KNOTREL_OPERATOR_ETCD_USER", Some("n4".to_owned())),
        (
            "KNOTREL_OPERATOR_ETCD_PASSWORD_FILE",
            Some(password_text.to_owned()),
        ),
    ];
    let error = cli_with(&env, &node_user, &["upgrade-layout", "status"])
        .await
        .unwrap_err();
    shown.push_str(&format!("{error} {error:?}"));
    assert!(
        error.to_string().contains("is a provisioned node's"),
        "{error}"
    );
    // A wrong operator password, which etcd refuses, is not repeated.
    let wrong_root: [(&str, Option<String>); 1] = [(
        "KNOTREL_OPERATOR_ETCD_PASSWORD_FILE",
        Some(password_text.to_owned()),
    )];
    let error = cli_with(&env, &wrong_root, &["upgrade-layout", "status"])
        .await
        .unwrap_err();
    shown.push_str(&format!("{error} {error:?}"));
    assert!(!shown.contains(SENTINEL), "{shown}");
    let status = cli(&env, &["upgrade-layout", "status"]).await.unwrap();
    assert_eq!(field(&status, "layout"), "2");
}
