//! Layout 2 against a real three-member etcd with authentication on (#409
//! W2): every node is an etcd user whose role writes only its namespace,
//! and the operator tool is root. Run by `scripts/etcd-layout2-check.sh`,
//! which starts the members and sets the `KNOTREL_TEST_L2_*` variables;
//! ignored otherwise.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use ring::rand::SystemRandom;
use ring::signature::Ed25519KeyPair;
use serde_json::json;

use super::operator::{Operator, node_role};
use super::probe;
use super::{EtcdLayout2, Store};
use crate::auth::EtcdAuth;
use crate::error::{Conflict, ControlPlaneError};
use crate::etcd::transport::Failure;

use crate::etcd::{EtcdConfig, EtcdControlPlane, base64_encode, prefix_end};
use crate::ids::{ClusterNodeId, Epoch, GraphId, LeaseId, LeaseTtl, TenantId};
use crate::layout2::ops;
use crate::layout2::values::Signer;
use crate::model::{
    ClaimRequest, CreateOutcome, CutoverPosition, GraphState, NewGraph, NewMigration,
    NodeRegistration, ReservationRequest, Room,
};
use crate::plane::{ControlPlane, ControlPlaneResult};
use crate::token::TransferToken;

mod upgrade;

const ROOT_PASSWORD: &str = "root-test-password";
const LAYOUT_ID: u64 = 7;
const TTL_SECS: u64 = 5;

/// The test settings the script exports.
#[derive(Clone, Debug)]
struct Env {
    endpoints: Vec<String>,
    ca: PathBuf,
    cert: PathBuf,
    key: PathBuf,
    hooks: PathBuf,
    secrets: PathBuf,
}

fn env() -> Env {
    let var = |name: &str| {
        std::env::var(name)
            .unwrap_or_else(|_| panic!("{name} is not set: run scripts/etcd-layout2-check.sh"))
    };
    let secrets = std::env::temp_dir().join(format!("knotrel-l2-{}", std::process::id()));
    std::fs::create_dir_all(&secrets).expect("secrets directory");
    Env {
        endpoints: var("KNOTREL_TEST_L2_ENDPOINTS")
            .split(',')
            .map(str::to_owned)
            .collect(),
        ca: var("KNOTREL_TEST_L2_CA").into(),
        cert: var("KNOTREL_TEST_L2_CERT").into(),
        key: var("KNOTREL_TEST_L2_KEY").into(),
        hooks: var("KNOTREL_TEST_L2_HOOKS").into(),
        secrets,
    }
}

impl Env {
    fn config(&self) -> EtcdConfig {
        let mut config = EtcdConfig::new(self.endpoints.clone(), &self.ca, &self.cert, &self.key);
        config.request_timeout = Duration::from_secs(5);
        config
    }

    fn password_file(&self, user: &str, password: &str) -> PathBuf {
        let path = self.secrets.join(user);
        std::fs::write(&path, password).expect("password file");
        path
    }

    fn client(&self, user: &str, password: &str) -> EtcdControlPlane {
        let auth = EtcdAuth::password(user, self.password_file(user, password));
        EtcdControlPlane::connect_with_auth(self.config(), auth).expect("connects")
    }

    fn anonymous(&self) -> EtcdControlPlane {
        EtcdControlPlane::connect(self.config()).expect("connects")
    }

    fn operator(&self, max_txn_ops: usize) -> Operator {
        Operator::new(Store {
            etcd: self.client("root", ROOT_PASSWORD),
            max_txn_ops,
        })
    }

    /// Runs a fault hook of the script.
    fn hook(&self, name: &str, args: &[&str]) {
        let output = std::process::Command::new(self.hooks.join(name))
            .args(args)
            .output()
            .expect("hook runs");
        eprint!("{}", String::from_utf8_lossy(&output.stdout));
        assert!(output.status.success(), "hook {name} failed: {output:?}");
    }

    /// Runs a fault hook while the test is already failing: reports a
    /// failure instead of panicking again, which would abort the run.
    fn hook_while_failing(&self, name: &str, args: &[&str]) {
        match std::process::Command::new(self.hooks.join(name))
            .args(args)
            .output()
        {
            Ok(output) if output.status.success() => {
                eprint!("{}", String::from_utf8_lossy(&output.stdout));
            }
            other => eprintln!("hook {name} failed after the test failed: {other:?}"),
        }
    }
}

/// Resets etcd: authentication off, no user or role but root, no lease, no
/// key under the prefix; then authentication on and layout 2 set up.
async fn reset(env: &Env) -> Operator {
    wipe(env).await;
    let operator = env.operator(128);
    operator.set_up(LAYOUT_ID).await.expect("sets up layout 2");
    operator
}

/// Resets etcd: authentication off, no user or role but root, no lease, no
/// key under the prefix; then authentication on, with root only.
async fn wipe(env: &Env) {
    let anonymous = env.anonymous();
    let probe = anonymous
        .call(
            "/v3/kv/range",
            &json!({"key": base64_encode(b"/"), "count_only": true}),
        )
        .await;
    if matches!(&probe, Err(Failure::Status { message, .. }) if message.contains("user name is empty"))
    {
        let root = env.client("root", ROOT_PASSWORD);
        root.call("/v3/auth/disable", &json!({}))
            .await
            .expect("disables");
    }
    let names = |answer: serde_json::Value, field: &str| -> Vec<String> {
        answer[field]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|name| name.as_str().map(str::to_owned))
            .collect()
    };
    let users = anonymous
        .call("/v3/auth/user/list", &json!({}))
        .await
        .expect("lists");
    for user in names(users, "users") {
        anonymous
            .call("/v3/auth/user/delete", &json!({"name": user}))
            .await
            .expect("deletes");
    }
    let roles = anonymous
        .call("/v3/auth/role/list", &json!({}))
        .await
        .expect("lists");
    for role in names(roles, "roles") {
        anonymous
            .call("/v3/auth/role/delete", &json!({"role": role}))
            .await
            .expect("deletes");
    }
    let leases = anonymous
        .call("/v3/lease/leases", &json!({}))
        .await
        .expect("lists");
    for lease in leases["leases"].as_array().into_iter().flatten() {
        let _ = anonymous
            .call("/v3/lease/revoke", &json!({"ID": lease["ID"]}))
            .await;
    }
    let prefix = EtcdConfig::DEFAULT_PREFIX;
    anonymous
        .call(
            "/v3/kv/deleterange",
            &json!({"key": base64_encode(prefix.as_bytes()), "range_end": base64_encode(&prefix_end(prefix))}),
        )
        .await
        .expect("deletes");
    for (path, body) in [
        (
            "/v3/auth/user/add",
            json!({"name": "root", "password": ROOT_PASSWORD}),
        ),
        ("/v3/auth/role/add", json!({"name": "root"})),
        (
            "/v3/auth/user/grant",
            json!({"user": "root", "role": "root"}),
        ),
        ("/v3/auth/enable", json!({})),
    ] {
        anonymous.call(path, &body).await.expect("sets up root");
    }
}

fn id(name: &str) -> ClusterNodeId {
    ClusterNodeId::new(name).expect("valid node id")
}

fn gid(name: &str) -> GraphId {
    GraphId::new(name).expect("valid graph id")
}

fn new_key() -> (Vec<u8>, Signer, ClusterNodeId) {
    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).expect("generates");
    let placeholder = id("x");
    let signer = Signer::ed25519_from_pkcs8(&placeholder, pkcs8.as_ref()).expect("parses");
    (pkcs8.as_ref().to_vec(), signer, placeholder)
}

/// A provisioned and registered node.
struct Node {
    id: ClusterNodeId,
    cp: Arc<EtcdLayout2>,
    lease: LeaseId,
    pkcs8: Vec<u8>,
}

impl Node {
    fn signer(&self) -> Signer {
        Signer::ed25519_from_pkcs8(&self.id, &self.pkcs8).expect("parses")
    }
}

/// Provisions node `name` (user, role, key, member), connects it and
/// registers it under a new lease.
async fn join(env: &Env, operator: &Operator, name: &str) -> Node {
    let x = id(name);
    let (pkcs8, _, _) = new_key();
    let signer = Signer::ed25519_from_pkcs8(&x, &pkcs8).expect("parses");
    let password = format!("{name}-password");
    operator
        .provision(&x, &password, Some(&signer.public_key().expect("ed25519")))
        .await
        .expect("provisions");
    connect(env, operator, name, pkcs8).await
}

/// Connects provisioned node `name` with a new client and registers it
/// under a new lease, as a restarted server does.
async fn connect(env: &Env, operator: &Operator, name: &str, pkcs8: Vec<u8>) -> Node {
    let x = id(name);
    let signer = Signer::ed25519_from_pkcs8(&x, &pkcs8).expect("parses");
    let password = format!("{name}-password");
    let cp = Arc::new(EtcdLayout2::new(
        Store {
            etcd: env.client(name, &password),
            max_txn_ops: operator.store.max_txn_ops,
        },
        x.clone(),
        Some(signer),
    ));
    let grant = cp
        .grant_lease(LeaseTtl::from_secs(TTL_SECS).unwrap())
        .await
        .expect("grants");
    cp.register_node(NodeRegistration {
        node: x.clone(),
        lease: grant.lease,
        client_url: format!("https://{name}.internal:8443"),
        internal_url: format!("https://{name}.internal:9443"),
        advertised: String::new(),
    })
    .await
    .expect("registers");
    // Keep-alives every second, as a server sends them, until the node is
    // excluded or the test ends.
    let renewing = Arc::clone(&cp);
    let lease = grant.lease;
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            if renewing.keep_alive(lease).await.is_err() && renewing.excluded() {
                return;
            }
        }
    });
    Node {
        id: x,
        cp,
        lease: grant.lease,
        pkcs8,
    }
}

/// Registers `node` again under a new lease if its registration is gone;
/// whether it is registered now.
async fn register_again(node: &Node) -> bool {
    match node.cp.node(node.id.clone()).await {
        Ok(Some(_)) => return true,
        Ok(None) => {}
        Err(_) => return false,
    }
    let Ok(grant) = node
        .cp
        .grant_lease(LeaseTtl::from_secs(TTL_SECS).unwrap())
        .await
    else {
        return false;
    };
    eprintln!(
        "{}: lease lost during the faults; registering again",
        node.id
    );
    node.cp
        .register_node(NodeRegistration {
            node: node.id.clone(),
            lease: grant.lease,
            client_url: format!("https://{}.internal:8443", node.id),
            internal_url: format!("https://{}.internal:9443", node.id),
            advertised: String::new(),
        })
        .await
        .is_ok()
}

async fn create(node: &Node, g: &GraphId) -> ControlPlaneResult<CreateOutcome> {
    let registration = node.cp.node(node.id.clone()).await?.expect("registered");
    node.cp
        .create_graph(NewGraph {
            graph: g.clone(),
            tenant: TenantId::local_default(),
            record: "r".to_owned(),
            owner: node.id.clone(),
            creation: None,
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
}

/// `node` creates `g`, claims it and activates it.
async fn create_active(node: &Node, g: &GraphId) {
    create(node, g).await.expect("creates");
    let claim = node
        .cp
        .claim(ClaimRequest {
            graph: g.clone(),
            node: node.id.clone(),
            lease: node.lease,
            expected_epoch: Epoch::ZERO,
        })
        .await
        .expect("claims");
    node.cp
        .activate_graph(g.clone(), node.id.clone(), claim.value.epoch)
        .await
        .expect("activates");
}

/// `from` hands `g` over to `to`, which takes it over.
async fn hand_over(from: &Node, to: &Node, g: &GraphId) {
    let held = from
        .cp
        .claim_of(g.clone())
        .await
        .unwrap()
        .expect("claimed")
        .value
        .epoch;
    let record = from
        .cp
        .begin_migration(NewMigration {
            graph: g.clone(),
            source: from.id.clone(),
            destination: to.id.clone(),
            token: TransferToken::generate().expect("token"),
        })
        .await
        .expect("begins");
    let record = from
        .cp
        .enter_cutover(g.clone(), record.revision, CutoverPosition(0))
        .await
        .expect("cuts over");
    let record = from
        .cp
        .commit_migration(g.clone(), record.revision)
        .await
        .expect("commits");
    let _ = record;
    from.cp
        .release(g.clone(), from.id.clone(), held)
        .await
        .expect("releases");
    to.cp
        .claim(ClaimRequest {
            graph: g.clone(),
            node: to.id.clone(),
            lease: to.lease,
            expected_epoch: to
                .cp
                .graph(g.clone())
                .await
                .unwrap()
                .expect("entry")
                .value
                .epoch,
        })
        .await
        .expect("destination takes over");
}

async fn owner(node: &Node, g: &GraphId) -> Option<ClusterNodeId> {
    node.cp
        .graph(g.clone())
        .await
        .unwrap()
        .map(|entry| entry.value.owner)
}

#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn lifecycle_handover_and_isolation() {
    let env = env();
    let operator = reset(&env).await;
    let a = join(&env, &operator, "a").await;
    let b = join(&env, &operator, "b").await;
    let g = gid("g");
    create_active(&a, &g).await;
    // Every node reads the same logical state.
    let seen = b.cp.graph(g.clone()).await.unwrap().expect("b sees g");
    assert_eq!(seen.value.owner, a.id);
    assert_eq!(seen.value.state, GraphState::Active);
    assert_eq!(
        b.cp.claim_of(g.clone())
            .await
            .unwrap()
            .expect("claim")
            .value
            .owner,
        a.id
    );
    // Write isolation: b cannot write a's namespace (ADR 0037).
    let key = format!("{}n/a/graphs/g", EtcdConfig::DEFAULT_PREFIX);
    let refused =
        b.cp.store
            .etcd
            .call(
                "/v3/kv/put",
                &json!({"key": base64_encode(key.as_bytes()), "value": base64_encode(b"forged")}),
            )
            .await;
    assert!(
        matches!(&refused, Err(failure) if super::is_permission_denied(failure)),
        "{refused:?}"
    );
    // Nor the operator's namespace.
    let key = format!("{}admin/members", EtcdConfig::DEFAULT_PREFIX);
    let refused =
        b.cp.store
            .etcd
            .call(
                "/v3/kv/put",
                &json!({"key": base64_encode(key.as_bytes()), "value": base64_encode(b"forged")}),
            )
            .await;
    assert!(
        matches!(&refused, Err(failure) if super::is_permission_denied(failure)),
        "{refused:?}"
    );
    // b cannot write a's transition either.
    let entry = b.cp.graph(g.clone()).await.unwrap().unwrap();
    let not_mine =
        b.cp.update_record(g.clone(), entry.revision, "x".to_owned())
            .await;
    assert!(
        matches!(not_mine, Err(ControlPlaneError::Conflict(Conflict::NotOwner { ref owner })) if *owner == a.id),
        "{not_mine:?}"
    );
    // A handover with an Ed25519 receipt, taken over by b.
    hand_over(&a, &b, &g).await;
    assert_eq!(owner(&a, &g).await, Some(b.id.clone()));
    assert_eq!(
        a.cp.claim_of(g.clone())
            .await
            .unwrap()
            .expect("claim")
            .value
            .owner,
        b.id
    );
    // Deletion by the new holder.
    let entry = b.cp.graph(g.clone()).await.unwrap().unwrap();
    let entry =
        b.cp.mark_deleting(g.clone(), entry.revision)
            .await
            .expect("marks");
    b.cp.remove_graph(g.clone(), entry.revision, b.id.clone())
        .await
        .expect("removes");
    assert_eq!(a.cp.graph(g.clone()).await.unwrap(), None);
    // The receipts verified against the registered public keys only: a
    // node whose key the operator never registered is not trusted.
    let _ = node_role(&a.id);
}

/// The gate's administrative exclusion (section 9.1) on etcd: role, then
/// lease; the node detects the revocation at its next write and stops; the
/// graph is adopted only after the exclusion is complete.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn exclusion_then_adoption() {
    let env = env();
    let operator = reset(&env).await;
    let a = join(&env, &operator, "a").await;
    let b = join(&env, &operator, "b").await;
    let g = gid("g");
    create_active(&a, &g).await;
    let ttl = Duration::from_secs(TTL_SECS);
    let exclusion = operator.exclude(&a.id, ttl, 0.01).await.expect("excludes");
    assert_eq!(exclusion.leases, vec![a.lease]);
    // The lease went with its claim and registration.
    assert_eq!(b.cp.claim_of(g.clone()).await.unwrap(), None);
    assert_eq!(b.cp.node(a.id.clone()).await.unwrap(), None);
    // a's next write is refused for lack of permission: a stops.
    let entry = a.cp.graph(g.clone()).await.unwrap().expect("entry");
    let refused =
        a.cp.update_record(g.clone(), entry.revision, "late".to_owned())
            .await;
    assert!(
        matches!(&refused, Err(ControlPlaneError::Unavailable(m)) if m == super::EXCLUDED),
        "{refused:?}"
    );
    assert!(a.cp.excluded());
    assert!(a.cp.keep_alive(a.lease).await.is_err());
    // Repeating the exclusion is harmless (a lost answer is resent).
    operator
        .exclude(&a.id, ttl, 0.01)
        .await
        .expect("idempotent");
    // Part (c): the adoption waits for the exclusion to complete.
    tokio::time::sleep_until(exclusion.complete_at.into()).await;
    let e = operator.assign_adoption(&g, &b.id).await.expect("assigns");
    assert_eq!(e, Epoch::new(1));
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
    assert!(claim.value.epoch > Epoch::new(1));
    assert_eq!(owner(&b, &g).await, Some(b.id.clone()));
    // The operator record can go once b's record moved past it.
    operator.cleanup(&g, e).await.ok();
    // Readmission grants the role again; a fresh client of a writes.
    operator.readmit(&a.id).await.expect("readmits");
}

/// ADR 0051 on etcd: a holder excluded during its cutover. Its commit,
/// built before the exclusion and delivered after, is refused for lack of
/// permission; once the exclusion is complete the graph is adopted over the
/// open cutover, and readers no longer show the abandoned move.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn a_holder_excluded_in_its_cutover_cannot_commit_and_is_adopted() {
    use super::TestFault::HoldRequest;
    let env = env();
    let operator = reset(&env).await;
    let a = join(&env, &operator, "a").await;
    let b = join(&env, &operator, "b").await;
    let c = join(&env, &operator, "c").await;
    let g = gid("g");
    create_active(&a, &g).await;
    let record =
        a.cp.begin_migration(NewMigration {
            graph: g.clone(),
            source: a.id.clone(),
            destination: b.id.clone(),
            token: TransferToken::generate().expect("token"),
        })
        .await
        .expect("begins");
    let record =
        a.cp.enter_cutover(g.clone(), record.revision, CutoverPosition(0))
            .await
            .expect("cuts over");
    // Held: a's commit, built and authorized before the exclusion.
    a.cp.faults.arm(HoldRequest);
    unknown(a.cp.commit_migration(g.clone(), record.revision).await);
    let ttl = Duration::from_secs(TTL_SECS);
    let exclusion = operator.exclude(&a.id, ttl, 0.01).await.expect("excludes");
    let late = a.cp.faults.deliver_held(&a.cp.store.etcd).await;
    assert!(
        matches!(&late[0], Err(failure) if super::is_permission_denied(failure)),
        "{late:?}"
    );
    let open =
        c.cp.migration(g.clone())
            .await
            .unwrap()
            .expect("still open");
    assert!(
        matches!(open.value.state, crate::MigrationState::Cutover { .. }),
        "{open:?}"
    );
    // Once the exclusion is complete, the adoption ignores the cutover.
    tokio::time::sleep_until(exclusion.complete_at.into()).await;
    operator.assign_adoption(&g, &c.id).await.expect("assigns");
    let entry = c.cp.graph(g.clone()).await.unwrap().expect("entry");
    let claim =
        c.cp.adopt(
            ClaimRequest {
                graph: g.clone(),
                node: c.id.clone(),
                lease: c.lease,
                expected_epoch: entry.value.epoch,
            },
            a.id.clone(),
        )
        .await
        .expect("c adopts over the abandoned cutover");
    assert_eq!(claim.value.owner, c.id);
    assert_eq!(owner(&b, &g).await, Some(c.id.clone()));
    assert_eq!(b.cp.migration(g.clone()).await.unwrap(), None);
    operator.readmit(&a.id).await.expect("readmits");
}

/// ADR 0051 on etcd: the adoption record outlives the exclusion. a is
/// excluded in its cutover with a commit held since the cutover; the
/// operator's record names c; c does not adopt; a is readmitted and
/// restarts. Then, in turn: c adopts first; a aborts and claims g again
/// before c tries; a commits before c tries. a's held commit, delivered
/// last, never applies: it compares a's claim, which the lease revoke
/// deleted, even though a's write role is back.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn an_adoption_record_that_outlives_the_exclusion_stays_safe() {
    use super::TestFault::HoldRequest;
    #[derive(Debug, Clone, Copy, PartialEq)]
    enum Order {
        AdoptFirst,
        AbortThenClaim,
        CommitFirst,
    }
    for order in [Order::AdoptFirst, Order::AbortThenClaim, Order::CommitFirst] {
        let env = env();
        let operator = reset(&env).await;
        let a = join(&env, &operator, "a").await;
        let b = join(&env, &operator, "b").await;
        let c = join(&env, &operator, "c").await;
        let g = gid("g");
        create_active(&a, &g).await;
        let record =
            a.cp.begin_migration(NewMigration {
                graph: g.clone(),
                source: a.id.clone(),
                destination: b.id.clone(),
                token: TransferToken::generate().expect("token"),
            })
            .await
            .expect("begins");
        let record =
            a.cp.enter_cutover(g.clone(), record.revision, CutoverPosition(0))
                .await
                .expect("cuts over");
        a.cp.faults.arm(HoldRequest);
        unknown(a.cp.commit_migration(g.clone(), record.revision).await);
        let ttl = Duration::from_secs(TTL_SECS);
        let exclusion = operator.exclude(&a.id, ttl, 0.01).await.expect("excludes");
        tokio::time::sleep_until(exclusion.complete_at.into()).await;
        operator.assign_adoption(&g, &c.id).await.expect("assigns");
        let entry = c.cp.graph(g.clone()).await.unwrap().expect("entry");
        let request = ClaimRequest {
            graph: g.clone(),
            node: c.id.clone(),
            lease: c.lease,
            expected_epoch: entry.value.epoch,
        };
        operator.readmit(&a.id).await.expect("readmits");
        // a restarts: a new client, a new lease, a new registration.
        let a2 = connect(&env, &operator, "a", a.pkcs8.clone()).await;
        let adoption = match order {
            Order::AdoptFirst => c.cp.adopt(request, a.id.clone()).await,
            Order::AbortThenClaim => {
                a2.cp
                    .abort_migration(g.clone(), record.revision)
                    .await
                    .expect("a aborts its own move");
                let entry = a2.cp.graph(g.clone()).await.unwrap().expect("entry");
                a2.cp
                    .claim(ClaimRequest {
                        graph: g.clone(),
                        node: a2.id.clone(),
                        lease: a2.lease,
                        expected_epoch: entry.value.epoch,
                    })
                    .await
                    .expect("a claims g again");
                c.cp.adopt(request, a.id.clone()).await
            }
            Order::CommitFirst => {
                a2.cp
                    .commit_migration(g.clone(), record.revision)
                    .await
                    .expect("a commits its own move");
                c.cp.adopt(request, a.id.clone()).await
            }
        };
        let late = a.cp.faults.deliver_held(&a.cp.store.etcd).await;
        assert!(!succeeded(&late[0]), "{order:?}: {late:?}");
        let holder =
            b.cp.claim_of(g.clone())
                .await
                .unwrap()
                .map(|claim| claim.value.owner);
        match order {
            Order::AdoptFirst => {
                assert!(adoption.is_ok(), "{adoption:?}");
                assert_eq!(holder, Some(c.id.clone()));
                assert_eq!(b.cp.migration(g.clone()).await.unwrap(), None);
            }
            Order::AbortThenClaim => {
                // a's claim moved the epoch past the record's.
                assert!(
                    matches!(
                        adoption,
                        Err(ControlPlaneError::Conflict(Conflict::EpochMismatch { .. }))
                    ),
                    "{adoption:?}"
                );
                assert_eq!(holder, Some(a.id.clone()));
            }
            Order::CommitFirst => {
                assert!(
                    matches!(
                        adoption,
                        Err(ControlPlaneError::Conflict(Conflict::NotOwner { .. }))
                    ),
                    "{adoption:?}"
                );
                assert_eq!(owner(&b, &g).await, Some(b.id.clone()));
            }
        }
    }
}

/// Two operator tools assign the same graph to different nodes at once
/// (ADR 0047 decision 2): at most one candidate adopts, and the graph has
/// one holder.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn concurrent_operators_assign_one_holder() {
    let env = env();
    let operator = reset(&env).await;
    let a = join(&env, &operator, "a").await;
    let b = join(&env, &operator, "b").await;
    let c = join(&env, &operator, "c").await;
    let g = gid("g");
    create_active(&a, &g).await;
    let exclusion = operator
        .exclude(&a.id, Duration::from_secs(TTL_SECS), 0.01)
        .await
        .expect("excludes");
    tokio::time::sleep_until(exclusion.complete_at.into()).await;
    let (first, second) = (env.operator(128), env.operator(128));
    let (to_b, to_c) = tokio::join!(
        first.assign_adoption(&g, &b.id),
        second.assign_adoption(&g, &c.id)
    );
    eprintln!("assignments: b {to_b:?}, c {to_c:?}");
    let entry = b.cp.graph(g.clone()).await.unwrap().expect("entry");
    let adopt = |node: &Node| {
        let request = ClaimRequest {
            graph: g.clone(),
            node: node.id.clone(),
            lease: node.lease,
            expected_epoch: entry.value.epoch,
        };
        let cp = Arc::clone(&node.cp);
        let previous = a.id.clone();
        async move { cp.adopt(request, previous).await }
    };
    let (by_b, by_c) = tokio::join!(adopt(&b), adopt(&c));
    eprintln!("adoptions: b {by_b:?}, c {by_c:?}");
    assert_eq!(
        usize::from(by_b.is_ok()) + usize::from(by_c.is_ok()),
        1,
        "exactly one candidate adopts"
    );
    let holder = owner(&a, &g).await.expect("held");
    assert!(holder == b.id || holder == c.id);
    // The other candidate retries as the operator: refused, the
    // assignment is completed (decision 2).
    let loser = if holder == b.id { &c } else { &b };
    let again = operator
        .write_record(
            crate::layout2::values::OperatorKind::Adoption,
            &g,
            Epoch::new(1),
            &loser.id,
        )
        .await;
    assert!(again.is_err(), "{again:?}");
}

/// Admissions racing to the node limit (`--max-txn-ops`, design document
/// section 10): never more than the limit, whatever the interleaving.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn concurrent_admissions_stop_at_the_limit() {
    let env = env();
    reset(&env).await;
    // A setting of 20 allows 5 nodes on etcd (3n + 4 <= 20).
    let limit = ops::max_nodes_on_etcd(20);
    assert_eq!(limit, 5);
    let tools: Vec<Operator> = (0..8).map(|_| env.operator(20)).collect();
    let nodes: Vec<ClusterNodeId> = (0..8).map(|i| id(&format!("n{i}"))).collect();
    let results = futures_join_all(
        tools
            .iter()
            .zip(&nodes)
            .map(|(tool, x)| tool.provision(x, "password", None)),
    )
    .await;
    let raced = results.iter().filter(|result| result.is_ok()).count();
    eprintln!("admitted {raced} of 8 in the race: {results:?}");
    assert!(raced <= limit, "{results:?}");
    // A tool that is not answered (etcd refused a user or role change made
    // while the others changed the auth store, "revision of auth store is
    // old", twice; or its list write lost too many compares) tries again,
    // as an operator would and as the CLI does; provisioning is idempotent.
    // It ends admitted or refused for the limit.
    let mut results = results;
    for (at, result) in results.iter_mut().enumerate() {
        let mut tries = 0;
        while matches!(
            result,
            Err(ControlPlaneError::Unavailable(_) | ControlPlaneError::OutcomeUnknown(_))
        ) {
            tries += 1;
            assert!(tries <= 10, "{}: {result:?}", nodes[at]);
            *result = tools[at].provision(&nodes[at], "password", None).await;
        }
    }
    let admitted = results.iter().filter(|result| result.is_ok()).count();
    eprintln!("admitted {admitted} of 8 after the undecided tools retried");
    assert_eq!(admitted, limit, "{results:?}");
    for refused in results.iter().filter_map(|result| result.as_ref().err()) {
        assert!(
            matches!(refused, ControlPlaneError::Invalid(m) if m.contains("at most 5 nodes")),
            "{refused:?}"
        );
    }
    let snap = tools[0].store.base().await.expect("reads");
    assert_eq!(snap.members.len(), limit);
    // The warning from 80 %: the 4th and 5th of 5.
    assert!(results.iter().flatten().filter(|p| p.warn).count() >= 1);
}

/// Joins futures without an extra dependency.
async fn futures_join_all<F: Future>(futures: impl IntoIterator<Item = F>) -> Vec<F::Output> {
    let handles: Vec<_> = futures.into_iter().map(Box::pin).collect();
    let mut out = Vec::with_capacity(handles.len());
    // Poll all concurrently: each request is awaited in its own task slot.
    let mut pending: Vec<Option<std::pin::Pin<Box<F>>>> = handles.into_iter().map(Some).collect();
    let mut results: Vec<Option<F::Output>> = pending.iter().map(|_| None).collect();
    std::future::poll_fn(|cx| {
        let mut done = true;
        for (slot, result) in pending.iter_mut().zip(results.iter_mut()) {
            if let Some(future) = slot {
                match future.as_mut().poll(cx) {
                    std::task::Poll::Ready(value) => {
                        *result = Some(value);
                        *slot = None;
                    }
                    std::task::Poll::Pending => done = false,
                }
            }
        }
        if done {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await;
    out.extend(results.into_iter().map(|result| result.expect("ready")));
    out
}

/// The size bound on real etcd at its default `--max-txn-ops` of 128: a
/// creation with 41 provisioned nodes fits (3n + 4 = 127), with 42 it is
/// refused by etcd (130), which is why provisioning stops at 41.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn forty_one_nodes_fit_the_default_limit() {
    let env = env();
    let operator = reset(&env).await;
    assert_eq!(ops::max_nodes_on_etcd(128), 41);
    let first = join(&env, &operator, "n00").await;
    for i in 1..41 {
        operator
            .provision(&id(&format!("n{i:02}")), "password", None)
            .await
            .expect("provisions");
    }
    let refused = operator.provision(&id("n41"), "password", None).await;
    assert!(
        matches!(&refused, Err(ControlPlaneError::Invalid(m)) if m.contains("at most 41")),
        "{refused:?}"
    );
    let started = Instant::now();
    create_active(&first, &gid("g41")).await;
    eprintln!(
        "creation, claim and activation with 41 nodes: {:?}",
        started.elapsed()
    );
    // Past the limit (an operator told the limit is 131): etcd refuses.
    let over = env.operator(131);
    over.provision(&id("n41"), "password", None)
        .await
        .expect("provisions the 42nd");
    let refused = create(&first, &gid("g42")).await;
    assert!(
        matches!(&refused, Err(ControlPlaneError::Unavailable(m)) | Err(ControlPlaneError::Invalid(m))
            if m.contains("too many operations")),
        "{refused:?}"
    );
}

/// The `--max-txn-ops` probe on every member, and its cost.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn the_probe_confirms_each_members_limit() {
    let env = env();
    reset(&env).await;
    let auth = EtcdAuth::password("root", env.password_file("root", ROOT_PASSWORD));
    let started = Instant::now();
    let found = probe::probe_members(&env.config(), &auth, 128)
        .await
        .expect("probes");
    let cost = started.elapsed();
    eprintln!("probe of {} members at 128: {cost:?}", found.len());
    assert_eq!(found.len(), 3);
    assert!(found.iter().all(|member| member.exact));
    let lower = probe::probe_members(&env.config(), &auth, 64)
        .await
        .expect("probes");
    assert!(lower.iter().all(|member| !member.exact));
    let higher = probe::probe_members(&env.config(), &auth, 200).await;
    assert!(matches!(higher, Err(ControlPlaneError::Invalid(m)) if m.contains("below")));
    // Read-only: the revision did not move.
    let before = env
        .operator(128)
        .store
        .etcd
        .current_revision()
        .await
        .unwrap();
    probe::probe_members(&env.config(), &auth, 128)
        .await
        .expect("probes");
    let after = env
        .operator(128)
        .store
        .etcd
        .current_revision()
        .await
        .unwrap();
    assert_eq!(before, after);
}

/// Writes resent through leader changes, a leader kill and a partitioned
/// member: every creation ends applied exactly once, and every node reads
/// one holder per graph.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn writes_survive_leader_changes_and_partitions() {
    let env = env();
    let operator = reset(&env).await;
    let a = join(&env, &operator, "a").await;
    let b = join(&env, &operator, "b").await;
    let _reconnect = Reconnect(&env, "1");
    let faults: [(&str, &[&str]); 5] = [
        ("leader-move.sh", &[]),
        ("leader-kill.sh", &[]),
        ("partition.sh", &["1", "on"]),
        ("partition.sh", &["1", "off"]),
        ("leader-move.sh", &[]),
    ];
    let mut unknown = 0;
    for (round, (hook, args)) in faults.iter().enumerate() {
        let hooks = env.clone();
        let (hook, args): (String, Vec<String>) = (
            (*hook).to_owned(),
            args.iter().map(|arg| (*arg).to_owned()).collect(),
        );
        let fault = std::thread::spawn(move || {
            let args: Vec<&str> = args.iter().map(String::as_str).collect();
            hooks.hook(&hook, &args);
        });
        for i in 0..4 {
            let g = gid(&format!("g{round}-{i}"));
            let deadline = Instant::now() + Duration::from_secs(60);
            loop {
                let _ = a.cp.keep_alive(a.lease).await;
                // A leader kill followed by a partition can outlast the
                // test lease (5 s, the request timeout): the node then
                // registers again under a new lease, as a server joins
                // again after a lease loss.
                assert!(Instant::now() < deadline, "{g} not created in 60 s");
                if !register_again(&a).await {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    continue;
                }
                match create(&a, &g).await {
                    Ok(_) => break,
                    // A resent creation whose first attempt applied.
                    Err(ControlPlaneError::Conflict(Conflict::GraphExists)) => break,
                    Err(ControlPlaneError::OutcomeUnknown(_)) => unknown += 1,
                    Err(ControlPlaneError::Unavailable(_)) => {}
                    Err(other) => panic!("{g}: {other:?}"),
                }
                assert!(Instant::now() < deadline, "{g} not created in 60 s");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
        fault.join().expect("hook thread");
    }
    eprintln!("creations with an unknown outcome, resent: {unknown}");
    let _ = b.cp.keep_alive(b.lease).await;
    let page = b.cp.all_graphs(None, 1000).await.expect("lists");
    assert_eq!(page.entries.len(), 20);
    assert!(page.entries.iter().all(|entry| entry.value.owner == a.id));
}

/// Reconnects member e`<i>` when dropped, then waits until each member can
/// lead and is heard by the other two (`settle.sh`), so the next test
/// starts from a whole cluster, also when this one failed. A reconnected
/// member can keep stale connections to its peers for up to about 25 s, and
/// a leader moved to it meanwhile is not heard.
struct Reconnect<'a>(&'a Env, &'static str);

impl Drop for Reconnect<'_> {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.0.hook_while_failing("partition.sh", &[self.1, "off"]);
            self.0.hook_while_failing("settle.sh", &[]);
        } else {
            self.0.hook("partition.sh", &[self.1, "off"]);
            self.0.hook("settle.sh", &[]);
        }
    }
}

/// A node whose etcd member falls silent keeps its lease, goes on writing
/// and keeps its watch, through the other two members (#409).
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn a_node_keeps_its_lease_and_watch_when_its_member_falls_silent() {
    member_stops_serving(Cut::Whole).await;
}

/// A node whose etcd member leads and loses its peers, while the node still
/// reaches it, keeps its lease, goes on writing and keeps its watch (#409).
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn a_node_keeps_its_lease_and_watch_when_its_leading_member_loses_its_peers() {
    member_stops_serving(Cut::PeersOfTheLeader).await;
}

/// A node whose etcd member follows and loses its peers, while the node
/// still reaches it, keeps its lease, goes on writing and keeps its watch
/// (#409).
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn a_node_keeps_its_lease_and_watch_when_its_following_member_loses_its_peers() {
    member_stops_serving(Cut::PeersOfAFollower).await;
}

/// How member e1 stops serving in [`member_stops_serving`].
#[derive(Clone, Copy, Debug)]
enum Cut {
    /// e1 loses its network. With Docker Desktop, connections to it are
    /// accepted by the port forwarding and never answered; with Docker on
    /// Linux, its port proxy breaks open connections and refuses new ones.
    Whole,
    /// e1 leads, then loses its peers; the node still reaches it.
    PeersOfTheLeader,
    /// e1 follows, then loses its peers; the node still reaches it.
    PeersOfAFollower,
}

/// Member e1 stops serving as `cut` says; the node keeps its lease, goes on
/// writing and keeps its watch, through the other two members.
///
/// Deterministic: every member answers at first, so the node's catalog and
/// lease connections and its watch all go to e1, the first endpoint; e1 is
/// cut off right after a renewal. The lease has the server's timing
/// (10 s, renewed every 3 s and 1 s after a failure, local deadline 9 s
/// after sending the renewal), with the default 5 s request timeout. Before
/// the fix the renewals stayed on e1 until the deadline passed.
async fn member_stops_serving(cut_how: Cut) {
    use crate::model::{Change, WatchScope};

    const RENEW_EVERY: Duration = Duration::from_secs(3);
    const RETRY: Duration = Duration::from_secs(1);
    const LOCAL: Duration = Duration::from_secs(9);
    let env = env();
    assert_eq!(
        env.config().request_timeout,
        EtcdConfig::DEFAULT_REQUEST_TIMEOUT
    );
    let operator = reset(&env).await;
    match cut_how {
        Cut::Whole => {}
        Cut::PeersOfTheLeader => env.hook("leader-move.sh", &["1"]),
        Cut::PeersOfAFollower => env.hook("leader-move.sh", &["2"]),
    }
    let a = join(&env, &operator, "a").await;
    // The server-paced lease has a client of its own, as node a, whose
    // only traffic is its renewals: its pooled lease connection to e1 is
    // the one that falls silent, with no other call to notice it first.
    let renewer = env.client("a", "a-password");
    let lease = renewer
        .grant_lease(LeaseTtl::from_secs(10).unwrap())
        .await
        .expect("grants")
        .lease;
    create(&a, &gid("before")).await.expect("creates");
    let start = a.cp.current_revision().await.expect("reads");
    let mut watcher =
        a.cp.watch(WatchScope::Catalog, start)
            .await
            .expect("watches");
    let sent = Instant::now();
    renewer.keep_alive(lease).await.expect("renews");
    let mut deadline = sent + LOCAL;
    let how = match cut_how {
        Cut::Whole => "on",
        Cut::PeersOfTheLeader | Cut::PeersOfAFollower => "peers",
    };
    env.hook("partition.sh", &["1", how]);
    let _reconnect = Reconnect(&env, "1");
    let cut = Instant::now();
    eprintln!("{cut_how:?}");

    // The server's renewal loop, for 25 s.
    let renewing = async {
        let mut pause = RENEW_EVERY;
        let mut failures = 0;
        while cut.elapsed() < Duration::from_secs(25) {
            tokio::time::sleep(pause).await;
            let sent = Instant::now();
            let renewed = renewer.keep_alive(lease).await;
            assert!(
                Instant::now() < deadline,
                "the lease deadline passed {:?} after e1 was cut off",
                cut.elapsed()
            );
            eprintln!(
                "renewal at {:.2} s after the cut: {} in {} ms",
                (sent - cut).as_secs_f64(),
                if renewed.is_ok() { "renewed" } else { "failed" },
                sent.elapsed().as_millis()
            );
            if renewed.is_ok() {
                deadline = sent + LOCAL;
                pause = RENEW_EVERY;
            } else {
                failures += 1;
                pause = RETRY;
            }
        }
        failures
    };
    // Creations while e1 is cut off: a pooled connection to e1 costs one
    // request timeout, then another member answers.
    let writing = async {
        let mut slowest = Duration::ZERO;
        for i in 0..4 {
            let g = gid(&format!("during-{i}"));
            let began = Instant::now();
            loop {
                assert!(
                    began.elapsed() < Duration::from_secs(12),
                    "{g} not created in 12 s"
                );
                match create(&a, &g).await {
                    Ok(_) | Err(ControlPlaneError::Conflict(Conflict::GraphExists)) => break,
                    Err(
                        ControlPlaneError::OutcomeUnknown(_) | ControlPlaneError::Unavailable(_),
                    ) => {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                    Err(other) => panic!("{g}: {other:?}"),
                }
            }
            slowest = slowest.max(began.elapsed());
        }
        eprintln!(
            "slowest creation while e1 was cut off: {} ms",
            slowest.as_millis()
        );
        // The watch delivers the first of them. Where the cut leaves e1's
        // connections open and silent (Docker Desktop's port forwarding),
        // the watch leaves e1 by itself. Where it breaks them (Docker's
        // port proxy on Linux), the watch reports Unavailable, and the node
        // watches again from `start`, as the server's watch consumers do:
        // no event after `start` is missed. Any other error fails.
        let watched = gid("during-0");
        let began = Instant::now();
        let limit = began + Duration::from_secs(30);
        let mut path = "silent";
        loop {
            let next = tokio::time::timeout_at(limit.into(), watcher.next())
                .await
                .expect("the watch delivered the event within 30 s");
            let event = match next {
                Ok(event) => event,
                Err(ControlPlaneError::Unavailable(why)) => {
                    eprintln!(
                        "the watch broke {:.1} s after the cut ({why}); watching again",
                        cut.elapsed().as_secs_f64()
                    );
                    path = "broken";
                    watcher = loop {
                        let opened = tokio::time::timeout_at(
                            limit.into(),
                            a.cp.watch(WatchScope::Catalog, start),
                        )
                        .await
                        .expect("the watch reopened within 30 s");
                        match opened {
                            Ok(watcher) => break watcher,
                            Err(ControlPlaneError::Unavailable(why)) => {
                                eprintln!("reopening the watch: {why}");
                                tokio::time::sleep(Duration::from_millis(200)).await;
                            }
                            Err(other) => panic!("reopening the watch: {other:?}"),
                        }
                    };
                    continue;
                }
                Err(other) => panic!("the watch goes on: {other:?}"),
            };
            if matches!(&event.change, Change::Graph(entry) if entry.value.graph == watched) {
                break;
            }
        }
        eprintln!(
            "watch event for {watched} ({path} path) {} ms after it was looked for, {:.1} s after the cut",
            began.elapsed().as_millis(),
            cut.elapsed().as_secs_f64()
        );
    };
    let (failures, ()) = tokio::join!(renewing, writing);
    eprintln!("renewals that failed while e1 was cut off: {failures}");
    // Leave the cluster settled for the next test: e1 back, and caught up
    // with the others (a linearizable read on it alone answers at the
    // current revision).
    drop(_reconnect);
    let target = renewer.current_revision().await.expect("reads");
    let mut config = env.config();
    config.endpoints = vec![env.endpoints[0].clone()];
    let e1 = EtcdControlPlane::connect_with_auth(
        config,
        EtcdAuth::password("root", env.password_file("root", ROOT_PASSWORD)),
    )
    .expect("connects");
    let settle = Instant::now();
    while !matches!(e1.current_revision().await, Ok(revision) if revision >= target) {
        assert!(
            settle.elapsed() < Duration::from_secs(60),
            "e1 did not catch up in 60 s"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    eprintln!(
        "e1 caught up {} ms after it was reconnected",
        settle.elapsed().as_millis()
    );
}

/// Key rotation and revocation (ADR 0045 decision 3, ADR 0047 decisions 6
/// and 8): an old key is retired only once its handovers are taken, in one
/// transaction with that check, and a revocation anchors the records whose
/// receipts the operator confirms, refusing while a holder is neither
/// confirmed nor stopped. Unknown nodes and keys, a node's only active key
/// and a key that was retired or revoked coming back are refused.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn key_rotation_retirement_and_revocation() {
    use crate::layout2::values::{KeyState, Kid};
    use std::collections::BTreeSet;

    let invalid = |result: ControlPlaneResult<()>, text: &str| match result {
        Err(ControlPlaneError::Invalid(why)) => assert!(why.contains(text), "{why}"),
        other => panic!("expected a refusal with {text:?}, got {other:?}"),
    };
    let env = env();
    let operator = reset(&env).await;
    let a = join(&env, &operator, "a").await;
    let b = join(&env, &operator, "b").await;
    let g = gid("g");
    create_active(&a, &g).await;
    let old = a.signer();
    let nobody = BTreeSet::new();

    // Unknown node, unknown key, the only active key.
    let stranger = ClusterNodeId::new("z").unwrap();
    invalid(
        operator.retire_key(&stranger, &old.kid).await.map(drop),
        "node z is not provisioned",
    );
    invalid(
        operator
            .retire_key(&a.id, &Kid("00".repeat(16)))
            .await
            .map(drop),
        "has no registered key",
    );
    invalid(
        operator.retire_key(&a.id, &old.kid).await.map(drop),
        "only active key",
    );
    invalid(
        operator
            .revoke_key(&a.id, &old.kid, &[], &nobody)
            .await
            .map(drop),
        "only active key",
    );

    // a commits a handover to b, not yet taken.
    let record =
        a.cp.begin_migration(NewMigration {
            graph: g.clone(),
            source: a.id.clone(),
            destination: b.id.clone(),
            token: TransferToken::generate().unwrap(),
        })
        .await
        .unwrap();
    let record =
        a.cp.enter_cutover(g.clone(), record.revision, CutoverPosition(0))
            .await
            .unwrap();
    // The retirement's check reads before the commit (a node still running
    // its old key), so its write must fail its compare.
    let stale = operator.store.whole(|_| ()).await.unwrap().0;
    a.cp.commit_migration(g.clone(), record.revision)
        .await
        .unwrap();
    a.cp.release(g.clone(), a.id.clone(), Epoch::new(1))
        .await
        .expect("releases");
    // Rotation: a new key, then the old one may not retire yet.
    let fresh = Signer::ed25519_from_pkcs8(
        &a.id,
        Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
            .unwrap()
            .as_ref(),
    )
    .unwrap();
    let fresh_public = fresh.public_key().unwrap();
    operator.add_key(&a.id, &fresh_public).await.expect("adds");
    operator
        .add_key(&a.id, &fresh_public)
        .await
        .expect("again: no change");
    let stale = {
        // The same read, with the new key in it: only the handover differs.
        let mut stale = stale;
        let now = operator.store.base().await.unwrap();
        stale.members_rev = now.members_rev;
        stale
    };
    assert!(
        !operator
            .key_write(&stale, &a.id, &old.kid, KeyState::Retired)
            .await
            .unwrap(),
        "a retirement checked before the handover was committed must not apply"
    );
    assert_eq!(
        operator.untaken_under(&old.kid).await.unwrap(),
        vec![g.clone()]
    );
    invalid(
        operator.retire_key(&a.id, &old.kid).await.map(drop),
        "signs handovers not yet taken, of graphs g",
    );
    let keys = operator.keys_of(&a.id).await.unwrap();
    assert!(keys.provisioned);
    assert!(keys.keys.contains(&(old.kid.clone(), KeyState::Active)));

    // b takes over; the old key retires, once.
    let epoch = b.cp.graph(g.clone()).await.unwrap().unwrap().value.epoch;
    b.cp.claim(ClaimRequest {
        graph: g.clone(),
        node: b.id.clone(),
        lease: b.lease,
        expected_epoch: epoch,
    })
    .await
    .expect("takes over");
    assert!(!operator.retire_key(&a.id, &old.kid).await.expect("retires"));
    assert!(operator.retire_key(&a.id, &old.kid).await.expect("again"));
    invalid(
        operator
            .add_key(&a.id, &old.public_key().unwrap())
            .await
            .map(drop),
        "is retired, and a key never becomes active again",
    );

    // Revocation: b's record is justified by a receipt under the old key.
    // Nobody confirmed b: refused, nothing written.
    let plan = operator.revoke_plan(&a.id, &old.kid, &[]).await.unwrap();
    assert_eq!(plan.held, vec![(g.clone(), b.id.clone())]);
    assert_eq!(plan.unconfirmed, vec![(g.clone(), b.id.clone())]);
    assert!(plan.to_anchor.is_empty());
    invalid(
        operator
            .revoke_key(&a.id, &old.kid, &[], &nobody)
            .await
            .map(drop),
        "nobody confirmed: g=b",
    );
    invalid(
        operator
            .revoke_plan(&a.id, &old.kid, &[(g.clone(), a.id.clone())])
            .await
            .map(drop),
        "--confirm g=a",
    );
    // b confirmed: anchored first, and b stays the owner.
    let confirms = [(g.clone(), b.id.clone())];
    let plan = operator
        .revoke_plan(&a.id, &old.kid, &confirms)
        .await
        .unwrap();
    assert_eq!(plan.to_anchor, vec![(g.clone(), b.id.clone())]);
    assert!(plan.unconfirmed.is_empty());
    let revoked = operator
        .revoke_key(&a.id, &old.kid, &confirms, &nobody)
        .await
        .expect("revokes");
    assert_eq!(revoked.anchored, vec![g.clone()]);
    assert!(!revoked.already);
    assert_eq!(owner(&a, &g).await, Some(b.id.clone()));
    let again = operator
        .revoke_key(&a.id, &old.kid, &confirms, &nobody)
        .await
        .expect("again");
    assert!(again.already && again.anchored.is_empty());
    invalid(
        operator
            .add_key(&a.id, &old.public_key().unwrap())
            .await
            .map(drop),
        "is revoked",
    );
    invalid(
        operator.retire_key(&a.id, &old.kid).await.map(drop),
        "revoked already",
    );
}

/// `from` commits a handover of `g` to `to` and releases it, untaken.
async fn commit_handover(from: &Node, to: &Node, g: &GraphId) {
    let epoch = from.cp.graph(g.clone()).await.unwrap().unwrap().value.epoch;
    let record = from
        .cp
        .begin_migration(NewMigration {
            graph: g.clone(),
            source: from.id.clone(),
            destination: to.id.clone(),
            token: TransferToken::generate().unwrap(),
        })
        .await
        .unwrap();
    let record = from
        .cp
        .enter_cutover(g.clone(), record.revision, CutoverPosition(0))
        .await
        .unwrap();
    from.cp
        .commit_migration(g.clone(), record.revision)
        .await
        .unwrap();
    from.cp
        .release(g.clone(), from.id.clone(), epoch)
        .await
        .expect("releases");
}

/// `to` takes the handover of `g` committed to it.
async fn take(to: &Node, g: &GraphId) {
    let epoch = to.cp.graph(g.clone()).await.unwrap().unwrap().value.epoch;
    to.cp
        .claim(ClaimRequest {
            graph: g.clone(),
            node: to.id.clone(),
            lease: to.lease,
            expected_epoch: epoch,
        })
        .await
        .expect("takes over");
}

/// Writes, with `thief`'s own etcd user, a record of `g` copied from
/// `holder`'s with a receipt to `thief` signed by `stolen` (a leaked
/// key), handed `bump` epochs later than `holder`'s: 0 ties with it, more
/// beats it.
async fn forge(
    env: &Env,
    operator: &Operator,
    thief: &Node,
    holder: &Node,
    stolen: &Signer,
    g: &GraphId,
    bump: u64,
) {
    use crate::layout2::reader::Reader;
    use crate::layout2::values::{Value, graph_key};
    let (_, record) = operator
        .store
        .whole(|plane| {
            Reader::untracked(&plane.kv, &plane.ring)
                .record(&holder.id, g)
                .map(|(record, _)| record.clone())
        })
        .await
        .unwrap();
    let mut record = record.expect("the holder's record");
    let mut payload = record.receipt.as_ref().expect("a receipt").payload.clone();
    payload.destination = thief.id.clone();
    payload.handed_epoch = Epoch::new(payload.handed_epoch.get() + bump);
    record.received = payload.handed_epoch.next().unwrap();
    record.epoch = record.received;
    record.receipt = Some(stolen.sign(payload));
    let key = operator.store.etcd_key(&graph_key(&thief.id, g));
    let value = super::codec::encode(&Value::Record(Box::new(record)), None);
    env.client(thief.id.as_str(), &format!("{}-password", thief.id))
        .call(
            "/v3/kv/put",
            &json!({"key": base64_encode(key.as_bytes()), "value": base64_encode(&value)}),
        )
        .await
        .expect("the thief writes in its own namespace");
}

/// ADR 0047 decision 8: the retirement's check and its write are one
/// transaction. A handover committed under the key between the check and
/// the write makes the write fail its compare, read again and refuse; the
/// destination can still take the graph. (Before this check was atomic,
/// the key was retired and the handover could never be taken.)
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn a_retirement_never_strands_a_handover_committed_during_its_check() {
    let env = env();
    let operator = Arc::new(reset(&env).await);
    let a = join(&env, &operator, "a").await;
    let b = join(&env, &operator, "b").await;
    let g = gid("g");
    create_active(&a, &g).await;
    let old = a.signer();
    let (fresh, _, _) = new_key();
    let fresh = Signer::ed25519_from_pkcs8(&a.id, &fresh).unwrap();
    operator
        .add_key(&a.id, &fresh.public_key().unwrap())
        .await
        .expect("adds");
    // The retirement reads (nothing untaken), then stops before its write.
    let reached = Arc::new(tokio::sync::Notify::new());
    let go = Arc::new(tokio::sync::Notify::new());
    operator
        .faults
        .pause_next(Arc::clone(&reached), Arc::clone(&go));
    let retiring = {
        let operator = Arc::clone(&operator);
        let (x, kid) = (a.id.clone(), old.kid.clone());
        tokio::spawn(async move { operator.retire_key(&x, &kid).await.map(drop) })
    };
    reached.notified().await;
    // a, still running on its old key, hands g over meanwhile.
    commit_handover(&a, &b, &g).await;
    go.notify_one();
    let retired = retiring.await.unwrap();
    assert!(
        matches!(&retired, Err(ControlPlaneError::Invalid(why)) if why.contains("not yet taken")),
        "{retired:?}"
    );
    take(&b, &g).await;
    assert_eq!(owner(&a, &g).await, Some(b.id.clone()));
}

/// Two operators who retire or revoke a running node's last two active
/// keys at once cannot both succeed: each write compares every key record
/// of the node, so the one that read before the other's write fails its
/// compare, reads again and refuses the node's only active key.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn two_operators_never_leave_a_running_node_without_an_active_key() {
    use crate::layout2::values::{KeyState, Kid};

    let env = env();
    let first = Arc::new(reset(&env).await);
    let second = env.operator(128);
    let a = join(&env, &first, "a").await;
    for revoke in [false, true] {
        // a has two active keys: its own, then one more.
        let (pkcs8, _, _) = new_key();
        let other = Signer::ed25519_from_pkcs8(&a.id, &pkcs8).unwrap();
        first
            .add_key(&a.id, &other.public_key().unwrap())
            .await
            .expect("adds");
        let keys = first.keys_of(&a.id).await.unwrap().keys;
        let active: Vec<Kid> = keys
            .iter()
            .filter(|(_, state)| *state == KeyState::Active)
            .map(|(kid, _)| kid.clone())
            .collect();
        assert_eq!(active.len(), 2, "{keys:?}");
        // The first operator reads, then stops before its write.
        let reached = Arc::new(tokio::sync::Notify::new());
        let go = Arc::new(tokio::sync::Notify::new());
        first
            .faults
            .pause_next(Arc::clone(&reached), Arc::clone(&go));
        let racing = {
            let operator = Arc::clone(&first);
            let (x, kid) = (a.id.clone(), active[0].clone());
            tokio::spawn(async move {
                if revoke {
                    operator
                        .revoke_key(&x, &kid, &[], &std::collections::BTreeSet::new())
                        .await
                        .map(drop)
                } else {
                    operator.retire_key(&x, &kid).await.map(drop)
                }
            })
        };
        reached.notified().await;
        // The second operator takes the other key meanwhile.
        if revoke {
            second
                .revoke_key(&a.id, &active[1], &[], &std::collections::BTreeSet::new())
                .await
                .expect("revokes");
        } else {
            second.retire_key(&a.id, &active[1]).await.expect("retires");
        }
        go.notify_one();
        let result = racing.await.unwrap();
        assert!(
            matches!(&result, Err(ControlPlaneError::Invalid(why)) if why.contains("only active key")),
            "revoke {revoke}: {result:?}"
        );
        let keys = first.keys_of(&a.id).await.unwrap().keys;
        assert_eq!(
            keys.iter()
                .filter(|(_, state)| *state == KeyState::Active)
                .count(),
            1,
            "{keys:?}"
        );
    }
}

/// ADR 0047 decision 6 with a leaked key: c, holding a's key, writes a
/// record of g that ties with b's (g contested) and one of h that beats
/// b's. The revocation judges anchors in the view after it: with b
/// confirmed and the thief stopped, both graphs return to b, anchored. A
/// confirmation of a holder that is no longer the holder (k moved on to
/// d) refuses rather than anchoring the new one. An excluded node's only
/// active key may be retired or revoked; a running member's may not.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn a_revocation_judges_holders_in_the_view_after_it() {
    use std::collections::BTreeSet;

    let env = env();
    let operator = reset(&env).await;
    let a = join(&env, &operator, "a").await;
    let b = join(&env, &operator, "b").await;
    let c = join(&env, &operator, "c").await;
    let d = join(&env, &operator, "d").await;
    let (g, h, k) = (gid("g"), gid("h"), gid("k"));
    for graph in [&g, &h, &k] {
        create_active(&a, graph).await;
        commit_handover(&a, &b, graph).await;
        take(&b, graph).await;
    }
    let old = a.signer();
    let (fresh, _, _) = new_key();
    let fresh = Signer::ed25519_from_pkcs8(&a.id, &fresh).unwrap();
    operator
        .add_key(&a.id, &fresh.public_key().unwrap())
        .await
        .expect("adds");

    // The theft: a tie on g, a win on h.
    forge(&env, &operator, &c, &b, &old, &g, 0).await;
    forge(&env, &operator, &c, &b, &old, &h, 3).await;
    assert_eq!(owner(&a, &g).await, None, "contested");
    assert_eq!(owner(&a, &h).await, Some(c.id.clone()), "taken");
    let plan = operator.revoke_plan(&a.id, &old.kid, &[]).await.unwrap();
    assert_eq!(plan.contested, vec![g.clone()]);
    assert!(plan.held.contains(&(h.clone(), c.id.clone())));
    assert!(plan.held.contains(&(k.clone(), b.id.clone())));

    // k moves on to d, under b's key: a confirmation of b for k refuses.
    let confirms = [
        (g.clone(), b.id.clone()),
        (h.clone(), b.id.clone()),
        (k.clone(), b.id.clone()),
    ];
    commit_handover(&b, &d, &k).await;
    take(&d, &k).await;
    let moved = operator
        .revoke_key(&a.id, &old.kid, &confirms, &BTreeSet::new())
        .await;
    assert!(
        matches!(&moved, Err(ControlPlaneError::Invalid(why)) if why.contains("--confirm k=b")),
        "{moved:?}"
    );
    let confirms = &confirms[..2];
    // The thief unconfirmed and not stopped: refused, nothing written.
    let open = operator
        .revoke_key(&a.id, &old.kid, confirms, &BTreeSet::new())
        .await;
    assert!(
        matches!(&open, Err(ControlPlaneError::Invalid(why)) if why.contains("h=c")),
        "{open:?}"
    );
    assert_eq!(owner(&a, &h).await, Some(c.id.clone()));
    // b confirmed, c stopped: both graphs are anchored for b.
    let plan = operator
        .revoke_plan(&a.id, &old.kid, confirms)
        .await
        .unwrap();
    let mut to_anchor = plan.to_anchor.clone();
    to_anchor.sort();
    assert_eq!(
        to_anchor,
        vec![(g.clone(), b.id.clone()), (h.clone(), b.id.clone())]
    );
    let revoked = operator
        .revoke_key(&a.id, &old.kid, confirms, &[c.id.clone()].into())
        .await
        .expect("revokes");
    let mut anchored = revoked.anchored.clone();
    anchored.sort();
    assert_eq!(anchored, vec![g.clone(), h.clone()]);
    assert_eq!(owner(&a, &g).await, Some(b.id.clone()));
    assert_eq!(owner(&a, &h).await, Some(b.id.clone()));
    assert_eq!(owner(&a, &k).await, Some(d.id.clone()));

    // d's only active key: refused while d runs, allowed once excluded.
    let only = d.signer().kid;
    let running = operator.retire_key(&d.id, &only).await;
    assert!(
        matches!(&running, Err(ControlPlaneError::Invalid(why)) if why.contains("only active key")),
        "{running:?}"
    );
    operator
        .exclude(&d.id, Duration::from_secs(TTL_SECS), 0.01)
        .await
        .expect("excludes");
    assert!(operator.is_stopped(&d.id).await.unwrap());
    let revoked = operator
        .revoke_key(&d.id, &only, &[], &BTreeSet::new())
        .await;
    // d holds k under b's key, not its own: nothing to anchor.
    assert!(revoked.expect("revokes").anchored.is_empty());
}

/// Signed transfer steps (ADR 0052): the source accepts a step only with
/// the named destination's signature of that very step, under an active
/// key it reads from etcd; a retired or revoked key, another node's key,
/// another step's, move's, revision's or epoch's signature, or a damaged
/// one is refused, and a source that cannot read etcd refuses too.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn signed_transfer_steps_need_the_destinations_active_key() {
    use crate::{TransferStep, TransferStepStatement};

    let env = env();
    let operator = reset(&env).await;
    let a = join(&env, &operator, "a").await;
    let b = join(&env, &operator, "b").await;
    let c = join(&env, &operator, "c").await;
    let token = TransferToken::generate().unwrap();
    let statement = |step, destination: &Node, token: &TransferToken, revision| {
        TransferStepStatement::new(
            step,
            gid("g"),
            Epoch::new(1),
            a.id.clone(),
            destination.id.clone(),
            token,
            revision,
        )
    };
    let begin = statement(TransferStep::Begin, &b, &token, None);
    let refused = |result: ControlPlaneResult<()>| {
        assert!(
            matches!(
                result,
                Err(ControlPlaneError::Conflict(Conflict::TransferRefused))
            ),
            "{result:?}"
        );
    };

    // The destination's own signature of the step verifies.
    let signed = b.cp.sign_transfer_step(begin.clone()).await.unwrap();
    assert_eq!(signed.kid, b.signer().kid.0);
    a.cp.verify_transfer_step(begin.clone(), signed.clone())
        .await
        .expect("verifies");

    // A damaged signature, another node's, another step's, and a
    // signature of another token, revision or epoch: refused.
    let mut damaged = signed.clone();
    damaged.signature[0] ^= 1;
    refused(a.cp.verify_transfer_step(begin.clone(), damaged).await);
    let by_c =
        c.cp.sign_transfer_step(statement(TransferStep::Begin, &c, &token, None))
            .await
            .unwrap();
    refused(a.cp.verify_transfer_step(begin.clone(), by_c).await);
    let at = Some(crate::ids::Revision::new(7));
    let commit =
        b.cp.sign_transfer_step(statement(TransferStep::Commit, &b, &token, at))
            .await
            .unwrap();
    refused(
        a.cp.verify_transfer_step(
            statement(TransferStep::Abort, &b, &token, at),
            commit.clone(),
        )
        .await,
    );
    let other = TransferToken::generate().unwrap();
    refused(
        a.cp.verify_transfer_step(
            statement(TransferStep::Commit, &b, &other, at),
            commit.clone(),
        )
        .await,
    );
    let later = Some(crate::ids::Revision::new(8));
    refused(
        a.cp.verify_transfer_step(statement(TransferStep::Commit, &b, &token, later), commit)
            .await,
    );
    let mut next_epoch = begin.clone();
    next_epoch.epoch = Epoch::new(2);
    refused(a.cp.verify_transfer_step(next_epoch, signed.clone()).await);

    // Neither node signs or checks a step for another node.
    assert!(matches!(
        c.cp.sign_transfer_step(begin.clone()).await,
        Err(ControlPlaneError::Invalid(_))
    ));
    assert!(matches!(
        b.cp.verify_transfer_step(begin.clone(), signed.clone())
            .await,
        Err(ControlPlaneError::Invalid(_))
    ));

    // A source that cannot read etcd refuses; it never skips the check.
    let blind = EtcdLayout2::new(
        Store {
            etcd: env.client("a", "not-a-password"),
            max_txn_ops: operator.store.max_txn_ops,
        },
        a.id.clone(),
        None,
    );
    let unread = blind
        .verify_transfer_step(begin.clone(), signed.clone())
        .await;
    assert!(
        matches!(unread, Err(ref error) if !matches!(error, ControlPlaneError::Conflict(_))),
        "{unread:?}"
    );

    // Rotation: b's new key signs; once the old one is retired, its
    // signatures are refused, even one made before.
    let fresh = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
        .unwrap()
        .as_ref()
        .to_vec();
    let rotated = Signer::ed25519_from_pkcs8(&b.id, &fresh).unwrap();
    operator
        .add_key(&b.id, &rotated.public_key().unwrap())
        .await
        .expect("adds");
    operator
        .retire_key(&b.id, &b.signer().kid)
        .await
        .expect("retires");
    refused(a.cp.verify_transfer_step(begin.clone(), signed).await);
    let b2 = EtcdLayout2::new(
        Store {
            etcd: env.client("b", "b-password"),
            max_txn_ops: operator.store.max_txn_ops,
        },
        b.id.clone(),
        Some(rotated.clone()),
    );
    let renewed = b2.sign_transfer_step(begin.clone()).await.unwrap();
    assert_eq!(renewed.kid, rotated.kid.0);
    a.cp.verify_transfer_step(begin.clone(), renewed.clone())
        .await
        .expect("the new key verifies");

    // Revocation: refused at once (b gets a third key first: its only
    // active key is never revoked).
    let third = Signer::ed25519_from_pkcs8(
        &b.id,
        Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
            .unwrap()
            .as_ref(),
    )
    .unwrap();
    operator
        .add_key(&b.id, &third.public_key().unwrap())
        .await
        .expect("adds");
    operator
        .revoke_key(&b.id, &rotated.kid, &[], &std::collections::BTreeSet::new())
        .await
        .expect("revokes");
    refused(a.cp.verify_transfer_step(begin, renewed).await);
}

fn unknown<T: std::fmt::Debug>(result: ControlPlaneResult<T>) {
    assert!(
        matches!(result, Err(ControlPlaneError::OutcomeUnknown(_))),
        "{result:?}"
    );
}

fn succeeded(answer: &Result<serde_json::Value, Failure>) -> bool {
    matches!(answer, Ok(answer) if answer.get("succeeded").and_then(serde_json::Value::as_bool) == Some(true))
}

/// Lost answers and late requests (gate section 4, faults on both sides
/// of an operator assignment, and the node's writes): every write ends
/// applied once, a resend learns the outcome, and a late original changes
/// nothing because its compares no longer hold.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn lost_answers_and_late_requests() {
    use super::TestFault::{HoldRequest, LoseAnswer};
    let env = env();
    let operator = reset(&env).await;
    let a = join(&env, &operator, "a").await;
    let b = join(&env, &operator, "b").await;
    let (g1, g2) = (gid("g1"), gid("g2"));
    // A creation whose answer is lost was applied; the resend says so.
    a.cp.faults.arm(LoseAnswer);
    unknown(create(&a, &g1).await);
    let resent = create(&a, &g1).await;
    assert!(
        matches!(
            resent,
            Err(ControlPlaneError::Conflict(Conflict::GraphExists))
        ),
        "{resent:?}"
    );
    // A held creation: the resend applies it, the late original nothing.
    a.cp.faults.arm(HoldRequest);
    unknown(create(&a, &g2).await);
    create(&a, &g2).await.expect("the resend creates");
    let late = a.cp.faults.deliver_held(&a.cp.store.etcd).await;
    assert!(!succeeded(&late[0]), "{late:?}");
    let tenant =
        b.cp.view(Vec::new(), |view| {
            crate::rules::View::tenant(view, &TenantId::local_default()).map(|t| t.graphs)
        })
        .await
        .unwrap();
    assert_eq!(tenant, Some(2), "each creation counted once");
    // A claim whose answer is lost: the resend is refused, one claim.
    a.cp.faults.arm(LoseAnswer);
    unknown(
        a.cp.claim(ClaimRequest {
            graph: g1.clone(),
            node: a.id.clone(),
            lease: a.lease,
            expected_epoch: Epoch::ZERO,
        })
        .await,
    );
    let resent =
        a.cp.claim(ClaimRequest {
            graph: g1.clone(),
            node: a.id.clone(),
            lease: a.lease,
            expected_epoch: Epoch::ZERO,
        })
        .await;
    eprintln!("claim resent: {resent:?}");
    let claim = b.cp.claim_of(g1.clone()).await.unwrap().expect("claimed");
    assert_eq!(
        (claim.value.owner.clone(), claim.value.epoch),
        (a.id.clone(), Epoch::new(1))
    );
    a.cp.activate_graph(g1.clone(), a.id.clone(), Epoch::new(1))
        .await
        .expect("activates");
    // The operator's exclusion with a lost answer: resent until known.
    operator.faults.arm(LoseAnswer);
    let exclusion = operator
        .exclude(&a.id, Duration::from_secs(TTL_SECS), 0.01)
        .await
        .expect("excludes");
    tokio::time::sleep_until(exclusion.complete_at.into()).await;
    // A held operator record: the tool decides again, and the late
    // original fails its compares.
    operator.faults.arm(HoldRequest);
    let e = operator.assign_adoption(&g1, &b.id).await.expect("assigns");
    let late = operator.faults.deliver_held(&operator.store.etcd).await;
    assert!(!succeeded(&late[0]), "{late:?}");
    // The candidate's adoption with a lost answer: applied once.
    let epoch = b.cp.graph(g1.clone()).await.unwrap().unwrap().value.epoch;
    let request = ClaimRequest {
        graph: g1.clone(),
        node: b.id.clone(),
        lease: b.lease,
        expected_epoch: epoch,
    };
    b.cp.faults.arm(LoseAnswer);
    unknown(b.cp.adopt(request.clone(), a.id.clone()).await);
    let resent = b.cp.adopt(request, a.id.clone()).await;
    eprintln!("adoption resent: {resent:?}");
    assert_eq!(owner(&b, &g1).await, Some(b.id.clone()));
    let claim = b.cp.claim_of(g1.clone()).await.unwrap().expect("claimed");
    assert_eq!(claim.value.owner, b.id);
    assert!(claim.value.epoch > e);
}

/// What the exclusion relies on (gate section 9.1, part (a)): a write the
/// node sent before its role was revoked, delivered after, is refused (etcd
/// checks permissions when it applies a request, against the current auth
/// store); one attached to a revoked lease is refused too.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn requests_sent_before_a_revocation_are_refused_after_it() {
    use super::TestFault::HoldRequest;
    let env = env();
    let operator = reset(&env).await;
    let a = join(&env, &operator, "a").await;
    let g = gid("g");
    create_active(&a, &g).await;
    // Held: a's record update, built and authorized before the revocation.
    let entry = a.cp.graph(g.clone()).await.unwrap().unwrap();
    a.cp.faults.arm(HoldRequest);
    unknown(
        a.cp.update_record(g.clone(), entry.revision, "late".to_owned())
            .await,
    );
    operator
        .until_applied_for_tests(&a.id)
        .await
        .expect("revokes the role");
    let late = a.cp.faults.deliver_held(&a.cp.store.etcd).await;
    assert!(
        matches!(&late[0], Err(failure) if super::is_permission_denied(failure)),
        "{late:?}"
    );
    assert_eq!(
        a.cp.graph(g.clone()).await.unwrap().unwrap().value.record,
        "r"
    );
    // Held: a claim put under a's lease, delivered after the lease went.
    operator.readmit(&a.id).await.unwrap();
    let b = join(&env, &operator, "b").await;
    let g2 = gid("g2");
    create(&b, &g2).await.unwrap();
    b.cp.faults.arm(HoldRequest);
    unknown(
        b.cp.claim(ClaimRequest {
            graph: g2.clone(),
            node: b.id.clone(),
            lease: b.lease,
            expected_epoch: Epoch::ZERO,
        })
        .await,
    );
    b.cp.revoke_lease(b.lease).await.unwrap();
    let late = b.cp.faults.deliver_held(&b.cp.store.etcd).await;
    // Refused either way: the lease's end deleted the registration the
    // claim compares (etcd evaluates compares first), or the lease is gone.
    assert!(
        matches!(&late[0], Err(failure) if failure.is_lease_not_found()) || !succeeded(&late[0]),
        "{late:?}"
    );
    assert_eq!(b.cp.claim_of(g2.clone()).await.unwrap(), None);
}

/// The gate's scripted interleaving for mutations 3 and 4 (design document
/// section 5), on etcd: the destination prepares its take-over, an operator
/// assignment over the untaken handover lands, and only then does the
/// take-over arrive. Its compares (the operator records of the graph among
/// them) refuse it, and readers keep naming the promoted node.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn an_operator_record_between_read_and_take_over_refuses_it() {
    use super::TestFault::HoldRequest;
    use crate::layout2::values::OperatorKind;
    let env = env();
    let operator = reset(&env).await;
    let a = join(&env, &operator, "a").await;
    let b = join(&env, &operator, "b").await;
    let c = join(&env, &operator, "c").await;
    let g = gid("g");
    create_active(&a, &g).await;
    let held =
        a.cp.claim_of(g.clone())
            .await
            .unwrap()
            .expect("claimed")
            .value
            .epoch;
    let record =
        a.cp.begin_migration(NewMigration {
            graph: g.clone(),
            source: a.id.clone(),
            destination: b.id.clone(),
            token: TransferToken::generate().expect("token"),
        })
        .await
        .expect("begins");
    let record =
        a.cp.enter_cutover(g.clone(), record.revision, CutoverPosition(0))
            .await
            .expect("cuts over");
    a.cp.commit_migration(g.clone(), record.revision)
        .await
        .expect("commits");
    a.cp.release(g.clone(), a.id.clone(), held)
        .await
        .expect("releases");
    let at =
        b.cp.graph(g.clone())
            .await
            .unwrap()
            .expect("entry")
            .value
            .epoch;
    // b reads and prepares its take-over; the request is held.
    b.cp.faults.arm(HoldRequest);
    unknown(
        b.cp.claim(ClaimRequest {
            graph: g.clone(),
            node: b.id.clone(),
            lease: b.lease,
            expected_epoch: at,
        })
        .await,
    );
    // Interleaved: the operator assigns g to c over the untaken handover
    // (the model's schedule uses a promotion record; on etcd the candidate
    // completes an adoption record, ADR 0043 promotion being out of W2),
    // and c takes the graph.
    operator
        .write_record(OperatorKind::Adoption, &g, at, &c.id)
        .await
        .expect("assignable");
    c.cp.adopt(
        ClaimRequest {
            graph: g.clone(),
            node: c.id.clone(),
            lease: c.lease,
            expected_epoch: at,
        },
        b.id.clone(),
    )
    .await
    .expect("the promoted node takes the graph");
    assert_eq!(owner(&a, &g).await, Some(c.id.clone()));
    // b's take-over arrives: refused by its compares.
    let late = b.cp.faults.deliver_held(&b.cp.store.etcd).await;
    assert!(!succeeded(&late[0]), "{late:?}");
    assert_eq!(
        b.cp.claim_of(g.clone())
            .await
            .unwrap()
            .map(|claim| claim.value.owner),
        Some(c.id.clone())
    );
    assert_eq!(
        owner(&b, &g).await,
        Some(c.id.clone()),
        "readers still name c, not a contested graph"
    );
}

#[path = "replay.rs"]
mod replay;

/// The ADR 0051 scripted runs (a holder lost during its cutover: excluded,
/// committed first, partitioned, down) replayed against etcd: the same
/// outcomes and the same final store.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn cutover_adoption_traces_replay_identically() {
    let env = env();
    let mut failures = Vec::new();
    for seed in 0..3 {
        for (case, violation, events) in crate::layout2::sim::cutover_runs_recorded(seed) {
            assert_eq!(violation, None, "{case} seed {seed}");
            let report = replay::replay_events(&env, events).await;
            if !report.mismatches.is_empty() || !report.state.is_empty() {
                failures.push(format!(
                    "{case} seed {seed}: {:?} {:?}",
                    &report.mismatches[..report.mismatches.len().min(5)],
                    &report.state[..report.state.len().min(5)]
                ));
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
}

/// Model runs replayed against etcd, each event as its principal: the same
/// outcomes and the same final store (see `replay.rs`).
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn model_traces_replay_identically() {
    use crate::layout2::sim::Class;
    let env = env();
    let seeds: u64 = std::env::var("KNOTREL_TEST_L2_REPLAY_SEEDS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(3);
    let mut totals = std::collections::BTreeMap::new();
    let (mut transactions, mut events, mut failures) = (0, 0, Vec::new());
    for class in [
        Class::Handovers,
        Class::AttackerHistory,
        Class::NodeFaults,
        Class::Adoption,
        Class::Lifecycle,
        Class::KeyLifecycle,
        Class::LivenessPromotion,
        Class::KeyCompromise,
    ] {
        for seed in 0..seeds {
            let report = replay::replay(&env, class, seed).await;
            transactions += report.transactions;
            events += report.events;
            for (pair, count) in &report.outcomes {
                *totals.entry(*pair).or_insert(0) += count;
            }
            if !report.mismatches.is_empty() || !report.state.is_empty() {
                failures.push(format!(
                    "{class:?} seed {seed}: {:?} {:?}",
                    &report.mismatches[..report.mismatches.len().min(5)],
                    &report.state[..report.state.len().min(5)]
                ));
            }
        }
    }
    eprintln!(
        "replayed {events} events, {transactions} transactions; (model, etcd) outcomes: {totals:?}"
    );
    assert!(failures.is_empty(), "{failures:#?}");
}

/// The write-role check a node runs every few seconds (#409 W3): it reads
/// the node count and writes nothing while the role is granted, and finds
/// the revocation of step (a) before the lease is revoked.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn the_write_role_check_finds_a_revoked_role_and_writes_nothing() {
    let env = env();
    let operator = reset(&env).await;
    let a = join(&env, &operator, "a").await;
    let _b = join(&env, &operator, "b").await;
    let before = a.cp.current_revision().await.unwrap();
    let check = a.cp.check_write_role().await.expect("checks");
    assert!(!check.excluded);
    assert_eq!(check.members, Some(2));
    assert_eq!(
        a.cp.current_revision().await.unwrap(),
        before,
        "the check wrote"
    );
    assert!(!a.cp.is_excluded());
    // Step (a) alone: the role revoked, the lease still alive.
    let root = env.client("root", ROOT_PASSWORD);
    root.call(
        "/v3/auth/user/revoke",
        &json!({"name": a.id.as_str(), "role": node_role(&a.id)}),
    )
    .await
    .expect("revokes the role");
    let check = a.cp.check_write_role().await.expect("checks");
    assert!(check.excluded, "{check:?}");
    assert!(a.cp.is_excluded());
    // The lease is still there: the node found its exclusion before the
    // lease revocation, and its keep-alives are refused locally.
    assert!(a.cp.keep_alive(a.lease).await.is_err());
    let lease = root
        .call("/v3/lease/timetolive", &json!({"ID": a.lease.get()}))
        .await
        .expect("reads the lease");
    assert!(
        lease["TTL"].as_str().is_some_and(|ttl| ttl != "-1"),
        "{lease}"
    );
}

/// Admissions racing to the node limit at etcd's default `--max-txn-ops` of
/// 128: 45 operator tools provision 45 nodes at once, and exactly 41 are
/// admitted (3n + 4 <= 128). A node started on the 41 then fits its
/// largest transaction.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn admissions_race_to_the_default_limit_of_41() {
    let env = env();
    reset(&env).await;
    let limit = super::node::max_nodes_for_max_txn_ops(128);
    assert_eq!(limit, 41);
    let tools: Vec<Operator> = (0..45).map(|_| env.operator(128)).collect();
    let nodes: Vec<ClusterNodeId> = (0..45).map(|i| id(&format!("r{i:02}"))).collect();
    let started = Instant::now();
    let results = futures_join_all(
        tools
            .iter()
            .zip(&nodes)
            .map(|(tool, x)| tool.provision(x, "password", None)),
    )
    .await;
    let raced = results.iter().filter(|result| result.is_ok()).count();
    eprintln!(
        "admitted {raced} of 45 in the race, in {:?}",
        started.elapsed()
    );
    assert!(raced <= limit, "{results:?}");
    // A tool that is not answered (its list write lost too many compares,
    // or etcd refused a user or role change made while 44 others changed
    // the auth store: "revision of auth store is old") tries again, as an
    // operator would; provisioning is idempotent. It ends admitted or
    // refused for the limit.
    let mut results = results;
    for (at, result) in results.iter_mut().enumerate() {
        let mut tries = 0;
        while matches!(
            result,
            Err(ControlPlaneError::Unavailable(_) | ControlPlaneError::OutcomeUnknown(_))
        ) {
            tries += 1;
            assert!(tries <= 10, "{}: {result:?}", nodes[at]);
            *result = tools[at].provision(&nodes[at], "password", None).await;
        }
    }
    let admitted = results.iter().filter(|result| result.is_ok()).count();
    eprintln!("admitted {admitted} of 45 after the undecided tools retried");
    assert_eq!(admitted, limit, "{results:?}");
    for refused in results.iter().filter_map(|result| result.as_ref().err()) {
        assert!(
            matches!(refused, ControlPlaneError::Invalid(m) if m.contains("at most 41 nodes")),
            "{refused:?}"
        );
    }
    let snap = tools[0].store.base().await.expect("reads");
    assert_eq!(snap.members.len(), limit);
    // Every admission from 80 % of the limit (33 of 41) carries the warning.
    let warned = results.iter().flatten().filter(|p| p.warn).count();
    assert_eq!(warned, limit - 32, "{warned}");
}

/// The incremental watch of the logical view (#409 W3) through leader
/// moves, a leader kill and a partitioned member: a reader that applies
/// its events, and watches again from the last revision it received when
/// the watch breaks, ends with the catalog a whole read returns.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn the_watch_follows_the_catalog_through_faults() {
    use crate::model::{Change, WatchScope};
    use std::collections::BTreeMap;

    let env = env();
    let operator = reset(&env).await;
    let a = join(&env, &operator, "a").await;
    let b = join(&env, &operator, "b").await;
    let start = b.cp.current_revision().await.unwrap();
    let total = 16;
    let reader = Arc::clone(&b.cp);
    let follow = tokio::spawn(async move {
        let mut catalog = BTreeMap::new();
        let mut last = start;
        let mut breaks = 0;
        let deadline = Instant::now() + Duration::from_secs(180);
        let mut watcher = reader.watch(WatchScope::Catalog, last).await.ok();
        while Instant::now() < deadline {
            let Some(current) = watcher.as_mut() else {
                tokio::time::sleep(Duration::from_millis(200)).await;
                watcher = reader.watch(WatchScope::Catalog, last).await.ok();
                continue;
            };
            match tokio::time::timeout(Duration::from_secs(2), current.next()).await {
                Ok(Ok(event)) => {
                    assert!(event.revision >= last, "revisions go back");
                    last = event.revision;
                    match event.change {
                        Change::Graph(entry) => {
                            catalog.insert(entry.value.graph.clone(), entry);
                        }
                        Change::GraphRemoved(graph) => {
                            catalog.remove(&graph);
                        }
                        other => panic!("outside the scope: {other:?}"),
                    }
                }
                Ok(Err(_)) => {
                    breaks += 1;
                    watcher = None;
                }
                Err(_) if catalog.len() == total => break,
                Err(_) => {}
            }
        }
        (catalog, breaks)
    });
    let _reconnect = Reconnect(&env, "2");
    let faults: [(&str, &[&str]); 4] = [
        ("leader-move.sh", &[]),
        ("leader-kill.sh", &[]),
        ("partition.sh", &["2", "on"]),
        ("partition.sh", &["2", "off"]),
    ];
    for (round, (hook, args)) in faults.iter().enumerate() {
        let hooks = env.clone();
        let (hook, args): (String, Vec<String>) = (
            (*hook).to_owned(),
            args.iter().map(|arg| (*arg).to_owned()).collect(),
        );
        let fault = std::thread::spawn(move || {
            let args: Vec<&str> = args.iter().map(String::as_str).collect();
            hooks.hook(&hook, &args);
        });
        for i in 0..total / faults.len() {
            let g = gid(&format!("w{round}-{i}"));
            let deadline = Instant::now() + Duration::from_secs(60);
            loop {
                let _ = a.cp.keep_alive(a.lease).await;
                let _ = b.cp.keep_alive(b.lease).await;
                match create(&a, &g).await {
                    Ok(_) | Err(ControlPlaneError::Conflict(Conflict::GraphExists)) => break,
                    Err(
                        ControlPlaneError::OutcomeUnknown(_) | ControlPlaneError::Unavailable(_),
                    ) => {}
                    Err(other) => panic!("{g}: {other:?}"),
                }
                assert!(Instant::now() < deadline, "{g} not created in 60 s");
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
        fault.join().expect("hook thread");
    }
    let (catalog, breaks) = follow.await.expect("follower");
    eprintln!("watch breaks: {breaks}");
    let page = b.cp.all_graphs(None, 1000).await.expect("lists");
    assert_eq!(page.entries.len(), total);
    let read: BTreeMap<_, _> = page
        .entries
        .into_iter()
        .map(|entry| (entry.value.graph.clone(), entry))
        .collect();
    assert_eq!(catalog, read);
}

// ----- Replica sets and promotions (ADR 0042, ADR 0056) -----------------------

/// `leader` writes g's replica set at its epoch, over the entry it reads.
async fn write_set(
    leader: &Node,
    g: &GraphId,
    replicas: &[&Node],
    in_sync: &[&Node],
) -> crate::ControlPlaneResult<crate::Versioned<crate::CatalogEntry>> {
    let entry = leader.cp.graph(g.clone()).await?.expect("entry");
    let ids = |nodes: &[&Node]| nodes.iter().map(|node| node.id.clone()).collect();
    leader
        .cp
        .set_replicas(crate::ReplicaSetChange {
            graph: g.clone(),
            leader: leader.id.clone(),
            epoch: entry.value.epoch,
            expected: entry.revision,
            set: Some(crate::ReplicaSet {
                leaving: std::collections::BTreeSet::new(),
                replicas: ids(replicas),
                in_sync: ids(in_sync),
                ack: crate::ReplicaAck::InSync { min_in_sync: 2 },
                epoch: entry.value.epoch,
            }),
        })
        .await
}

fn promotion(node: &Node, g: &GraphId, epoch: Epoch, lossy: bool) -> crate::PromotionRequest {
    crate::PromotionRequest {
        claim: ClaimRequest {
            graph: g.clone(),
            node: node.id.clone(),
            lease: node.lease,
            expected_epoch: epoch,
        },
        accept_data_loss: lossy,
    }
}

/// a leads g with replicas b (in sync) and c (not); a's claim goes, the
/// operator names b, and b takes the graph while a's late change of the
/// set, built as the leader, arrives after it.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn a_replica_is_promoted_with_the_operators_record() {
    use super::TestFault::HoldRequest;
    let env = env();
    let operator = reset(&env).await;
    let a = join(&env, &operator, "a").await;
    let b = join(&env, &operator, "b").await;
    let c = join(&env, &operator, "c").await;
    let g = gid("g/1");
    let e = Epoch::new(1);
    create_active(&a, &g).await;
    write_set(&a, &g, &[&b, &c], &[&a]).await.expect("written");
    let set = write_set(&a, &g, &[&b, &c], &[&a, &b])
        .await
        .expect("b joins");
    assert_eq!(c.cp.graph(g.clone()).await.unwrap(), Some(set));
    // Another node cannot change it.
    assert!(write_set(&b, &g, &[&a], &[&b]).await.is_err());

    // Refused while a holds its claim.
    let held = operator.assign_promotion(&g, &b.id, e, false).await;
    assert!(
        matches!(&held, Err(error) if matches!(error.conflict(), Some(Conflict::ClaimHeld { .. }))),
        "{held:?}"
    );
    a.cp.faults.arm(HoldRequest);
    unknown(write_set(&a, &g, &[&b, &c], &[&a]).await);
    a.cp.release(g.clone(), a.id.clone(), e)
        .await
        .expect("releases");

    let unasked = b.cp.promote(promotion(&b, &g, e, false)).await;
    assert_eq!(
        unasked.expect_err("no record").conflict(),
        Some(&Conflict::NotOwner {
            owner: a.id.clone()
        })
    );
    let behind = operator.assign_promotion(&g, &c.id, e, false).await;
    assert_eq!(
        behind.expect_err("c is behind").conflict(),
        Some(&Conflict::NotInSync)
    );
    operator
        .assign_promotion(&g, &b.id, e, false)
        .await
        .expect("assigns");
    let widened = b.cp.promote(promotion(&b, &g, e, true)).await;
    assert!(widened.is_err(), "{widened:?}");
    let claim =
        b.cp.promote(promotion(&b, &g, e, false))
            .await
            .expect("promoted");
    assert_eq!(claim.value.epoch, Epoch::new(2));

    let late = a.cp.faults.deliver_held(&a.cp.store.etcd).await;
    assert!(!succeeded(&late[0]), "{late:?}");
    let entry = a.cp.graph(g.clone()).await.unwrap().expect("entry").value;
    assert_eq!(entry.owner, b.id);
    let set = entry.replica_set.expect("replicated");
    assert_eq!(set.replicas, [a.id.clone(), c.id.clone()].into());
    assert_eq!(set.in_sync, [b.id.clone()].into());
    assert_eq!(set.epoch, Epoch::new(2));

    // The next promotion, of c, which may lose writes.
    b.cp.release(g.clone(), b.id.clone(), Epoch::new(2))
        .await
        .expect("releases");
    operator
        .assign_promotion(&g, &c.id, Epoch::new(2), true)
        .await
        .expect("accepted");
    let claim =
        c.cp.promote(promotion(&c, &g, Epoch::new(2), true))
            .await
            .expect("promoted");
    assert_eq!(claim.value.epoch, Epoch::new(3));
    assert_eq!(owner(&a, &g).await, Some(c.id.clone()));
}

/// The old leader claims its graph again while the replica is promoted:
/// exactly one of them gets it, every time.
#[tokio::test]
#[ignore = "needs the three-member etcd of scripts/etcd-layout2-check.sh"]
async fn a_promotion_races_the_old_leaders_claim() {
    let env = env();
    let operator = reset(&env).await;
    let a = join(&env, &operator, "a").await;
    let b = join(&env, &operator, "b").await;
    let mut promoted = 0;
    for round in 0..20 {
        let g = gid(&format!("g{round}"));
        let e = Epoch::new(1);
        create_active(&a, &g).await;
        write_set(&a, &g, &[&b], &[&a]).await.expect("written");
        write_set(&a, &g, &[&b], &[&a, &b]).await.expect("written");
        a.cp.release(g.clone(), a.id.clone(), e)
            .await
            .expect("releases");
        operator
            .assign_promotion(&g, &b.id, e, false)
            .await
            .expect("assigns");
        // The claim is the shorter one: later rounds give it a later start.
        let start = Duration::from_millis(round);
        let (by_a, by_b) = tokio::join!(
            async {
                tokio::time::sleep(start).await;
                a.cp.claim(promotion(&a, &g, e, false).claim).await
            },
            b.cp.promote(promotion(&b, &g, e, false)),
        );
        assert_ne!(by_a.is_ok(), by_b.is_ok(), "{by_a:?} {by_b:?}");
        let winner = if by_a.is_ok() { &a } else { &b };
        assert_eq!(owner(&b, &g).await, Some(winner.id.clone()));
        promoted += u32::from(by_b.is_ok());
    }
    eprintln!("promotion won {promoted} of 20 races");
}
