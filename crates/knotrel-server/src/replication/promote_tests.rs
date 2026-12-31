//! Promotions of a replica: nodes with their background tasks, over internal
//! mutual TLS, on the in-memory control plane, where the operator's record is
//! not needed.

use axum::http::StatusCode;
use knotrel_cluster::{ClaimRequest, ControlPlane as _, PromotionRequest, ReplicaAck, ReplicaSet};
use serde_json::{Value, json};

use super::members_tests::Nodes;
use super::network_tests::{IN_SYNC, n, names};
use super::promote::record_epoch;
use super::setting::{Setting, change};
use crate::cluster::audit::{Kind, Outcome};
use crate::migration::test_support::*;

const OK: StatusCode = StatusCode::OK;
const CONFLICT: StatusCode = StatusCode::CONFLICT;

/// `n1` leads the graph, and `n2` replicates it in sync.
pub(super) async fn replicated(ack: ReplicaAck) -> Nodes {
    let nodes = Nodes::unreplicated().await;
    let (service, graph) = (nodes.n1.node().service.clone(), nodes.graph());
    let setting = Setting { replicas: 1, ack };
    let work = async move { change(&service, graph, move |_| Ok(setting)).await };
    nodes.n1.spawn(work).await.unwrap().unwrap();
    nodes.members_are(&["n1", "n2"]).await;
    nodes
}

pub(super) async fn promote(nodes: &Nodes, on: &Node, body: Value) -> (StatusCode, Value) {
    let path = format!("/v1/cluster/graphs/{}/promote", nodes.id);
    post_json(&on.app, &path, body).await
}

pub(super) fn ask(node: &str, epoch: u64) -> Value {
    json!({"node": node, "expected_epoch": epoch.to_string()})
}

/// Whether `source` is connected with the next vertex, as `node` answers.
pub(super) async fn read(nodes: &Nodes, node: &Node, source: u64) -> (StatusCode, Value) {
    let path = format!("/v1/graphs/{}/operations", nodes.id);
    let (source, target) = (source.to_string(), (source + 1).to_string());
    let body = json!({"op": "connected", "source": source, "target": target});
    let (status, body) = post_json(&node.app, &path, body).await;
    let field = if status == OK { "connected" } else { "code" };
    (status, body[field].clone())
}

/// Waits until `replica` knows that every write of `leader` is committed: the
/// answer to a write does not wait for that, and a replica promoted before it
/// answers only once another copy has the write too.
async fn knows_all(nodes: &Nodes, leader: &Node, replica: &str) {
    let applied = async || {
        let led = leader.cluster().leading().get(&nodes.graph()).unwrap();
        let (status, applied) = led.status();
        status.commit.is_some() && applied.get(&n(replica)).copied().flatten() == status.commit
    };
    eventually(applied).await;
}

pub(super) async fn set_and_epoch(nodes: &Nodes) -> (ReplicaSet, u64) {
    let entry = nodes.plane.connect().graph(nodes.graph()).await;
    let entry = entry.unwrap().unwrap().value;
    (entry.replica_set.unwrap(), entry.epoch.get())
}

pub(super) fn copy_of(nodes: &Nodes) -> std::path::PathBuf {
    let persistence = nodes.n2.node().config.persistence().unwrap();
    let root = persistence.catalog().layout().root();
    root.join("replicas").join(&nodes.id)
}

/// The promoted replica has every acknowledged write, and serves again on its
/// own, also after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_takes_the_place_of_a_lost_leader() {
    let mut nodes = replicated(IN_SYNC).await;
    for source in [20, 30, 40] {
        link(nodes.n1.node(), &nodes.id, source).await;
    }
    let (_, epoch) = set_and_epoch(&nodes).await;
    knows_all(&nodes, nodes.n1.node(), "n2").await;
    nodes.n1.crash().await;

    let (status, body) = promote(&nodes, nodes.n2.node(), ask("n2", epoch)).await;
    assert_eq!(status, OK, "{body}");
    assert_eq!(body["owner"], json!("n2"));
    assert_eq!(body["epoch"], json!((epoch + 1).to_string()));
    assert_eq!(body["position"], json!("5"));
    assert_eq!(body["data_loss_possible"], json!(false));
    // Nothing is in doubt, so reads are answered although the writes wait for
    // a second copy.
    eventually(async || read(&nodes, nodes.n2.node(), 40).await == (OK, json!(true))).await;
    let (set, now) = set_and_epoch(&nodes).await;
    assert_eq!(
        (set.replicas, set.in_sync),
        (names(&["n1"]), names(&["n2"]))
    );
    assert_eq!(now, epoch + 1);
    let copy = copy_of(&nodes);
    // The record goes last.
    let record = copy.with_extension("promote");
    eventually(async || !copy.exists() && !record.exists()).await;
    let telemetry = nodes.n2.node().cluster().telemetry();
    for event in [Kind::PromotionRequest, Kind::Promotion] {
        assert_eq!(telemetry.audit_events(event, Outcome::Applied), 1);
    }

    // Without replication the graph takes writes again.
    let (service, graph) = (nodes.n2.node().service.clone(), nodes.graph());
    let work =
        async move { change(&service, graph, |_| Setting::merged(None, &Value::Null)).await };
    nodes.n2.spawn(work).await.unwrap().unwrap();
    link(nodes.n2.node(), &nodes.id, 50).await;

    nodes.n2.crash().await;
    nodes.n2.restart().await;
    eventually(async || read(&nodes, nodes.n2.node(), 50).await == (OK, json!(true))).await;
    assert_eq!(read(&nodes, nodes.n2.node(), 20).await, (OK, json!(true)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promotion_that_cannot_be_is_refused_and_the_replica_goes_on() {
    let nodes = replicated(IN_SYNC).await;
    let (_, epoch) = set_and_epoch(&nodes).await;
    let n2 = nodes.n2.node();
    for (on, body, why) in [
        (n2, ask("n2", epoch), "node n1 still holds the graph"),
        (n2, ask("n2", epoch + 1), "not at expected_epoch"),
        (n2, ask("n1", epoch), "send this request to node n1"),
        (nodes.n1.node(), ask("n1", epoch), "node n1 has no replica"),
    ] {
        let (status, answer) = promote(&nodes, on, body.clone()).await;
        assert_eq!(status, CONFLICT, "{body}: {answer}");
        assert_eq!(answer["code"], json!("promotion_refused"), "{body}");
        let message = answer["message"].as_str().unwrap();
        assert!(message.contains(why), "{body}: {message}");
    }
    for body in [
        json!({"node": "n2"}),
        json!({"node": "n2", "expected_epoch": "x"}),
        json!({"node": "n2", "expected_epoch": "1", "force": true}),
    ] {
        let (status, _) = promote(&nodes, n2, body).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    }
    // The replica still confirms the leader's writes.
    link(nodes.n1.node(), &nodes.id, 20).await;
    nodes.members_are(&["n1", "n2"]).await;
}

/// No replica could follow the graph on such a node: at `in_sync` it would take
/// no writes, and would not know whether its last records are committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_without_its_internal_listener_is_not_promoted() {
    let mut nodes = replicated(IN_SYNC).await;
    link(nodes.n1.node(), &nodes.id, 20).await;
    let (_, epoch) = set_and_epoch(&nodes).await;
    nodes.n1.crash().await;
    let n2 = nodes.n2.node();
    n2.cluster().listens_internally(false);
    let (status, body) = promote(&nodes, n2, ask("n2", epoch)).await;
    assert_eq!(
        (status, &body["code"]),
        (CONFLICT, &json!("promotion_refused"))
    );
    let message = body["message"].as_str().unwrap();
    assert!(message.contains("internal listener"), "{message}");
    assert_eq!(set_and_epoch(&nodes).await.1, epoch, "nothing was changed");

    n2.cluster().listens_internally(true);
    let (status, body) = promote(&nodes, n2, ask("n2", epoch)).await;
    assert_eq!(status, OK, "{body}");
}

/// At level `leader` a replica may lack acknowledged writes, so it takes the
/// operator's consent. The new leader's own log decides from then on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn possible_data_loss_needs_consent() {
    let mut nodes = replicated(ReplicaAck::Leader).await;
    link(nodes.n1.node(), &nodes.id, 20).await;
    let (_, epoch) = set_and_epoch(&nodes).await;
    nodes.n1.crash().await;
    let n2 = nodes.n2.node();
    let (status, body) = promote(&nodes, n2, ask("n2", epoch)).await;
    assert_eq!(
        (status, &body["code"]),
        (CONFLICT, &json!("promotion_refused"))
    );
    assert!(
        body["message"]
            .as_str()
            .unwrap()
            .contains("accept_data_loss")
    );

    let mut consent = ask("n2", epoch);
    consent["accept_data_loss"] = json!(true);
    let (status, body) = promote(&nodes, n2, consent).await;
    assert_eq!(status, OK, "{body}");
    assert_eq!(body["data_loss_possible"], json!(true));
    eventually(async || read(&nodes, n2, 10).await == (OK, json!(true))).await;
}

/// The node stops after the transaction and before the graph is its own: it
/// finishes the promotion when it starts again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promotion_is_finished_after_a_crash() {
    let mut nodes = replicated(IN_SYNC).await;
    link(nodes.n1.node(), &nodes.id, 20).await;
    let (_, epoch) = set_and_epoch(&nodes).await;
    nodes.n1.crash().await;
    let copy = copy_of(&nodes);
    nodes.n2.crash().await;

    // What the crashed process had done: a claim that ended with its lease.
    let epoch = knotrel_cluster::Epoch::new(epoch);
    record_epoch(&copy, epoch.next().unwrap()).unwrap();
    let plane = nodes.plane.connect();
    let session = node_built(&nodes.plane, "n2", Build::default()).await;
    let lease = plane.node(n("n2")).await.unwrap().unwrap().value.lease;
    let request = PromotionRequest {
        claim: ClaimRequest {
            graph: nodes.graph(),
            node: n("n2"),
            lease,
            expected_epoch: epoch,
        },
        accept_data_loss: false,
    };
    session.client.promote(request).await.unwrap();
    drop(session);
    plane.revoke_lease(lease).await.unwrap();

    nodes.n2.restart().await;
    eventually(async || !copy.exists()).await;
    let leading = nodes.n2.node().cluster().leading().clone();
    eventually(async || leading.get(&nodes.graph()).is_some()).await;
    drop(leading);
    // The new process does not know which records were committed: it answers
    // nothing before a second copy has them all.
    let refused = (
        StatusCode::SERVICE_UNAVAILABLE,
        json!("replication_unavailable"),
    );
    assert_eq!(read(&nodes, nodes.n2.node(), 20).await, refused);
    let (set, now) = set_and_epoch(&nodes).await;
    assert_eq!(set.in_sync, names(&["n2"]));
    assert_eq!(now, epoch.get() + 2, "claimed again by the new process");
}

/// The lost leader comes back: it becomes a replica of the new one, has every
/// write, and can be promoted in its turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_old_leader_returns_as_a_replica() {
    let mut nodes = replicated(IN_SYNC).await;
    link(nodes.n1.node(), &nodes.id, 20).await;
    let (_, epoch) = set_and_epoch(&nodes).await;
    nodes.n1.crash().await;
    let (status, body) = promote(&nodes, nodes.n2.node(), ask("n2", epoch)).await;
    assert_eq!(status, OK, "{body}");

    nodes.n1.restart().await;
    nodes.members_are(&["n1", "n2"]).await;
    // The files it had are the replica's now.
    eventually(async || nodes.n1.node().cluster().copies().is_empty()).await;
    assert_eq!(nodes.n1.node().cluster().telemetry().writes_lost(), 0);
    link(nodes.n2.node(), &nodes.id, 30).await;
    knows_all(&nodes, nodes.n2.node(), "n1").await;
    let (_, epoch) = set_and_epoch(&nodes).await;
    nodes.n2.crash().await;
    let (status, body) = promote(&nodes, nodes.n1.node(), ask("n1", epoch)).await;
    assert_eq!(status, OK, "{body}");
    for source in [10, 20, 30] {
        eventually(async || read(&nodes, nodes.n1.node(), source).await == (OK, json!(true))).await;
    }
}

/// Promotes the replica of `node` as if its request had won the race with the
/// old leader, whose process goes on: the node finds itself the owner.
async fn promote_at_once(nodes: &Nodes, node: &Process, name: &str) {
    let plane = nodes.plane.connect();
    let old = plane.graph(nodes.graph()).await.unwrap().unwrap().value;
    let persistence = node.node().config.persistence().unwrap();
    let root = persistence.catalog().layout().root();
    let copy = root.join("replicas").join(&nodes.id);
    record_epoch(&copy, old.epoch.next().unwrap()).unwrap();
    let lease = plane.node(n(name)).await.unwrap().unwrap().value.lease;
    let owner = plane.node(old.owner.clone()).await.unwrap().unwrap();
    plane.revoke_lease(owner.value.lease).await.unwrap();
    let request = PromotionRequest {
        claim: ClaimRequest {
            graph: nodes.graph(),
            node: n(name),
            lease,
            expected_epoch: old.epoch,
        },
        accept_data_loss: false,
    };
    node.node()
        .cluster()
        .plane()
        .promote(request)
        .await
        .unwrap();
}

/// An old leader that never stopped gives the graph up in memory, and follows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_leader_that_still_runs_becomes_a_replica() {
    let nodes = replicated(IN_SYNC).await;
    link(nodes.n1.node(), &nodes.id, 20).await;
    promote_at_once(&nodes, &nodes.n2, "n2").await;
    eventually(async || set_and_epoch(&nodes).await.0.replicas == names(&["n1"])).await;
    nodes.members_are(&["n1", "n2"]).await;
    eventually(async || nodes.n1.node().cluster().copies().is_empty()).await;
    link(nodes.n2.node(), &nodes.id, 30).await;
    assert_eq!(read(&nodes, nodes.n2.node(), 20).await, (OK, json!(true)));
}

/// What `node` says that it set aside.
pub(super) async fn set_aside(node: &Node) -> Vec<Value> {
    let (status, body) = get_json(&node.app, "/v1/cluster/copies").await;
    assert_eq!(status, OK, "{body}");
    body["set_aside"].as_array().unwrap().clone()
}

/// At level `leader` the old leader has a write that no replica got. It is
/// set aside, counted, and never comes back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_that_only_the_old_leader_had_is_kept_apart() {
    let mut nodes = replicated(ReplicaAck::Leader).await;
    nodes.n2.crash().await;
    link(nodes.n1.node(), &nodes.id, 20).await;
    let (_, epoch) = set_and_epoch(&nodes).await;
    nodes.n1.crash().await;
    nodes.n2.restart().await;
    let mut consent = ask("n2", epoch);
    consent["accept_data_loss"] = json!(true);
    let promoted = async || promote(&nodes, nodes.n2.node(), consent.clone()).await.0 == OK;
    eventually(promoted).await;
    eventually(async || read(&nodes, nodes.n2.node(), 10).await == (OK, json!(true))).await;
    link(nodes.n2.node(), &nodes.id, 30).await;

    nodes.n1.restart().await;
    nodes.members_are(&["n1", "n2"]).await;
    let n1 = nodes.n1.node();
    eventually(async || n1.cluster().copies().is_empty()).await;
    let telemetry = n1.cluster().telemetry();
    assert_eq!(telemetry.writes_lost(), 1);
    let events = telemetry.audit_events(Kind::LostAcknowledgedWrite, Outcome::Applied);
    assert_eq!(events, 1);
    let aside = set_aside(n1).await;
    assert_eq!(aside.len(), 1, "{aside:?}");
    assert_eq!(
        (&aside[0]["id"], &aside[0]["kind"]),
        (&json!(&*nodes.id), &json!("writes"))
    );
    assert!(aside[0]["bytes"].as_u64().unwrap() > 0);
    let path = aside[0]["path"].as_str().unwrap();
    let persistence = n1.config.persistence().unwrap();
    assert!(persistence.catalog().layout().root().join(path).is_file());
    let unknown = (StatusCode::NOT_FOUND, json!("unknown_node"));
    assert_eq!(read(&nodes, nodes.n2.node(), 20).await, unknown);
}

/// A replica that knows more writes to be committed than the one promoted:
/// its copy is kept, and it starts again with the new leader's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_ahead_of_the_new_leader_starts_again() {
    let mut nodes = Nodes::unreplicated().await;
    let mut n3 = Process::start(&nodes.plane, "n3", || super::members_tests::build("n3")).await;
    let (service, graph) = (nodes.n1.node().service.clone(), nodes.graph());
    let ack = ReplicaAck::Leader;
    let setting = Setting { replicas: 2, ack };
    let work = async move { change(&service, graph, move |_| Ok(setting)).await };
    nodes.n1.spawn(work).await.unwrap().unwrap();
    nodes.members_are(&["n1", "n2", "n3"]).await;
    n3.crash().await;
    link(nodes.n1.node(), &nodes.id, 20).await;
    knows_all(&nodes, nodes.n1.node(), "n2").await;
    let (_, epoch) = set_and_epoch(&nodes).await;
    nodes.n1.crash().await;
    n3.restart().await;
    let mut consent = ask("n3", epoch);
    consent["accept_data_loss"] = json!(true);
    let promoted = async || promote(&nodes, n3.node(), consent.clone()).await.0 == OK;
    eventually(promoted).await;

    nodes.members_on(n3.node(), &["n2", "n3"]).await;
    let n2 = nodes.n2.node();
    assert_eq!(n2.cluster().telemetry().writes_lost(), 1);
    let aside = set_aside(n2).await;
    assert_eq!(aside.len(), 1, "{aside:?}");
    assert_eq!(aside[0]["kind"], "replica");
    link(n3.node(), &nodes.id, 30).await;
}

/// The old leader's checkpoint has a write that the new leader lacks: its
/// files stay as a quarantined copy, and the replica starts from a new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_old_leader_whose_checkpoint_is_too_new_keeps_its_files() {
    let mut nodes = replicated(ReplicaAck::Leader).await;
    nodes.n2.crash().await;
    link(nodes.n1.node(), &nodes.id, 20).await;
    let path = format!("/v1/graphs/{}/snapshots", nodes.id);
    let taken = send(nodes.n1.node(), "POST", &path, None, None).await;
    assert!(taken.status.is_success(), "{:?}", taken.body);
    let (_, epoch) = set_and_epoch(&nodes).await;
    nodes.n1.crash().await;
    nodes.n2.restart().await;
    let mut consent = ask("n2", epoch);
    consent["accept_data_loss"] = json!(true);
    let promoted = async || promote(&nodes, nodes.n2.node(), consent.clone()).await.0 == OK;
    eventually(promoted).await;
    eventually(async || read(&nodes, nodes.n2.node(), 10).await == (OK, json!(true))).await;
    link(nodes.n2.node(), &nodes.id, 30).await;

    nodes.n1.restart().await;
    nodes.members_are(&["n1", "n2"]).await;
    let n1 = nodes.n1.node();
    let copies = n1.cluster().copies();
    assert_eq!(copies.len(), 1);
    assert_eq!(copies[0].graph.graph_id, nodes.id);
    assert_eq!(n1.cluster().telemetry().writes_lost(), 1);
    knows_all(&nodes, nodes.n2.node(), "n1").await;
    let persistence = n1.config.persistence().unwrap();
    let replicas = persistence.catalog().layout().root().join("replicas");
    assert!(!replicas.join(format!("{}.returned", nodes.id)).exists());

    // It stays there, also after a restart, and is in the way of a promotion
    // until the operator deletes it.
    nodes.n1.crash().await;
    nodes.n1.restart().await;
    nodes.members_are(&["n1", "n2"]).await;
    assert_eq!(nodes.n1.node().cluster().copies().len(), 1);
    knows_all(&nodes, nodes.n2.node(), "n1").await;
    let (_, epoch) = set_and_epoch(&nodes).await;
    nodes.n2.crash().await;
    let mut consent = ask("n1", epoch);
    consent["accept_data_loss"] = json!(true);
    let n1 = nodes.n1.node();
    let (status, body) = promote(&nodes, n1, consent.clone()).await;
    assert_ne!(status, OK, "{body}");
    let path = format!("/v1/cluster/copies/{}", nodes.id);
    let deleted = send(n1, "DELETE", &path, None, None).await;
    assert!(deleted.status.is_success(), "{:?}", deleted.body);
    eventually(async || promote(&nodes, n1, consent.clone()).await.0 == OK).await;
    eventually(async || read(&nodes, n1, 30).await == (OK, json!(true))).await;
}
