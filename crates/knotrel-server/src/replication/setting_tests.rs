//! The `replication` setting applied to graphs of running nodes.

use axum::http::StatusCode;
use knotrel_cluster::{GraphId, MemoryControlPlane, ReplicaAck, ReplicaSet};
use serde_json::json;

use super::members_tests::{Nodes, build};
use super::network_tests::{IN_SYNC, names};
use super::setting::{Refused, Setting, change};
use crate::cluster::audit::Kind;
use crate::cluster::replicas::NoPlace;
use crate::migration::test_support::*;

fn setting(replicas: usize, ack: ReplicaAck) -> Setting {
    Setting { replicas, ack }
}

/// Applies a setting to the graph of `nodes`, in the process of `n1`.
async fn set(
    nodes: &Nodes,
    replicas: usize,
    ack: ReplicaAck,
) -> Result<Option<ReplicaSet>, Refused> {
    let (service, graph) = (nodes.n1.node().service.clone(), nodes.graph());
    let work = async move { change(&service, graph, setting(replicas, ack)).await };
    let entry = nodes.n1.spawn(work).await.unwrap()?;
    Ok(entry.value.replica_set)
}

const OK: StatusCode = StatusCode::OK;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn replication_is_turned_on_and_off_again() {
    let nodes = Nodes::unreplicated().await;
    let two = set(&nodes, 2, IN_SYNC).await;
    assert_eq!(two, Err(Refused::NoPlace(NoPlace::Room)));
    assert_eq!(nodes.write(20).await.0, OK, "a refusal changes nothing");

    let on = set(&nodes, 1, IN_SYNC).await.unwrap().unwrap();
    assert_eq!((on.replicas, on.in_sync), (names(&["n2"]), names(&["n1"])));
    nodes.members_are(&["n1", "n2"]).await;
    link(nodes.n1.node(), &nodes.id, 30).await;
    // The same again is no change.
    set(&nodes, 1, IN_SYNC).await.unwrap();

    assert_eq!(set(&nodes, 0, IN_SYNC).await, Ok(None));
    let leading = nodes.n1.node().cluster().leading().clone();
    assert!(leading.get(&nodes.graph()).is_none());
    link(nodes.n1.node(), &nodes.id, 40).await;
    assert_eq!(nodes.read(30).await, (OK, json!(true)));
    for (event, times) in [
        (Kind::ReplicationEnable, 1),
        (Kind::ReplicationChange, 0),
        (Kind::ReplicationDisable, 1),
    ] {
        assert_eq!(nodes.audited(event), times, "{event:?}");
    }

    // A new copy, of a log that went on alone.
    set(&nodes, 1, IN_SYNC).await.unwrap();
    nodes.members_are(&["n1", "n2"]).await;
    link(nodes.n1.node(), &nodes.id, 50).await;
}

/// The operator's way out when every replica is lost: what waits commits, and
/// the graph goes on alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn turning_replication_off_frees_a_blocked_graph() {
    let mut nodes = Nodes::unreplicated().await;
    set(&nodes, 1, IN_SYNC).await.unwrap();
    nodes.members_are(&["n1", "n2"]).await;
    nodes.n2.crash().await;
    let (_, code) = nodes.write(20).await;
    assert_eq!(code, json!("commit_unconfirmed"));

    set(&nodes, 0, IN_SYNC).await.unwrap();
    assert_eq!(nodes.read(20).await, (OK, json!(true)));
    link(nodes.n1.node(), &nodes.id, 30).await;

    // Nothing of it is lost with the process.
    nodes.n1.crash().await;
    nodes.n1.restart().await;
    eventually(async || nodes.read(30).await == (OK, json!(true))).await;
    assert_eq!(nodes.read(20).await, (OK, json!(true)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_level_changes_without_a_new_copy() {
    let mut nodes = Nodes::unreplicated().await;
    set(&nodes, 1, IN_SYNC).await.unwrap();
    nodes.members_are(&["n1", "n2"]).await;

    let lower = set(&nodes, 1, ReplicaAck::Leader).await.unwrap().unwrap();
    assert_eq!(lower.in_sync, names(&["n1", "n2"]));
    nodes.n2.crash().await;
    link(nodes.n1.node(), &nodes.id, 20).await;

    // `n2` lacks an acknowledged write: it is no member at once.
    let higher = set(&nodes, 1, IN_SYNC).await.unwrap().unwrap();
    assert_eq!(higher.in_sync, names(&["n1"]));
    let (status, code) = nodes.write(30).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(code, json!("replication_unavailable"));
    assert_eq!(nodes.read(20).await, (OK, json!(true)));

    nodes.n2.restart().await;
    nodes.members_are(&["n1", "n2"]).await;
    link(nodes.n1.node(), &nodes.id, 40).await;
    assert_eq!(nodes.audited(Kind::ReplicationChange), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_cannot_be_replicated_is_refused() {
    let refused = async |node: &Node, body: serde_json::Value| {
        let id = create(node, body).await;
        let graph = GraphId::new(&*id).unwrap();
        change(&node.service, graph, setting(1, IN_SYNC))
            .await
            .unwrap_err()
    };
    let durable = || json!({"mode": "durable"});

    let plane = MemoryControlPlane::with_layout2();
    let n1 = node_built(&plane, "n1", build("n1")).await;
    let _n2 = node_built(&plane, "n2", build("n2")).await;
    let memory = refused(&n1, json!({"mode": "standalone"})).await;
    assert_eq!(memory, Refused::NotDurable);
    let unknown = GraphId::new("g_00000000000000000000000000000000").unwrap();
    let unknown = change(&n1.service, unknown, setting(1, IN_SYNC)).await;
    assert_eq!(unknown.unwrap_err(), Refused::NotFound);

    // A node that cannot replicate is enough.
    let old = node_built(&plane, "n3", Build::default()).await;
    let blocked = refused(&n1, durable()).await;
    assert!(
        matches!(&blocked, Refused::Unsupported(why) if why.contains("node n3")),
        "{blocked:?}"
    );
    assert_eq!(refused(&old, durable()).await, Refused::NoMutualTls);

    let layout1 = MemoryControlPlane::new();
    let n1 = node_built(&layout1, "n1", build("n1")).await;
    let _n2 = node_built(&layout1, "n2", build("n2")).await;
    let blocked = refused(&n1, durable()).await;
    assert!(
        matches!(&blocked, Refused::Unsupported(why) if why.contains("layout 2")),
        "{blocked:?}"
    );
}
