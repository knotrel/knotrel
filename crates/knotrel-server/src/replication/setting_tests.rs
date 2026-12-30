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
    let work = async move { change(&service, graph, move |_| Ok(setting(replicas, ack))).await };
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
        change(&node.service, graph, |_| Ok(setting(1, IN_SYNC)))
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
    let unknown = change(&n1.service, unknown, |_| Ok(setting(1, IN_SYNC))).await;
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

/// `PATCH` of the graph's `replication` on `node`.
async fn patch(node: &Node, id: &str, replication: serde_json::Value) -> Reply {
    let body = Some(json!({ "replication": replication }));
    send(node, "PATCH", &format!("/v1/graphs/{id}"), None, body).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_owner_sets_replication_by_patch() {
    let nodes = Nodes::unreplicated().await;
    let (n1, n2, id) = (nodes.n1.node(), nodes.n2.node(), &*nodes.id);
    let path = format!("/v1/graphs/{id}");
    let before = get_json(&n1.app, &path).await.1;
    assert_eq!(before.get("replication"), None);

    let elsewhere = patch(n2, id, json!({"replicas": 1})).await;
    assert_eq!(elsewhere.status, StatusCode::MISDIRECTED_REQUEST);
    assert_eq!(elsewhere.body["code"], json!("graph_not_owned"));
    let two = patch(n1, id, json!({"replicas": 2})).await;
    assert_eq!(two.status, StatusCode::CONFLICT);
    assert_eq!(two.body["code"], json!("replication_no_placement"));

    let on = patch(n1, id, json!({"replicas": 1})).await;
    assert_eq!(on.status, OK, "{}", on.body);
    let in_sync = json!({"replicas": 1, "ack": "in_sync", "min_in_sync": 2});
    assert_eq!(on.body["replication"], in_sync);
    assert_eq!(on.body["revision"], before["revision"]);
    nodes.members_are(&["n1", "n2"]).await;
    // Any node shows it, alone and in the list.
    assert_eq!(get_json(&n2.app, &path).await.1["replication"], in_sync);
    let list = get_json(&n2.app, "/v1/graphs").await.1;
    assert_eq!(list["graphs"][0]["replication"], in_sync);

    // Neither route replaces the content of a graph with replicas.
    let graph = knotrel_runtime::GraphId::parse(id).unwrap();
    let refused = crate::migration::source::admit_replace(n1.cluster(), &graph).await;
    assert_eq!(refused.unwrap_err().status(), StatusCode::CONFLICT);
    let import = axum::http::Request::post(format!("{path}/import"))
        .header("content-type", "application/x-ndjson")
        .body(axum::body::Body::empty())
        .unwrap();
    let import = tower::ServiceExt::oneshot(n1.app.clone(), import).await;
    let body = import.unwrap().into_body();
    let body = axum::body::to_bytes(body, 1 << 16).await.unwrap();
    let body: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["code"], json!("graph_replicated"));

    let lower = patch(n1, id, json!({"ack": "leader"})).await;
    let leader = json!({"replicas": 1, "ack": "leader"});
    assert_eq!(lower.body["replication"], leader);
    // Neither of two requests at once undoes the other.
    let (raise, same) = (json!({"ack": "in_sync"}), json!({"replicas": 1}));
    let both = tokio::join!(patch(n1, id, raise), patch(n1, id, same));
    assert_eq!((both.0.status, both.1.status), (OK, OK));
    assert_eq!(get_json(&n1.app, &path).await.1["replication"], in_sync);
    let off = patch(n1, id, json!(null)).await;
    assert_eq!((off.status, off.body.get("replication")), (OK, None));
    link(n1, id, 60).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_patch_of_replication_is_checked_first() {
    let nodes = Nodes::unreplicated().await;
    let (n1, id) = (nodes.n1.node(), &*nodes.id);
    let path = format!("/v1/graphs/{id}");
    let both = json!({"name": "a", "replication": {"replicas": 1}});
    let both = send(n1, "PATCH", &path, None, Some(both)).await;
    assert_eq!(both.status, StatusCode::UNPROCESSABLE_ENTITY);
    let wrong = patch(n1, id, json!({"replicas": 3})).await;
    assert_eq!(wrong.status, StatusCode::UNPROCESSABLE_ENTITY);
    let unknown = patch(n1, "g_00000000000000000000000000000000", json!(null)).await;
    assert_eq!(unknown.status, StatusCode::NOT_FOUND);
    let memory = create(n1, json!({"mode": "standalone"})).await;
    let memory = patch(n1, &memory, json!({"replicas": 1})).await;
    assert_eq!(memory.status, StatusCode::CONFLICT);
    assert_eq!(memory.body["code"], json!("mode_conflict"));
    let graph = get_json(&n1.app, &path).await.1;
    assert_eq!(graph.get("replication"), None);
}

#[test]
fn a_merge_patch_keeps_what_it_leaves_out() {
    let set = |replicas: &[&str], ack| ReplicaSet {
        leaving: std::collections::BTreeSet::new(),
        replicas: names(replicas),
        in_sync: names(&["n1"]),
        epoch: knotrel_cluster::Epoch::new(1),
        ack,
    };
    let three = ReplicaAck::InSync { min_in_sync: 3 };
    let (none, one) = (None, Some(set(&["n2"], IN_SYNC)));
    let (two, leader) = (
        Some(set(&["n2", "n3"], three)),
        Some(set(&["n2"], ReplicaAck::Leader)),
    );
    for (now, patch, expected) in [
        (&none, json!({"replicas": 1}), Some((1, IN_SYNC))),
        (&none, json!({}), Some((0, IN_SYNC))),
        (
            &none,
            json!({"replicas": 2, "min_in_sync": 3}),
            Some((2, three)),
        ),
        (&one, json!({"replicas": 2}), Some((2, IN_SYNC))),
        (
            &one,
            json!({"ack": "leader"}),
            Some((1, ReplicaAck::Leader)),
        ),
        (&two, json!({"min_in_sync": 2}), Some((2, IN_SYNC))),
        (&two, json!({"min_in_sync": null}), Some((2, IN_SYNC))),
        (&two, json!({"replicas": 0}), Some((0, IN_SYNC))),
        (&two, json!(null), Some((0, IN_SYNC))),
        (
            &leader,
            json!({"replicas": 2}),
            Some((2, ReplicaAck::Leader)),
        ),
        (&leader, json!({"ack": null}), Some((1, IN_SYNC))),
        // The minimum kept cannot be met.
        (&two, json!({"replicas": 1}), None),
        (&none, json!({"ack": "leader"}), None),
        (&none, json!({"replicas": 3}), None),
        (&none, json!({"replicas": "1"}), None),
        (&one, json!({"min_in_sync": 1}), None),
        (&one, json!({"min_in_sync": 3}), None),
        (&leader, json!({"min_in_sync": 2}), None),
        (&one, json!({"ack": "all"}), None),
        (&one, json!({"copies": 1}), None),
        (&one, json!(1), None),
    ] {
        let merged = Setting::merged(now.as_ref(), &patch).ok();
        let expected = expected.map(|(replicas, ack)| setting(replicas, ack));
        assert_eq!(merged, expected, "{patch} on {now:?}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_operator_sees_the_replicas() {
    let mut nodes = Nodes::unreplicated().await;
    let path = format!("/v1/cluster/graphs/{}", nodes.id);
    let view = async |node: &Node| get_json(&node.app, &path).await.1["replication"].clone();
    assert_eq!(view(nodes.n1.node()).await, json!(null));

    set(&nodes, 1, IN_SYNC).await.unwrap();
    nodes.members_are(&["n1", "n2"]).await;
    link(nodes.n1.node(), &nodes.id, 20).await;
    // The replica says what it applied with its next fetch.
    eventually(async || view(nodes.n1.node()).await["replicas"][0]["applied"] == "3").await;
    let mut seen = view(nodes.n1.node()).await;
    assert!(seen["replicas"][0]["confirmed_ms_ago"].take().is_u64());
    let replica = json!({"node": "n2", "in_sync": true, "leaving": false, "synced": "3", "applied": "3",
        "confirmed_ms_ago": null});
    let expected = json!({"ack": "in_sync", "min_in_sync": 2, "in_sync": ["n1", "n2"],
        "accepts_writes": true, "position": "3", "replicas": [replica]});
    assert_eq!(seen, expected);
    // Another node knows only what the catalog says.
    let elsewhere = view(nodes.n2.node()).await;
    assert_eq!(elsewhere["in_sync"], json!(["n1", "n2"]));
    assert_eq!(elsewhere["accepts_writes"], json!(null));
    assert_eq!(elsewhere["replicas"][0]["synced"], json!(null));
    let counts = |node: &Node| node.cluster().leading().counts();
    let led = counts(nodes.n1.node());
    assert_eq!((led.accepting, led.in_sync, led.behind), (1, 1, 0));
    assert_eq!(nodes.n2.node().cluster().held_replicas().counts(), (1, 0));

    nodes.n2.crash().await;
    nodes.members_are(&["n1"]).await;
    eventually(async || view(nodes.n1.node()).await["accepts_writes"] == json!(false)).await;
    let led = counts(nodes.n1.node());
    assert_eq!((led.refusing, led.in_sync, led.behind), (1, 0, 1));
}
