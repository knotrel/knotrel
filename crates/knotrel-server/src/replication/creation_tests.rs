//! Graphs created with replicas: all or nothing, also when their node stops
//! in the middle.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use knotrel_cluster::{ControlPlane, ControlPlaneError, GraphState, MemoryControlPlane};
use serde_json::{Value, json};
use tower::ServiceExt as _;

use super::members_tests::{Nodes, build};
use crate::cluster::audit::Kind;
use crate::migration::test_support::*;
use crate::scripted_plane::ScriptedPlane;

const CREATED: StatusCode = StatusCode::CREATED;
const CONFLICT: StatusCode = StatusCode::CONFLICT;
const UNAVAILABLE: StatusCode = StatusCode::SERVICE_UNAVAILABLE;

fn replicated(replicas: usize) -> Value {
    json!({"mode": "durable", "replication": {"replicas": replicas}})
}

/// `POST /v1/graphs` on `node` with an idempotency key.
async fn post(node: &Node, key: &str, body: Value) -> (StatusCode, Value) {
    let request = Request::post("/v1/graphs")
        .header("content-type", "application/json")
        .header("idempotency-key", key)
        .body(Body::from(body.to_string()))
        .unwrap();
    let response = node.app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), 1 << 16).await;
    (status, serde_json::from_slice(&body.unwrap()).unwrap())
}

async fn graphs(node: &Node) -> usize {
    let list = get_json(&node.app, "/v1/graphs").await.1;
    list["graphs"].as_array().unwrap().len()
}

/// `n1`, which reaches the control plane through the returned script, and
/// `n2`.
async fn two(plane: &MemoryControlPlane) -> (Process, Process, Arc<ScriptedPlane>) {
    let script = Arc::new(ScriptedPlane::new(plane.connect()));
    let through = Arc::clone(&script);
    let n1 = Process::start(plane, "n1", move || Build {
        plane: Some(Arc::clone(&through) as Arc<dyn ControlPlane>),
        ..build("n1")
    });
    let n1 = n1.await;
    let n2 = Process::start(plane, "n2", || build("n2")).await;
    (n1, n2, script)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_graph_is_created_with_its_replicas() {
    let plane = MemoryControlPlane::with_layout2();
    let (n1, n2, _) = two(&plane).await;
    let (status, body) = post(n1.node(), "k", replicated(1)).await;
    assert_eq!(status, CREATED, "{body}");
    let in_sync = json!({"replicas": 1, "ack": "in_sync", "min_in_sync": 2});
    assert_eq!(body["replication"], in_sync);
    let id = body["id"].as_str().unwrap().to_owned();
    let mut nodes = Nodes { plane, n1, n2, id };
    // It is led once it is answered.
    let graph = nodes.graph();
    assert!(nodes.n1.node().cluster().leading().get(&graph).is_some());
    // It answers: a new graph has no nodes.
    let unknown = (StatusCode::NOT_FOUND, json!("unknown_node"));
    assert_eq!(nodes.read(0).await, unknown);
    nodes.members_are(&["n1", "n2"]).await;
    link(nodes.n1.node(), &nodes.id, 0).await;
    assert_eq!(nodes.audited(Kind::ReplicationEnable), 1);

    // The same request again answers the same graph, also when no node could
    // take its replica now.
    nodes.n2.crash().await;
    let again = post(nodes.n1.node(), "k", replicated(1)).await;
    assert_eq!((again.0, &again.1["id"]), (CREATED, &json!(nodes.id)));
    assert_eq!(again.1["replication"], in_sync);
    let other = json!({"mode": "durable", "replication": {"replicas": 1, "ack": "leader"}});
    for other in [other, json!({"mode": "durable"})] {
        let (status, body) = post(nodes.n1.node(), "k", other).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(body["code"], json!("idempotency_key_reused"));
    }
    let (status, body) = post(nodes.n1.node(), "new", replicated(1)).await;
    assert_eq!(status, CONFLICT);
    assert_eq!(body["code"], json!("replication_no_placement"));
    assert_eq!(graphs(nodes.n1.node()).await, 1);

    nodes.n2.restart().await;
    nodes.n1.crash().await;
    nodes.n1.restart().await;
    eventually(async || nodes.read(0).await == (StatusCode::OK, json!(true))).await;
}

/// No write is acknowledged before the replicas can confirm it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_graph_acknowledges_nothing_without_its_replicas() {
    let plane = MemoryControlPlane::with_layout2();
    let n1 = Process::start(&plane, "n1", || build("n1")).await;
    // Registered, but it follows nothing.
    let deaf = || Build {
        background: false,
        ..build("n2")
    };
    let n2 = Process::start(&plane, "n2", deaf).await;
    let id = create(n1.node(), replicated(1)).await;
    let nodes = Nodes { plane, n1, n2, id };
    let refused = (UNAVAILABLE, json!("replication_unavailable"));
    assert_eq!(nodes.write(0).await, refused);
    // It answers: a new graph has no nodes.
    let unknown = (StatusCode::NOT_FOUND, json!("unknown_node"));
    assert_eq!(nodes.read(0).await, unknown);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_graph_that_cannot_have_its_replicas_is_not_created() {
    let plane = MemoryControlPlane::with_layout2();
    let (n1, _n2, _) = two(&plane).await;
    let n1 = n1.node();
    let memory = json!({"mode": "standalone", "replication": {"replicas": 1}});
    for (body, status, code) in [
        (replicated(2), CONFLICT, "replication_no_placement"),
        (memory, CONFLICT, "mode_conflict"),
        (
            replicated(3),
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid_request",
        ),
    ] {
        let answer = post(n1, "k", body).await;
        assert_eq!((answer.0, &answer.1["code"]), (status, &json!(code)));
    }
    assert_eq!(graphs(n1).await, 0);
    // A refusal does not take the key; no replicas is no request for them.
    for none in [json!(null), json!({"replicas": 0})] {
        let body = json!({"mode": "durable", "replication": none});
        let (status, body) = post(n1, "k", body).await;
        assert_eq!((status, body.get("replication")), (CREATED, None));
    }
    assert_eq!(graphs(n1).await, 1);

    let layout1 = MemoryControlPlane::new();
    let n1 = node_built(&layout1, "n1", build("n1")).await;
    let _n2 = node_built(&layout1, "n2", build("n2")).await;
    let plain = node_built(&layout1, "n3", Build::default()).await;
    for (node, code) in [
        (&n1, "replication_unsupported"),
        (&plain, "replication_requires_mutual_tls"),
    ] {
        let answer = post(node, "k", replicated(1)).await;
        assert_eq!((answer.0, &answer.1["code"]), (CONFLICT, &json!(code)));
        assert_eq!(graphs(node).await, 0);
    }
}

/// The process that claimed the graph ended before it had made a copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_creation_claimed_by_a_lost_process_is_finished() {
    let plane = MemoryControlPlane::with_layout2();
    let (mut n1, n2, script) = two(&plane).await;
    // The request, and then the node on its own, which tries again.
    script.fail(
        "claim",
        ControlPlaneError::Unavailable("scripted".into()),
        5,
    );
    assert_eq!(post(n1.node(), "k", replicated(1)).await.0, UNAVAILABLE);
    // What the lost process would have written: only the claim.
    let client = plane.connect();
    let entry = client.all_graphs(None, 10).await.unwrap().entries.remove(0);
    let node = entry.value.owner.clone();
    let lease = client
        .node(node.clone())
        .await
        .unwrap()
        .unwrap()
        .value
        .lease;
    let claimed = client.claim(knotrel_cluster::ClaimRequest {
        graph: entry.value.graph.clone(),
        node,
        lease,
        expected_epoch: knotrel_cluster::Epoch::ZERO,
    });
    claimed.await.unwrap();
    n1.crash().await;
    n1.restart().await;

    let id = entry.value.graph.as_str().to_owned();
    let nodes = Nodes { plane, n1, n2, id };
    nodes.members_are(&["n1", "n2"]).await;
    let (status, body) = post(nodes.n1.node(), "k", replicated(1)).await;
    assert_eq!((status, &body["id"]), (CREATED, &json!(nodes.id)));
    link(nodes.n1.node(), &nodes.id, 0).await;
}

/// The node stops after the entry was written, and after the graph was made
/// but not confirmed: once back, it finishes the graph, with its replicas.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_interrupted_creation_is_finished_with_its_replicas() {
    for step in ["claim", "activate_graph"] {
        let plane = MemoryControlPlane::with_layout2();
        let (n1, n2, script) = two(&plane).await;
        script.fail(step, ControlPlaneError::Unavailable("scripted".into()), 1);
        let (status, body) = post(n1.node(), "k", replicated(1)).await;
        assert_eq!(status, UNAVAILABLE, "{step}: {body}");
        let all = plane.connect().all_graphs(None, 10).await.unwrap();
        let entry = &all.entries[0].value;
        assert_eq!(entry.state, GraphState::Loading, "{step}");
        assert_eq!(entry.replica_set.as_ref().unwrap().count(), 1, "{step}");
        let id = entry.graph.as_str().to_owned();

        let mut nodes = Nodes { plane, n1, n2, id };
        nodes.n1.crash().await;
        nodes.n1.restart().await;
        nodes.members_are(&["n1", "n2"]).await;
        let again = async || post(nodes.n1.node(), "k", replicated(1)).await;
        eventually(async || again().await.0 == CREATED).await;
        assert_eq!(again().await.1["id"], json!(nodes.id), "{step}");
        link(nodes.n1.node(), &nodes.id, 0).await;
    }
}
