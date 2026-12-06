//! The moves of `source_managed` graphs, as one snapshot, between cluster
//! nodes of one process on the in-memory control plane, over local sockets.

use axum::body::{Body, to_bytes};
use axum::http::{Request, StatusCode};
use knotrel_cluster::{
    ClusterNodeId, ControlPlane, CutoverBound, CutoverPosition, Epoch, GraphId, MemoryControlPlane,
    SourceMove,
};
use serde_json::{Value, json};
use tower::ServiceExt;

use crate::graphs::Graphs;
use crate::migration::destination::{MoveError, migrate};
use crate::migration::listener::IMAGE_ROUTE;
use crate::migration::test_support::*;

/// An answer: its status, two headers and its body.
struct Reply {
    status: StatusCode,
    instance: Option<String>,
    version: Option<String>,
    body: Value,
}

impl Reply {
    fn code(&self) -> &str {
        self.body["error"]["code"]
            .as_str()
            .or(self.body["code"].as_str())
            .unwrap_or_default()
    }
}

/// Sends `method path` with an optional JSON body and instance header.
async fn send(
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
struct Feeder<'a> {
    node: &'a Node,
    id: &'a str,
    instance: String,
}

impl<'a> Feeder<'a> {
    /// The feeder of `id` on `node`, with the node's instance.
    async fn on(node: &'a Node, id: &'a str) -> Self {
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

    async fn session(&self) -> Reply {
        self.post("session", json!({"lease_duration_ms": 30_000}))
            .await
    }

    async fn heartbeat(&self) -> Reply {
        self.post("heartbeat", json!({})).await
    }

    async fn import(&self) -> Reply {
        self.post(
            "import",
            json!({"graph_id": self.id, "mode": "create_only", "source_id": "source-1",
                   "source_epoch": "epoch-1", "source_position": "pos-10",
                   "nodes": ["1", "2", "3", "4"], "edges": [{"source": "1", "target": "2"}]}),
        )
        .await
    }

    /// Event `n` (from 1): links `n + 1` to `n + 2`, at `pos-{10 + n}`.
    async fn event(&self, n: u64) -> Reply {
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
    async fn barrier(&self, n: u64) -> Reply {
        self.post(
            "barrier",
            json!({"graph_id": self.id, "generation": 1, "barrier_delivery_sequence": n,
                   "barrier_source_position": format!("pos-{}", 10 + n)}),
        )
        .await
    }

    async fn gap(&self) -> Reply {
        self.post(
            "gap",
            json!({"graph_id": self.id, "generation": 1, "failed_delivery_sequence": 9,
                   "reason": "unrecoverable gap"}),
        )
        .await
    }
}

/// `GET /v1/graphs/{id}/stats` on `node`.
async fn stats(node: &Node, id: &str) -> Reply {
    send(node, "GET", &format!("/v1/graphs/{id}/stats"), None, None).await
}

fn graphs(node: &Node) -> Graphs {
    Graphs::new(&node.config)
}

/// A `source_managed` graph on `node`, fed up to event `events` and
/// synchronized.
async fn fed(node: &Node, events: u64) -> String {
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

#[tokio::test]
async fn a_source_managed_graph_moves_as_its_snapshot_while_its_feeder_runs() {
    let plane = MemoryControlPlane::new();
    let n0 = listening(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let id = fed(&n0, 1).await;
    let before = stats(&n0, &id).await;
    assert_eq!(before.body["sync_status"], "ready", "{}", before.body);
    let old = Feeder::on(&n0, &id).await;

    // An admitted write holds the cutover: meanwhile the feeder's writes
    // are refused, and its heartbeats served.
    let key = crate::cluster::cluster_graph(&crate::graphs::graph_id(&id).unwrap());
    let held = n0.cluster().gates().admit(key.as_str(), n0.cluster().now());
    let graphs = graphs(&n1);
    let feeding = async {
        // Event 1 again: a duplicate while the gate is open.
        eventually(async || old.event(1).await.status == StatusCode::SERVICE_UNAVAILABLE).await;
        let refused = old.event(2).await;
        assert_eq!(refused.code(), "graph_moving", "{}", refused.body);
        let import = old.import().await;
        assert_eq!(import.code(), "graph_moving", "{}", import.body);
        assert_eq!(old.heartbeat().await.status, StatusCode::OK);
        let barrier = old.barrier(1).await;
        assert_eq!(barrier.status, StatusCode::OK, "{}", barrier.body);
        drop(held);
    };
    let (moved, ()) = tokio::join!(migrate(&n1.service, &graphs, &id), feeding);
    let moved = moved.unwrap();
    assert_eq!(moved.epoch, Epoch::new(2));

    // The old owner sends the feeder away; the new one refuses its old
    // instance.
    assert_eq!(old.event(2).await.status, StatusCode::MISDIRECTED_REQUEST);
    let stale = Feeder {
        node: &n1,
        id: &id,
        instance: old.instance.clone(),
    };
    let refused = stale.event(2).await;
    assert_eq!(refused.status, StatusCode::CONFLICT, "{}", refused.body);
    assert_eq!(refused.code(), "stale_instance_id");

    // The graph carries over, and waits for the feeder's barrier.
    let after = stats(&n1, &id).await;
    for field in ["generation", "source_position", "node_count", "edge_count"] {
        assert_eq!(
            after.body[field], before.body[field],
            "{field}: {}",
            after.body
        );
    }
    assert_eq!(after.version, before.version);
    // Without a feeder lease here yet, it reads as stale: never ready.
    assert_eq!(after.body["sync_status"], "stale", "{}", after.body);

    // A new session resumes after the applied position.
    let new = Feeder::on(&n1, &id).await;
    assert_ne!(new.instance, old.instance);
    assert_eq!(new.session().await.status, StatusCode::OK);
    let resumed = new.event(2).await;
    assert_eq!(resumed.status, StatusCode::OK, "{}", resumed.body);
    let barrier = new.barrier(2).await;
    assert_eq!(barrier.body["result"], "synchronized", "{}", barrier.body);
    let ready = stats(&n1, &id).await;
    assert_eq!(ready.body["sync_status"], "ready", "{}", ready.body);
    assert_eq!(ready.body["edge_count"], 3, "{}", ready.body);

    // The record is cleared and the copy is gone.
    let graph = GraphId::new(&id).unwrap();
    assert!(n1.client.migration(graph.clone()).await.unwrap().is_none());
    let entry = n1.client.graph(graph).await.unwrap().unwrap().value;
    assert_eq!(entry.owner, ClusterNodeId::new("n1").unwrap());
    let root = n1.config.persistence().unwrap().catalog().layout().root();
    assert!(!crate::migration::transfer::copy_dir(root, &id).exists());
}

#[tokio::test]
async fn a_graph_without_a_snapshot_is_refused_before_its_writes_stop() {
    let plane = MemoryControlPlane::new();
    let n0 = listening(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let graphs = graphs(&n1);
    // Not initialized.
    let empty = create(&n0, json!({"mode": "source_managed"})).await;
    let error = migrate(&n1.service, &graphs, &empty).await.unwrap_err();
    assert!(
        matches!(&error, MoveError::Refused(reason) if reason.contains("not initialized")),
        "{error}"
    );
    // Desynchronized.
    let id = fed(&n0, 1).await;
    let feeder = Feeder::on(&n0, &id).await;
    assert_eq!(feeder.gap().await.status, StatusCode::OK);
    let error = migrate(&n1.service, &graphs, &id).await.unwrap_err();
    assert!(error.to_string().contains("desynchronized"), "{error}");
    // Both moves were aborted: the graphs stay here, and take writes.
    for graph in [&empty, &id] {
        let record = n1.client.migration(GraphId::new(graph).unwrap()).await;
        assert!(record.unwrap().is_none());
    }
    assert_eq!(feeder.session().await.status, StatusCode::OK);
    // Nothing persisted to move.
    let none = create(
        &n0,
        json!({"mode": "source_managed", "persistence": "none"}),
    )
    .await;
    let error = migrate(&n1.service, &graphs, &none).await.unwrap_err();
    assert!(error.to_string().contains("external/snapshot"), "{error}");
}

/// Opens a move of `id` from n0 to n1, with n0 in cutover at `position`
/// when it is given.
async fn opened(
    n0: &Node,
    n1: &Node,
    id: &str,
    position: Option<u64>,
) -> knotrel_cluster::TransferRequest {
    let (dest, request) = begin(n1, id).await;
    if let Some(position) = position {
        let n0_id = ClusterNodeId::new("n0").unwrap();
        let now = n0.cluster().now();
        let record = dest.record().clone();
        let mut source = SourceMove::suspend(record, &n0_id, CutoverBound::default(), now).unwrap();
        source
            .enter_cutover(&n0.client, CutoverPosition(position), now)
            .await
            .unwrap();
    }
    request
}

/// `method route` for graph `id` on n0's internal listener.
async fn transfer(
    n0: &Node,
    method: &str,
    route: &str,
    id: &str,
    request: &knotrel_cluster::TransferRequest,
) -> (StatusCode, Value) {
    let path = route.replace("{graph_id}", id);
    internal(&n0.internal, method, &path, &presented_headers(request)).await
}

/// The snapshot directory of `id` on `node`, locked as a publication does.
fn lock_snapshots(node: &Node, id: &str) -> crate::snapshot::SnapshotDir {
    let layout = node.config.persistence().unwrap().catalog().layout();
    let path = layout
        .graph(&crate::graphs::graph_id(id).unwrap())
        .snapshots;
    crate::snapshot::SnapshotDir::open_graph(path, id, None).unwrap()
}

#[tokio::test]
async fn the_source_serves_the_image_of_a_recorded_cutover_only() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let image = crate::migration::listener::IMAGE_ROUTE;
    let error = |reply: &(StatusCode, Value)| reply.1["error"]["code"].clone();
    // Copying: no P yet.
    let id = fed(&n0, 1).await;
    let request = opened(&n0, &n1, &id, None).await;
    let reply = transfer(&n0, "GET", image, &id, &request).await;
    assert_eq!(
        (reply.0, error(&reply)),
        (StatusCode::CONFLICT, "move_ended".into())
    );
    // A durable graph moves as its log, not as an image.
    let durable = create(&n0, json!({"mode": "durable"})).await;
    let request = opened(&n0, &n1, &durable, Some(0)).await;
    let reply = transfer(&n0, "GET", image, &durable, &request).await;
    assert_eq!(error(&reply), "graph_not_movable", "{}", reply.1);
    // A graph with nothing persisted does not move at all.
    let none = create(
        &n0,
        json!({"mode": "source_managed", "persistence": "none"}),
    )
    .await;
    let request = opened(&n0, &n1, &none, None).await;
    let cutover = crate::migration::listener::CUTOVER_ROUTE;
    let reply = transfer(&n0, "POST", cutover, &none, &request).await;
    assert_eq!(error(&reply), "graph_not_movable", "{}", reply.1);
    // A snapshot that cannot be read now.
    let other = fed(&n0, 1).await;
    let request = opened(&n0, &n1, &other, Some(1)).await;
    let locked = lock_snapshots(&n0, &other);
    let reply = transfer(&n0, "GET", image, &other, &request).await;
    assert_eq!(error(&reply), "transfer_unavailable", "{}", reply.1);
    drop(locked);
}

#[tokio::test]
async fn a_cutover_snapshot_that_fails_is_taken_again() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let n1 = node(&plane, "n1").await;
    let id = fed(&n0, 1).await;
    let request = opened(&n0, &n1, &id, None).await;
    let cutover = crate::migration::listener::CUTOVER_ROUTE;
    // The snapshot directory is busy: P is not recorded yet.
    let locked = lock_snapshots(&n0, &id);
    let (status, body) = transfer(&n0, "POST", cutover, &id, &request).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    drop(locked);
    // The move's follower takes it once the directory is free.
    eventually(async || transfer(&n0, "POST", cutover, &id, &request).await.0 == StatusCode::OK)
        .await;
    let (_, body) = transfer(&n0, "POST", cutover, &id, &request).await;
    let position: u64 = body["cutover_position"].as_str().unwrap().parse().unwrap();
    let (status, image) = transfer(&n0, "GET", IMAGE_ROUTE, &id, &request).await;
    assert_eq!(status, StatusCode::OK);
    assert!(position > 0);
    assert_eq!(image, Value::Null, "an image is not JSON");
}

#[tokio::test]
async fn a_cutover_snapshot_is_taken_once() {
    let plane = MemoryControlPlane::new();
    let n0 = node(&plane, "n0").await;
    let id = fed(&n0, 1).await;
    let parsed = crate::graphs::graph_id(&id).unwrap();
    let tenant = knotrel_runtime::TenantId::local_default();
    let handle = n0.service.runtime().get(&tenant, &parsed).unwrap();
    let layout = n0.config.persistence().unwrap().catalog().layout();
    let path = layout.graph(&parsed).snapshots;
    let snapshotter = crate::migration::source::Snapshotter::new(n0.service.clone(), handle, path);
    let first = snapshotter.take().await.unwrap();
    // A later attempt to record P answers the same snapshot.
    apply_event_2(&n0, &id).await;
    assert_eq!(snapshotter.take().await, Some(first));
}

/// Applies one more event to `id`, so a new snapshot would differ.
async fn apply_event_2(node: &Node, id: &str) {
    let feeder = Feeder::on(node, id).await;
    let reply = feeder.event(2).await;
    assert_eq!(reply.status, StatusCode::OK, "{}", reply.body);
}

#[tokio::test]
async fn errors_read_as_text() {
    assert_eq!(super::text("refused"), "\"refused\"");
    let task = tokio::spawn(std::future::pending::<()>());
    task.abort();
    let error = task.await.unwrap_err();
    assert!(
        super::stopped::<()>(error)
            .unwrap_err()
            .contains("cancelled")
    );
}
