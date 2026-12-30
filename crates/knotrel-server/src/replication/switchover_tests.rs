//! Planned switchovers: nodes with their background tasks, over internal
//! mutual TLS, on the in-memory control plane.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::http::StatusCode;
use knotrel_cluster::{
    ControlPlane as _, CutoverPosition, Drain, MigrationState, MoveRequestState, NewMigration,
    TransferToken,
};
use serde_json::json;

use super::members_tests::Nodes;
use super::network_tests::{IN_SYNC, n, names};
use super::promote::record_epoch;
use super::promote_tests::{copy_of, read, replicated, set_and_epoch};
use crate::migration::test_support::*;

const OK: StatusCode = StatusCode::OK;

/// Connects `source` with the next vertex.
async fn write(app: &axum::Router, id: &str, source: u64) -> StatusCode {
    let path = format!("/v1/graphs/{id}/operations");
    let (source, target) = (source.to_string(), (source + 1).to_string());
    let body = json!({"op": "link", "source": source, "target": target});
    post_json(app, &path, body).await.0
}

async fn owner(nodes: &Nodes) -> String {
    let entry = nodes.plane.connect().graph(nodes.graph()).await;
    entry.unwrap().unwrap().value.owner.as_str().to_owned()
}

async fn move_to(nodes: &Nodes, on: &Node, destination: &str) -> (StatusCode, serde_json::Value) {
    let path = format!("/v1/cluster/graphs/{}/move", nodes.id);
    post_json(&on.app, &path, json!({"destination": destination})).await
}

/// The graph goes to the replica and back while it is written: no write that
/// was acknowledged is lost, and each old leader follows the new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_leader_and_its_replica_change_places_under_writes() {
    let nodes = replicated(IN_SYNC).await;
    let stop = Arc::new(AtomicBool::new(false));
    let writer = {
        let (stop, id) = (Arc::clone(&stop), nodes.id.clone());
        let apps = [nodes.n1.node().app.clone(), nodes.n2.node().app.clone()];
        tokio::spawn(async move {
            let mut written = Vec::new();
            for source in (100..).step_by(10) {
                if stop.load(Ordering::Relaxed) {
                    break;
                }
                for app in &apps {
                    if write(app, &id, source).await == OK {
                        written.push(source);
                        break;
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
            written
        })
    };
    let (_, epoch) = set_and_epoch(&nodes).await;
    for (from, to, name, done) in [
        (&nodes.n1, &nodes.n2, "n2", epoch + 1),
        (&nodes.n2, &nodes.n1, "n1", epoch + 2),
    ] {
        let (status, body) = move_to(&nodes, from.node(), name).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        eventually(async || {
            let (set, epoch) = set_and_epoch(&nodes).await;
            epoch == done && set.in_sync == names(&["n1", "n2"])
        })
        .await;
        assert_eq!(owner(&nodes).await, name);
        eventually(async || from.node().cluster().copies().is_empty()).await;
        // The request and the move's record are gone.
        eventually(async || {
            let plane = nodes.plane.connect();
            plane.move_request(nodes.graph()).await.unwrap().is_none()
                && plane.migration(nodes.graph()).await.unwrap().is_none()
        })
        .await;
        assert_eq!(to.node().cluster().telemetry().writes_lost(), 0);
    }
    stop.store(true, Ordering::Relaxed);
    let written = writer.await.unwrap();
    assert!(written.len() > 5, "{written:?}");
    for source in written {
        let answer = read(&nodes, nodes.n1.node(), source).await;
        assert_eq!(answer, (OK, json!(true)), "write {source}");
    }
}

/// The replica cannot take the graph: the leader goes on, and so does the
/// replica.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_cannot_open_the_graph_leaves_it_with_its_leader() {
    let nodes = replicated(IN_SYNC).await;
    let (_, epoch) = set_and_epoch(&nodes).await;
    // The switchover links the copy's files into a directory of this name.
    let id = knotrel_runtime::GraphId::parse(&nodes.id).unwrap();
    let persistence = nodes.n2.node().config.persistence().unwrap();
    let dir = persistence.catalog().layout().graph(&id).dir;
    std::fs::create_dir_all(dir.parent().unwrap()).unwrap();
    std::fs::write(&dir, b"in the way").unwrap();

    let (status, body) = move_to(&nodes, nodes.n1.node(), "n2").await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    eventually(async || {
        let plane = nodes.plane.connect();
        let request = plane.move_request(nodes.graph()).await.unwrap();
        request.is_some_and(|request| {
            matches!(request.value.state, MoveRequestState::Failed { reason }
                if reason.contains("replica cannot take the graph"))
        })
    })
    .await;
    assert!(!copy_of(&nodes).with_extension("promote").exists());
    eventually(async || write(&nodes.n1.node().app, &nodes.id, 20).await == OK).await;
    nodes.members_are(&["n1", "n2"]).await;
    assert_eq!(set_and_epoch(&nodes).await.1, epoch);
    assert_eq!(owner(&nodes).await, "n1");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drained_node_hands_its_replicated_graphs_over() {
    let nodes = replicated(IN_SYNC).await;
    link(nodes.n1.node(), &nodes.id, 20).await;
    let drain = Drain {
        node: n("n1"),
        force: false,
        requested_at_ms: 0,
    };
    nodes.plane.connect().mark_drain(drain).await.unwrap();
    eventually(async || owner(&nodes).await == "n2").await;
    eventually(async || read(&nodes, nodes.n2.node(), 20).await == (OK, json!(true))).await;
}

/// The node stops after the commit and before the graph is its own: it takes
/// the graph over when it starts again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_switchover_is_finished_after_a_crash() {
    let mut nodes = replicated(IN_SYNC).await;
    link(nodes.n1.node(), &nodes.id, 20).await;
    let (_, epoch) = set_and_epoch(&nodes).await;
    let end = nodes
        .n1
        .node()
        .cluster()
        .leading()
        .get(&nodes.graph())
        .unwrap()
        .status()
        .0
        .commit;
    let copy = copy_of(&nodes);
    nodes.n2.crash().await;

    // What the crashed process and the leader had done.
    let epoch = knotrel_cluster::Epoch::new(epoch);
    record_epoch(&copy, epoch).unwrap();
    let plane = &nodes.n1.node().client;
    let begun = NewMigration {
        graph: nodes.graph(),
        source: n("n1"),
        destination: n("n2"),
        token: TransferToken::from_hex(&"1".repeat(64)).unwrap(),
    };
    let record = plane.begin_migration(begun).await.unwrap();
    let position = CutoverPosition(end.unwrap().get());
    let record = plane
        .enter_cutover(nodes.graph(), record.revision, position)
        .await
        .unwrap();
    let record = plane
        .commit_migration(nodes.graph(), record.revision)
        .await
        .unwrap();
    assert!(matches!(
        record.value.state,
        MigrationState::Committed { .. }
    ));
    plane.release(nodes.graph(), n("n1"), epoch).await.unwrap();

    nodes.n2.restart().await;
    let both = async || {
        let (set, _) = set_and_epoch(&nodes).await;
        set.replicas == names(&["n1"]) && set.in_sync == names(&["n1", "n2"])
    };
    eventually(both).await;
    link(nodes.n2.node(), &nodes.id, 30).await;
    assert_eq!(read(&nodes, nodes.n2.node(), 20).await, (OK, json!(true)));
}
