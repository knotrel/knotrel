//! A backup directory that stops answering, on two nodes that share it
//! (ADR 0054): what uses it fails within the stall limit, and the graphs go
//! on being read, written, moved and deleted, whatever was running.

use std::sync::Arc;
use std::time::Duration;

use knotrel_cluster::MemoryControlPlane;
use knotrel_storage::HangingFs;
use knotrel_storage::backup::BackupStorage;
use serde_json::{Value, json};

use super::cluster_restore_tests::{LINKS, backed_up, serves};
use super::*;
use crate::migration::requests::round;
use crate::migration::test_support::{
    Build, Node, TempDir, create, get_json, link, node_built, post_json,
};

/// Short, but longer than any operation of these tests on a busy machine.
const STALL: Duration = Duration::from_millis(700);

/// The backup directory `dir`, which `outage` can silence.
fn storage_in(dir: &TempDir, outage: &HangingFs, stall: Duration) -> BackupStorage {
    std::fs::create_dir_all(&dir.0).unwrap();
    BackupStorage::hanging(dir.0.clone(), stall, outage)
}

/// Node `name` on the shared directory `dir`, which `outage` can silence for
/// this node.
async fn sharing(
    plane: &MemoryControlPlane,
    name: &str,
    dir: &TempDir,
    outage: &HangingFs,
    stall: Duration,
) -> Node {
    let storage = storage_in(dir, outage, stall);
    let build = Build {
        listening: true,
        keep_lease: true,
        server: Some(Box::new(move |config: crate::ServerConfig| {
            config.with_backup_storage_for_test(storage)
        })),
        ..Build::default()
    };
    node_built(plane, name, build).await
}

fn stalled((status, body): &(StatusCode, Value)) {
    assert_eq!(*status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "unavailable", "{body}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn graphs_go_on_while_everything_that_uses_the_directory_hangs() {
    // Long, so that work held up by the directory could not end before it.
    const STALL: Duration = Duration::from_secs(4);
    let plane = MemoryControlPlane::new();
    let shared = TempDir::new("outage");
    let outage = HangingFs::after(usize::MAX);
    let n0 = Arc::new(sharing(&plane, "n0", &shared, &outage, STALL).await);
    let n1 = sharing(&plane, "n1", &shared, &HangingFs::after(usize::MAX), STALL).await;
    let (id, backup) = backed_up(&n0).await;
    let (other, _) = backed_up(&n0).await;

    // Far more requests than turns: were each to hold a thread, or its
    // graph, the work below would wait for them.
    outage.hang_after(0);
    let mut hanging = tokio::task::JoinSet::new();
    let ask = |hanging: &mut tokio::task::JoinSet<_>, path: String, body: Option<Value>| {
        let n0 = Arc::clone(&n0);
        hanging.spawn(async move {
            match body {
                Some(body) => post_json(&n0.app, &path, body).await,
                None => get_json(&n0.app, &path).await,
            }
        });
    };
    for _ in 0..200 {
        ask(&mut hanging, "/v1/backups".into(), None);
        ask(&mut hanging, format!("/v1/backups/{backup}"), None);
        let restore = format!("/v1/backups/{backup}/restore");
        ask(&mut hanging, restore, Some(json!({})));
    }
    ask(
        &mut hanging,
        format!("/v1/graphs/{id}/backups"),
        Some(json!({})),
    );
    let replace = format!("/v1/graphs/{other}/replace");
    ask(&mut hanging, replace, Some(json!({"backup_id": backup})));
    tokio::time::sleep(Duration::from_millis(200)).await;

    let started = Instant::now();
    for source in LINKS..LINKS + 20 {
        link(&n0, &id, source).await;
        link(&n0, &other, source).await;
    }
    serves(&n0, &id).await;
    let fresh = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &fresh, 1).await;
    // Not one of the requests has ended: the work waited for none of them.
    assert!(hanging.try_join_next().is_none(), "{:?}", started.elapsed());

    let mut refused = 0;
    while let Some(answer) = hanging.join_next().await {
        stalled(&answer.unwrap());
        refused += 1;
    }
    assert_eq!(refused, 602);
    assert!(started.elapsed() < STALL * 6, "{:?}", started.elapsed());

    // Nothing is left held: the graph moves and the other one is deleted,
    // with the directory still silent.
    let path = format!("/v1/cluster/graphs/{id}/move");
    let (status, body) = post_json(&n0.app, &path, json!({"destination": "n1"})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    round(&n1.service, &Graphs::new(&n1.config)).await;
    serves(&n1, &id).await;
    let request = axum::http::Request::delete(format!("/v1/graphs/{other}"))
        .body(axum::body::Body::empty())
        .unwrap();
    let deleted = tower::ServiceExt::oneshot(n0.app.clone(), request).await;
    assert!(deleted.unwrap().status().is_success());

    // The other node, whose mount answers, uses the directory: what the
    // outage cut short is not offered to it.
    let (status, body) = get_json(&n1.app, "/v1/backups").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["backups"].as_array().unwrap().len(), 2, "{body}");
    let restore = format!("/v1/backups/{backup}/restore");
    let (status, body) = post_json(&n1.app, &restore, json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");

    // And the node uses it again once it answers, without a restart.
    outage.answer();
    let deadline = Instant::now();
    let (status, body) = loop {
        let answer = post_json(&n0.app, &restore, json!({})).await;
        if answer.0 == StatusCode::CREATED || deadline.elapsed() > STALL * 10 {
            break answer;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(status, StatusCode::CREATED, "{body}");
}

/// A directory that goes silent at any point of a backup, a restore or a
/// replace leaves the graph writable and with its content.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_outage_midway_leaves_the_graph_as_it_was() {
    let plane = MemoryControlPlane::new();
    let shared = TempDir::new("outage-midway");
    let outage = HangingFs::after(usize::MAX);
    let n0 = sharing(&plane, "n0", &shared, &outage, STALL).await;
    let (id, backup) = backed_up(&n0).await;
    let graphs = |body: &Value| body["graphs"].as_array().unwrap().len();
    let mut link_at = LINKS;
    let (_, before) = get_json(&n0.app, "/v1/graphs").await;
    for steps in [1, 4, 9, 14] {
        for (path, body) in [
            (format!("/v1/graphs/{id}/backups"), json!({})),
            (format!("/v1/backups/{backup}/restore"), json!({})),
            (
                format!("/v1/graphs/{id}/replace"),
                json!({"backup_id": backup}),
            ),
        ] {
            outage.hang_after(steps);
            stalled(&post_json(&n0.app, &path, body).await);
            link(&n0, &id, link_at).await;
            link_at += 1;
            outage.answer();
        }
    }
    let (_, after) = get_json(&n0.app, "/v1/graphs").await;
    assert_eq!(graphs(&before), graphs(&after), "{after}");
    let query = json!({"op": "connected", "source": "0", "target": link_at.to_string()});
    let path = format!("/v1/graphs/{id}/operations");
    let (_, body) = post_json(&n0.app, &path, query).await;
    assert_eq!(body["connected"], true, "{body}");
}

/// Writes that land during a replace are waited for, and the backup is then
/// staged from this node's disk: an outage from that moment on, under the
/// graph's lock, is not noticed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_replace_does_not_read_the_directory_under_the_graphs_lock() {
    let plane = MemoryControlPlane::new();
    let shared = TempDir::new("outage-replace");
    let outage = HangingFs::after(usize::MAX);
    let n0 = Arc::new(sharing(&plane, "n0", &shared, &outage, STALL).await);
    let (id, backup) = backed_up(&n0).await;
    let runtime = tokio::runtime::Handle::current();
    let (node, graph, silence) = (Arc::clone(&n0), id.clone(), outage.clone());
    let mut next = LINKS;
    let locks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = Arc::clone(&locks);
    replace::staged_hook::set(
        &id,
        Box::new(move || {
            runtime.block_on(link(&node, &graph, next));
            next += 1;
            seen.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if next == LINKS + 2 {
                silence.hang_after(0);
            }
        }),
    );
    let path = format!("/v1/graphs/{id}/replace");
    let (status, body) = post_json(&n0.app, &path, json!({"backup_id": backup})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(locks.load(std::sync::atomic::Ordering::Relaxed), 2);
    serves(&n0, &id).await;
    let query = json!({"op": "connected", "source": "0", "target": (LINKS + 1).to_string()});
    let path = format!("/v1/graphs/{id}/operations");
    let (_, body) = post_json(&n0.app, &path, query).await;
    assert_ne!(body["connected"], true, "{body}");
    // The copy went away with the staging directory.
    let layout = n0
        .config
        .persistence()
        .unwrap()
        .catalog()
        .layout()
        .graph(&GraphId::parse(&id).unwrap());
    assert!(!layout.dir.join("set").exists());
    outage.answer();
}

/// A backup goes on after its request timed out, and so does its mark: no
/// second one starts beside it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_backup_whose_request_timed_out_still_holds_its_graph() {
    let plane = MemoryControlPlane::new();
    let shared = TempDir::new("outage-timeout");
    let outage = HangingFs::after(usize::MAX);
    let storage = storage_in(&shared, &outage, Duration::from_secs(60));
    let build = Build {
        server: Some(Box::new(move |config: crate::ServerConfig| {
            config
                .with_backup_storage_for_test(storage)
                .with_request_timeout(Duration::from_millis(500))
                .unwrap()
        })),
        ..Build::default()
    };
    let n0 = node_built(&plane, "n0", build).await;
    let id = create(&n0, json!({"mode": "durable"})).await;
    link(&n0, &id, 1).await;
    let path = format!("/v1/graphs/{id}/backups");
    outage.hang_after(4);
    let (_, body) = post_json(&n0.app, &path, json!({"backup_id": "first"})).await;
    assert_eq!(body["code"], "request_timeout", "{body}");
    let (_, body) = post_json(&n0.app, &path, json!({})).await;
    assert_eq!(body["code"], "backup_in_progress", "{body}");
    outage.answer();
    crate::migration::test_support::eventually(async || {
        let (status, _) = get_json(&n0.app, "/v1/backups/first").await;
        status == StatusCode::OK
    })
    .await;
}
