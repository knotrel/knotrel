//! Two nodes that share a backup directory on a real network file system
//! (ADR 0054). Run by `scripts/nfs-backup-check.sh`, which exports a
//! directory over NFS, mounts it twice with separate caches, one mount per
//! node, and passes:
//!
//! - `KNOTREL_TEST_NFS_MOUNTS`: the two mount points, separated by `:`;
//! - `KNOTREL_TEST_NFS_CONTROL`: a program that cuts the server off with the
//!   argument `stop` and connects it again with `start`.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use knotrel_cluster::MemoryControlPlane;
use knotrel_storage::backup::verify_backup;
use serde_json::{Value, json};

use super::cluster_restore_tests::{LINKS, backed_up, serves};
use super::*;
use crate::migration::requests::round;
use crate::migration::test_support::{Build, Node, create, get_json, link, node_built, post_json};

const STALL: Duration = Duration::from_secs(4);

/// A directory of the export named `name`, through each mount.
fn mounts(name: &str) -> [PathBuf; 2] {
    let mounts = std::env::var("KNOTREL_TEST_NFS_MOUNTS").expect("set by nfs-backup-check.sh");
    let (first, second) = mounts.split_once(':').unwrap();
    std::fs::create_dir_all(PathBuf::from(first).join(name)).unwrap();
    [first, second].map(|mount| PathBuf::from(mount).join(name))
}

/// Cuts the NFS server off until dropped.
struct Outage(String);

impl Outage {
    fn begin() -> Self {
        let control = std::env::var("KNOTREL_TEST_NFS_CONTROL").unwrap();
        let outage = Self(control);
        outage.run("stop");
        outage
    }

    fn run(&self, action: &str) {
        let status = std::process::Command::new(&self.0).arg(action).status();
        assert!(status.unwrap().success(), "{action}");
    }
}

impl Drop for Outage {
    fn drop(&mut self) {
        self.run("start");
    }
}

async fn on_mount(plane: &MemoryControlPlane, name: &str, dir: PathBuf) -> Node {
    let build = Build {
        listening: true,
        keep_lease: true,
        settings: Some(Box::new(
            crate::ClusterSettings::with_backup_discovery_for_test,
        )),
        server: Some(Box::new(move |config: crate::ServerConfig| {
            config
                .with_backup_stall_timeout(STALL)
                .unwrap()
                .with_backup_dir(dir)
                .unwrap()
        })),
        ..Build::default()
    };
    node_built(plane, name, build).await
}

async fn move_to_n1(n0: &Node, n1: &Node, id: &str) {
    let path = format!("/v1/cluster/graphs/{id}/move");
    let (status, body) = post_json(&n0.app, &path, json!({"destination": "n1"})).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    round(&n1.service, &Graphs::new(&n1.config)).await;
    serves(n1, id).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs an NFS server: scripts/nfs-backup-check.sh"]
async fn nfs_backups_follow_a_moved_graph() {
    let plane = MemoryControlPlane::new();
    let [m0, m1] = mounts("moved");
    let n0 = on_mount(&plane, "n0", m0).await;
    let n1 = on_mount(&plane, "n1", m1).await;
    // Both have the empty directory in their caches.
    for node in [&n0, &n1] {
        let (status, body) = get_json(&node.app, "/v1/backups").await;
        assert_eq!((status, &body["backups"]), (StatusCode::OK, &json!([])));
    }
    let (id, backup) = backed_up(&n0).await;
    link(&n0, &id, LINKS).await;
    move_to_n1(&n0, &n1, &id).await;

    // By name at once; in a listing within the attribute cache's time.
    let (status, body) = get_json(&n1.app, &format!("/v1/backups/{backup}")).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let path = format!("/v1/backups?scope=cluster&graph_id={id}");
    let started = Instant::now();
    let body = loop {
        let (_, body) = get_json(&n1.app, &path).await;
        let whole = body["backups"][0]["nodes"] == json!(["n0", "n1"]);
        if whole || started.elapsed() > Duration::from_secs(70) {
            break body;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert_eq!(body["backups"].as_array().unwrap().len(), 1, "{body}");
    assert_eq!(body["backups"][0]["nodes"], json!(["n0", "n1"]), "{body}");
    println!("listed by the other node after {:?}", started.elapsed());

    let restore = format!("/v1/backups/{backup}/restore");
    let (status, body) = post_json(&n1.app, &restore, json!({})).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    serves(&n1, body["id"].as_str().unwrap()).await;
    let replace = format!("/v1/graphs/{id}/replace");
    let (status, body) = post_json(&n1.app, &replace, json!({"backup_id": backup})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    serves(&n1, &id).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs an NFS server: scripts/nfs-backup-check.sh"]
async fn nfs_concurrent_backups_have_one_winner_and_are_listed_whole() {
    const ROUNDS: usize = 25;
    let plane = MemoryControlPlane::new();
    let [m0, m1] = mounts("concurrent");
    let n0 = Arc::new(on_mount(&plane, "n0", m0.clone()).await);
    let n1 = Arc::new(on_mount(&plane, "n1", m1.clone()).await);
    let mut graphs = Vec::new();
    for node in [&n0, &n1] {
        let id = create(node, json!({"mode": "durable"})).await;
        for source in 0..50 {
            link(node, &id, source).await;
        }
        graphs.push(id);
    }
    let done = Arc::new(AtomicBool::new(false));
    let verified = Arc::new([AtomicUsize::new(0), AtomicUsize::new(0)]);
    // Each mount is read while the other writes: what is there is whole.
    let readers: Vec<_> = [m0.clone(), m1]
        .into_iter()
        .enumerate()
        .map(|(reader, dir)| {
            let (done, verified) = (Arc::clone(&done), Arc::clone(&verified));
            std::thread::spawn(move || {
                let storage = BackupStorage::new(dir.clone(), Duration::from_secs(30));
                while !done.load(Ordering::Relaxed) {
                    for found in storage.list(&|_| true).unwrap() {
                        let set = dir.join(&found.manifest.backup_id);
                        verify_backup(&set, &ImageLimits::default()).unwrap();
                        verified[reader].fetch_add(1, Ordering::Relaxed);
                    }
                }
            })
        })
        .collect();
    // A mount may list the directory from its attribute cache for up to a
    // minute: write on until both readers have seen a set.
    let started = Instant::now();
    let unseen = || verified.iter().any(|n| n.load(Ordering::Relaxed) == 0);
    let mut rounds = 0;
    while rounds < ROUNDS || (unseen() && started.elapsed() < Duration::from_secs(70)) {
        if rounds >= ROUNDS {
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let round = rounds;
        rounds += 1;
        let paths = graphs.iter().map(|id| format!("/v1/graphs/{id}/backups"));
        let paths: Vec<_> = paths.collect();
        let body = json!({"backup_id": format!("same-{round}")});
        let ((s0, b0), (s1, b1)) = tokio::join!(
            post_json(&n0.app, &paths[0], body.clone()),
            post_json(&n1.app, &paths[1], body.clone())
        );
        let mut statuses = [s0, s1];
        statuses.sort();
        assert_eq!(
            statuses,
            [StatusCode::CREATED, StatusCode::CONFLICT],
            "{b0} {b1}"
        );
        let refused = if s0 == StatusCode::CONFLICT { &b0 } else { &b1 };
        assert_eq!(refused["code"], "backup_exists", "{refused}");
    }
    done.store(true, Ordering::Relaxed);
    for reader in readers {
        reader.join().unwrap();
    }
    println!("verified {verified:?} sets in {rounds} rounds of writing");
    assert!(!unseen(), "{verified:?}");
    let storage = BackupStorage::new(m0, Duration::from_secs(30));
    // The last set may be the other mount's, and so listed late as well.
    let started = Instant::now();
    let listed = loop {
        let listed = storage.list(&|_| true).unwrap().len();
        if listed >= rounds || started.elapsed() > Duration::from_secs(70) {
            break listed;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert_eq!(listed, rounds);
}

/// Sends a request to `node` in a task of its own.
fn ask(
    asked: &mut tokio::task::JoinSet<(StatusCode, Value)>,
    node: &Arc<Node>,
    path: String,
    body: Option<Value>,
) {
    let node = Arc::clone(node);
    asked.spawn(async move {
        match body {
            Some(body) => post_json(&node.app, &path, body).await,
            None => get_json(&node.app, &path).await,
        }
    });
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs an NFS server: scripts/nfs-backup-check.sh"]
async fn nfs_outage_does_not_reach_the_graphs() {
    let plane = MemoryControlPlane::new();
    let [m0, m1] = mounts("outage");
    let n0 = Arc::new(on_mount(&plane, "n0", m0.clone()).await);
    let n1 = on_mount(&plane, "n1", m1).await;
    let (id, backup) = backed_up(&n0).await;
    let (other, other_backup) = backed_up(&n0).await;

    let outage = Outage::begin();
    let started = Instant::now();
    let mut asked = tokio::task::JoinSet::new();
    let restore = format!("/v1/backups/{backup}/restore");
    for _ in 0..50 {
        ask(&mut asked, &n0, "/v1/backups".into(), None);
        ask(&mut asked, &n0, restore.clone(), Some(json!({})));
    }
    let named = json!({"backup_id": "during-outage"});
    ask(
        &mut asked,
        &n0,
        format!("/v1/graphs/{id}/backups"),
        Some(named),
    );
    let replace = json!({"backup_id": other_backup});
    ask(
        &mut asked,
        &n0,
        format!("/v1/graphs/{other}/replace"),
        Some(replace),
    );
    // The hang is real: nothing has answered, and the graphs work.
    tokio::time::sleep(STALL / 4).await;
    let working = Instant::now();
    for source in LINKS..LINKS + 20 {
        link(&n0, &id, source).await;
        link(&n0, &other, source).await;
    }
    serves(&n0, &id).await;
    let worked = working.elapsed();
    assert!(asked.try_join_next().is_none(), "{worked:?}");
    while let Some(answer) = asked.join_next().await {
        let (status, body) = answer.unwrap();
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
        assert_eq!(body["code"], "unavailable", "{body}");
    }
    let released = started.elapsed();
    assert!(released >= STALL && released < STALL * 6, "{released:?}");
    println!("graph work took {worked:?}; every request had ended after {released:?}");
    // A node that starts now does not wait for the directory.
    let error = resolve_share(m0.join("new"), Duration::from_secs(1)).unwrap_err();
    assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
    move_to_n1(&n0, &n1, &id).await;
    drop(outage);

    // Both nodes use it again without a restart, and the backup that was
    // cut short is either whole or not there.
    for node in [&*n0, &n1] {
        let started = Instant::now();
        loop {
            let (status, body) = post_json(&node.app, &restore, json!({})).await;
            if status == StatusCode::CREATED {
                break;
            }
            assert!(started.elapsed() < Duration::from_secs(90), "{body}");
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        println!("restored again {:?} after the outage", started.elapsed());
    }
    let storage = BackupStorage::new(m0.clone(), Duration::from_secs(30));
    for found in storage.list(&|_| true).unwrap() {
        let set = m0.join(&found.manifest.backup_id);
        verify_backup(&set, &ImageLimits::default()).unwrap();
    }
}
