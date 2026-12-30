//! Two nodes that replicate a graph over internal mutual TLS, on the
//! in-memory control plane: the leader's routes, the replica's tasks and the
//! catalog between them. What changes the in-sync set is done by hand.

use std::collections::BTreeSet;
use std::sync::Arc;

use axum::http::StatusCode;
use knotrel_cluster::{
    CatalogEntry, ClusterNodeId, ControlPlane, GraphId, MemoryControlPlane, ReplicaAck, ReplicaSet,
    ReplicaSetChange, Versioned,
};
use knotrel_storage::transfer::{CopyOptions, ReplicaCopy};
use knotrel_storage::wal::{CommitPosition, EpochHistory, LogRecord, LogStore};
use serde_json::{Value, json};

use super::commit::Commits;
use super::follow::Following;
use super::leader::{Fetch, InSyncSet, Leader};
use super::serve::{COPY_ROUTE, FETCH_ROUTE, Led};
use super::wire::{CopyBody, FetchBody, Head, path};
use super::{AckLevel, CopyId};
use crate::migration::test_support::*;

pub(super) fn n(name: &str) -> ClusterNodeId {
    ClusterNodeId::new(name).unwrap()
}

pub(super) fn names(nodes: &[&str]) -> BTreeSet<ClusterNodeId> {
    nodes.iter().map(|name| n(name)).collect()
}

async fn mutual(plane: &MemoryControlPlane, name: &'static str) -> Node {
    let build = Build {
        listening: true,
        keep_lease: true,
        mutual: Some(Mutual::node(name)),
        ..Build::default()
    };
    node_built(plane, name, build).await
}

/// `n1` leads a durable graph with two writes; `n2` is a replica that is not
/// in sync yet; `n3` is another node.
struct Cluster {
    n1: Node,
    n2: Node,
    n3: Node,
    graph: GraphId,
    led: Arc<Led>,
    commits: Arc<Commits>,
    log: Arc<dyn LogStore>,
    following: tokio::task::JoinHandle<()>,
}

impl Cluster {
    async fn new() -> Self {
        let plane = MemoryControlPlane::with_layout2();
        let n1 = mutual(&plane, "n1").await;
        let n2 = mutual(&plane, "n2").await;
        let n3 = mutual(&plane, "n3").await;
        let id = create(&n1, json!({"mode": "durable"})).await;
        link(&n1, &id, 0).await;
        link(&n1, &id, 10).await;
        let graph = GraphId::new(&*id).unwrap();
        let entry = change(&n1, &graph, Some(&["n2"]), &["n1"]).await;

        let local = crate::graphs::graph_id(&id).unwrap();
        let tenant = crate::cluster::runtime_tenant(&entry.value.tenant);
        let handle = n1.service.runtime().get(&tenant, &local).unwrap();
        let (commits, stores) = handle
            .write_now(|state| {
                let end = state.durable.as_ref().unwrap().position();
                let level = AckLevel::InSync { min_in_sync: 2 };
                let epoch = entry.value.epoch;
                let leader = Leader::new(n("n1"), epoch, level, in_sync(&entry), end, end);
                let commits = Arc::new(Commits::new(epoch, leader, end));
                let gate = Arc::clone(&commits);
                let log = state.durable.as_mut().unwrap();
                log.replicate_through(Some(gate));
                (commits, state.durable_stores().unwrap())
            })
            .unwrap();
        let log = Arc::clone(&stores.0);
        let led = Arc::new(Led::new(Arc::clone(&commits), handle, stores, 1));
        led.set_replicas(entry.value.replica_set.as_ref());
        n1.cluster()
            .leading()
            .insert(graph.clone(), Arc::clone(&led));
        let following = follow(&n2);
        Self {
            n1,
            n2,
            n3,
            graph,
            led,
            commits,
            log,
            following,
        }
    }

    /// Waits until `n2` has all of the leader's log, and makes it a member.
    async fn join(&self) {
        eventually(async || self.commits.add(&n("n2")).is_ok()).await;
        let entry = change(&self.n1, &self.graph, Some(&["n2"]), &["n1", "n2"]).await;
        self.commits.observe(in_sync(&entry));
    }

    /// Takes `n2` out of the in-sync set; it stays a replica.
    async fn leave(&self) {
        let entry = change(&self.n1, &self.graph, Some(&["n2"]), &["n1"]).await;
        self.commits.observe(in_sync(&entry));
    }

    fn copy_dir(&self) -> std::path::PathBuf {
        let persistence = self.n2.config.persistence().unwrap();
        let root = persistence.catalog().layout().root();
        root.join("replicas").join(self.graph.as_str())
    }

    /// Stops the replica's tasks and opens its copy.
    async fn stop(&mut self) -> ReplicaCopy {
        self.following.abort();
        let mut copy = None;
        eventually(async || {
            let opened =
                ReplicaCopy::open(self.copy_dir(), self.graph.as_str(), CopyOptions::default());
            copy = opened.ok().flatten();
            copy.is_some()
        })
        .await;
        copy.unwrap()
    }

    /// What `node` gets on `route`, over its own connection.
    async fn ask(&self, node: &Node, route: &str, body: Value) -> (StatusCode, Vec<u8>) {
        let url = registered(&self.n1, "n1").await;
        let client = node.cluster().internal_client();
        let mut channel = client
            .open(&client.peer(&n("n1"), &url).unwrap())
            .await
            .unwrap();
        let path = path(route, &self.graph);
        let body = body.to_string().into();
        let answer = channel.send("POST", &path, &[], body, 1 << 20).await;
        let (status, body) = answer.unwrap();
        (status, body.to_vec())
    }

    async fn refusal(&self, node: &Node, route: &str, body: Value) -> (StatusCode, String) {
        let (status, body) = self.ask(node, route, body).await;
        let body: Value = serde_json::from_slice(&body).unwrap();
        (status, body["error"]["code"].as_str().unwrap().to_owned())
    }

    fn copy_body(&self, node: &str, epoch: u64) -> Value {
        let body = CopyBody::new(&n(node), knotrel_cluster::Epoch::new(epoch), CopyId(5));
        serde_json::to_value(body).unwrap()
    }
}

impl Drop for Cluster {
    /// A failed test must not leave a write that waits for ever.
    fn drop(&mut self) {
        self.commits.end();
    }
}

fn follow(node: &Node) -> tokio::task::JoinHandle<()> {
    let following = Following::new(&node.service, &node.config).unwrap();
    tokio::spawn(following.run())
}

async fn registered(node: &Node, name: &str) -> String {
    let registration = node.client.node(n(name)).await.unwrap().unwrap();
    registration.value.internal_url
}

fn in_sync(entry: &Versioned<CatalogEntry>) -> InSyncSet {
    InSyncSet {
        revision: entry.revision,
        members: entry.value.replica_set.as_ref().unwrap().in_sync.clone(),
    }
}

pub(super) const IN_SYNC: ReplicaAck = ReplicaAck::InSync { min_in_sync: 2 };

/// [`change_at`] level `in_sync`.
async fn change(
    n1: &Node,
    graph: &GraphId,
    replicas: Option<&[&str]>,
    in_sync: &[&str],
) -> Versioned<CatalogEntry> {
    change_at(n1, graph, replicas, in_sync, IN_SYNC).await
}

/// Writes the graph's replica set, as its leader `n1` does.
pub(super) async fn change_at(
    n1: &Node,
    graph: &GraphId,
    replicas: Option<&[&str]>,
    in_sync: &[&str],
    ack: ReplicaAck,
) -> Versioned<CatalogEntry> {
    let entry = n1.client.graph(graph.clone()).await.unwrap().unwrap();
    let set = replicas.map(|replicas| ReplicaSet {
        leaving: BTreeSet::new(),
        replicas: names(replicas),
        in_sync: names(in_sync),
        ack,
        epoch: entry.value.epoch,
    });
    let change = ReplicaSetChange {
        graph: graph.clone(),
        leader: n("n1"),
        epoch: entry.value.epoch,
        expected: entry.revision,
        set,
    };
    n1.client.set_replicas(change).await.unwrap()
}

/// The records of `log` after `from`.
fn records(log: &dyn LogStore, from: CommitPosition) -> Vec<LogRecord> {
    let mut records = Vec::new();
    log.read_from(from, &mut |record| {
        records.push(record);
        Ok(())
    })
    .unwrap();
    records
}

/// A write of the leader is answered once the replica has it on disk; the
/// replica's log then holds the same records, before and after a restart.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_commit_over_the_network() {
    let mut cluster = Cluster::new().await;
    cluster.join().await;
    let id = cluster.graph.as_str().to_owned();
    for source in [20, 30, 40] {
        link(&cluster.n1, &id, source).await;
    }
    let copy = cluster.stop().await;
    let from = copy.log().first_position();
    assert_eq!(copy.end(), CommitPosition::new(5));
    assert_eq!(
        records(copy.log().as_ref(), from),
        records(cluster.log.as_ref(), from)
    );
    let copy_id = copy.copy_id();
    drop(copy);

    // The replica restarts with the same copy, and a write waits for it.
    let write = {
        let app = cluster.n1.app.clone();
        let path = format!("/v1/graphs/{id}/operations");
        let body = json!({"op": "link", "source": "50", "target": "51"});
        tokio::spawn(async move { post_json(&app, &path, body).await })
    };
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(!write.is_finished());
    cluster.following = follow(&cluster.n2);
    assert_eq!(write.await.unwrap().0, StatusCode::OK);
    let copy = cluster.stop().await;
    assert_eq!((copy.copy_id(), copy.end().get()), (copy_id, 6));
}

/// The certificate must identify the node, the node must be a replica, and
/// the epoch must be the leader's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_a_replica_reads_the_graph() {
    let cluster = Cluster::new().await;
    cluster.following.abort();
    let epoch = cluster.commits.epoch().get();
    let fetch = |node: &str, epoch| {
        let fetch = Fetch {
            node: n(node),
            epoch: knotrel_cluster::Epoch::new(epoch),
            copy: CopyId(5),
            end: CommitPosition::new(0),
            epochs: EpochHistory::new(CommitPosition::new(0), 0),
        };
        serde_json::to_value(FetchBody::new(&fetch, CommitPosition::new(0), None)).unwrap()
    };
    let (n2, n3) = (&cluster.n2, &cluster.n3);
    let refused = (StatusCode::FORBIDDEN, "replica_refused".to_owned());
    let stale = (StatusCode::CONFLICT, "not_leading".to_owned());
    let invalid = (
        StatusCode::BAD_REQUEST,
        "invalid_replica_request".to_owned(),
    );
    for (route, body) in [
        (FETCH_ROUTE, &fetch as &dyn Fn(&str, u64) -> Value),
        (COPY_ROUTE, &|node, epoch| cluster.copy_body(node, epoch)),
    ] {
        // Not a replica, and another node's name.
        assert_eq!(cluster.refusal(n3, route, body("n3", epoch)).await, refused);
        assert_eq!(cluster.refusal(n3, route, body("n2", epoch)).await, refused);
        let next = body("n2", epoch + 1);
        assert_eq!(cluster.refusal(n2, route, next).await, stale);
        assert_eq!(cluster.refusal(n2, route, json!({})).await, invalid);
        // Without a certificate, as in plain HTTP.
        let path = path(route, &cluster.graph);
        let (status, _) = post_json(&cluster.n1.internal, &path, body("n2", epoch)).await;
        assert_eq!(status, StatusCode::FORBIDDEN);
    }
    // A copy, then the records after it.
    let body = cluster.copy_body("n2", epoch);
    let (status, body) = cluster.ask(n2, COPY_ROUTE, body).await;
    assert_eq!(status, StatusCode::OK);
    let (head, _) = Head::split(&body).unwrap();
    assert!(
        matches!(head, Head::Checkpoint { position: 2, .. }),
        "{head:?}"
    );
    // A removed replica is refused at once, whatever the catalog cache says.
    cluster.led.set_replicas(None);
    let body = cluster.copy_body("n2", epoch);
    assert_eq!(cluster.refusal(n2, COPY_ROUTE, body).await, refused);
    // A graph that this node no longer leads.
    cluster.n1.cluster().leading().remove(&cluster.graph);
    assert_eq!(
        cluster.refusal(n2, FETCH_ROUTE, fetch("n2", epoch)).await,
        stale
    );
}

/// A member that lost its copy gets a new one only after it left the set:
/// commits may count on the old one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_copy_is_replaced_once_the_node_is_no_member() {
    let mut cluster = Cluster::new().await;
    cluster.join().await;
    let old = cluster.stop().await.copy_id();
    std::fs::remove_dir_all(cluster.copy_dir()).unwrap();
    let epoch = cluster.commits.epoch().get();
    let body = cluster.copy_body("n2", epoch);
    let kept = (StatusCode::CONFLICT, "replica_in_sync".to_owned());
    assert_eq!(cluster.refusal(&cluster.n2, COPY_ROUTE, body).await, kept);

    cluster.following = follow(&cluster.n2);
    cluster.leave().await;
    cluster.join().await;
    link(&cluster.n1, cluster.graph.as_str(), 20).await;
    let copy = cluster.stop().await;
    assert_ne!(copy.copy_id(), old);
    assert_eq!(copy.end().get(), 3);
}

/// The log keeps what a replica still needs, and nothing for one that left.
/// The node deletes its copy when it is no replica, now or at its next start.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_replica_deletes_its_copy() {
    let mut cluster = Cluster::new().await;
    cluster.join().await;
    let at = |position| vec![CommitPosition::new(position)];
    eventually(async || cluster.log.holds() == at(2)).await;
    link(&cluster.n1, cluster.graph.as_str(), 20).await;
    eventually(async || cluster.log.holds() == at(3)).await;

    cluster.following.abort();
    drop(cluster.stop().await);
    change(&cluster.n1, &cluster.graph, None, &[]).await;
    cluster.led.set_replicas(None);
    assert!(cluster.log.holds().is_empty());
    assert!(cluster.copy_dir().exists());
    cluster.following = follow(&cluster.n2);
    eventually(async || !cluster.copy_dir().exists()).await;

    // Added again, it starts a new copy; then it is told while it runs.
    let entry = change(&cluster.n1, &cluster.graph, Some(&["n2"]), &["n1"]).await;
    cluster.commits.observe(in_sync(&entry));
    cluster.led.set_replicas(entry.value.replica_set.as_ref());
    eventually(async || cluster.copy_dir().exists()).await;
    change(&cluster.n1, &cluster.graph, None, &[]).await;
    eventually(async || !cluster.copy_dir().exists()).await;
}

/// TLS does not check a certificate again on an open connection, so a
/// replica stops using one when its own certificates are reloaded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_connection_ends_with_its_certificates() {
    use crate::internal::tls::{Reload, TlsFiles, test_certs::pem};
    let dir = TempDir::new("replica-rotation");
    std::fs::create_dir_all(&dir.0).unwrap();
    let place = |from: &str, to: &str| std::fs::copy(pem(from), dir.0.join(to)).unwrap();
    place("ca", "ca.pem");
    place("n2", "cert.pem");
    place("n2-key", "key.pem");
    let files = TlsFiles {
        ca: dir.0.join("ca.pem"),
        cert: dir.0.join("cert.pem"),
        key: dir.0.join("key.pem"),
    };
    let plane = MemoryControlPlane::with_layout2();
    let n1 = mutual(&plane, "n1").await;
    let build = Build {
        listening: true,
        mutual: Some(Mutual {
            files,
            host: "n2.knotrel.test",
        }),
        ..Build::default()
    };
    let n2 = node_built(&plane, "n2", build).await;
    let client = n2.cluster().internal_client();
    let peer = client.peer(&n("n1"), &registered(&n1, "n1").await).unwrap();
    let mut channel = client.open(&peer).await.unwrap();
    // Several requests on one connection.
    for _ in 0..2 {
        let answer = channel.send("GET", "/none", &[], "".into(), 1024).await;
        assert_eq!(answer.unwrap().0, StatusCode::NOT_FOUND);
    }
    assert!(channel.is_current());
    place("n2-rotated", "cert.pem");
    place("n2-rotated-key", "key.pem");
    let tls = n2.cluster().internal_tls().unwrap();
    assert_eq!(tls.reload(), Reload::Applied);
    assert!(!channel.is_current());
    assert!(client.open(&peer).await.unwrap().is_current());
}
