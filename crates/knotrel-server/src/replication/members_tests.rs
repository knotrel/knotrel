//! The in-sync set as the leader keeps it: when a replica joins or leaves, and
//! what a graph answers meanwhile and after a restart of its leader. Nodes
//! with their background tasks, over internal mutual TLS, on the in-memory
//! control plane.

use std::collections::BTreeSet;
use std::time::Duration;

use axum::http::StatusCode;
use knotrel_cluster::{
    ClusterNodeId, ControlPlane as _, GraphId, MemoryControlPlane, ReplicaAck, Revision,
};
use knotrel_storage::wal::CommitPosition;
use serde_json::{Value, json};

use super::commit::Commits;
use super::leader::{FetchDecision, InSyncSet};
use super::members::{Start, lead};
use super::network_tests::{IN_SYNC, change_at, n, names};
use super::{AckLevel, CopyId, leader};
use crate::ReplicationLimits;
use crate::cluster::audit::{Kind, Outcome};
use crate::migration::test_support::*;

// ----- When a change is asked for -------------------------------------------

/// A short lag.
const SHORT: Duration = Duration::from_millis(60);

fn fetch(commits: &Commits, node: &str, end: u64) {
    let epochs = knotrel_storage::wal::EpochHistory::new(CommitPosition::new(0), 3);
    let fetch = leader::Fetch {
        node: n(node),
        epoch: commits.epoch(),
        copy: CopyId(1),
        end: CommitPosition::new(end),
        epochs: epochs.clone(),
    };
    assert_eq!(commits.fetch(&epochs, &fetch), FetchDecision::Records);
}

/// The change asked for: the node, and whether it joins.
fn next(commits: &Commits) -> Option<(String, bool)> {
    next_within(commits, SHORT)
}

/// As [`next`], for members that may lag for `lag`.
fn next_within(commits: &Commits, lag: Duration) -> Option<(String, bool)> {
    let change = commits.next_change(&names(&["n2", "n3"]), lag)?;
    Some((change.node.as_str().to_owned(), change.joins))
}

fn settle(commits: &Commits, revision: u64, members: &[&str]) {
    commits.observe(InSyncSet {
        revision: Revision::new(revision),
        members: names(members),
    });
}

#[test]
fn a_replica_joins_when_it_has_everything_and_leaves_when_it_lags() {
    let commits = Commits::for_test(&["n1"], 4, 4);
    assert_eq!(next(&commits), None, "no replica has been heard");
    fetch(&commits, "n2", 3);
    assert_eq!(next(&commits), None, "n2 is behind");
    fetch(&commits, "n2", 4);
    let joins = Some(("n2".to_owned(), true));
    assert_eq!(next(&commits), joins);
    // Without an answer the same change is sent again.
    assert_eq!(next(&commits), joins);
    settle(&commits, 2, &["n1", "n2"]);
    assert_eq!(next(&commits), None);

    std::thread::sleep(SHORT * 2);
    // Time in which this node refused fetches does not count.
    commits.restart_lag();
    assert_eq!(next(&commits), None);
    std::thread::sleep(SHORT * 2);
    assert_eq!(next(&commits), Some(("n2".to_owned(), false)));
    settle(&commits, 3, &["n1"]);
    // It has the whole log, which does not grow, but it is not heard.
    assert_eq!(next(&commits), None);
    fetch(&commits, "n2", 4);
    assert_eq!(next(&commits), joins);
    commits.end();
    assert_eq!(next(&commits), None);
}

/// Under constant writes a replica never has the newest record when it asks.
///
/// The writes go on for longer than `LAG`, and the pause between two of them
/// is far shorter: a busy machine may sleep for much longer than it was asked.
#[test]
fn a_member_that_keeps_up_with_constant_writes_stays() {
    const LAG: Duration = Duration::from_secs(2);
    const PAUSE: Duration = Duration::from_millis(250);
    let commits = Commits::for_test(&["n1", "n2"], 4, 4);
    fetch(&commits, "n2", 4);
    for end in 5..15 {
        std::thread::sleep(PAUSE);
        commits.synced_for_test(end);
        fetch(&commits, "n2", end - 1);
        assert_eq!(next_within(&commits, LAG), None, "at {end}");
    }
    // One that stays at the same position does not keep up.
    for end in 15..25 {
        std::thread::sleep(PAUSE);
        commits.synced_for_test(end);
        fetch(&commits, "n2", 14);
    }
    let leaves = Some(("n2".to_owned(), false));
    assert_eq!(next_within(&commits, LAG), leaves);
}

/// The same replica also joins, at level `leader`, where everything synced is
/// committed at once.
#[test]
fn a_replica_that_keeps_up_with_constant_writes_joins_at_level_leader() {
    let commits = Commits::for_test(&["n1"], 4, 4);
    let alone = InSyncSet {
        revision: Revision::new(2),
        members: names(&["n1"]),
    };
    commits.observe_setting(alone, Some(AckLevel::Leader));
    commits.synced_for_test(5);
    fetch(&commits, "n2", 3);
    assert_eq!(next(&commits), None, "n2 has not kept up yet");
    commits.synced_for_test(6);
    fetch(&commits, "n2", 5);
    assert_eq!(next(&commits), Some(("n2".to_owned(), true)));
}

#[test]
fn a_member_that_lost_its_copy_leaves_at_once() {
    let commits = Commits::for_test(&["n1", "n2", "n3"], 4, 4);
    fetch(&commits, "n2", 4);
    fetch(&commits, "n3", 4);
    assert!(commits.start_copy(&n("n3"), CopyId(2)).is_err());
    assert_eq!(next(&commits), Some(("n3".to_owned(), false)));
    settle(&commits, 2, &["n1", "n2"]);
    assert!(commits.start_copy(&n("n3"), CopyId(2)).is_ok());
    assert_eq!(next(&commits), None);
}

// ----- Nodes ----------------------------------------------------------------

pub(super) fn build(name: &'static str) -> Build {
    Build {
        listening: true,
        background: true,
        mutual: Some(Mutual::node(name)),
        server: Some(Box::new(|config| {
            config.with_request_timeout(Duration::from_secs(3)).unwrap()
        })),
        settings: Some(Box::new(|settings| {
            let limits = ReplicationLimits {
                lag_timeout: Duration::from_secs(2),
                max_lag: Duration::from_secs(1),
                ..ReplicationLimits::default()
            };
            settings.with_replication_limits(limits).unwrap()
        })),
        ..Build::default()
    }
}

pub(super) struct Nodes {
    pub(super) plane: MemoryControlPlane,
    pub(super) n1: Process,
    pub(super) n2: Process,
    pub(super) id: String,
}

impl Nodes {
    /// `n1` leads a durable graph with two writes, replicated on `n2` at
    /// level `ack`.
    async fn new(ack: ReplicaAck) -> Self {
        let nodes = Self::unreplicated().await;
        let graph = nodes.graph();
        let entry = change_at(nodes.n1.node(), &graph, Some(&["n2"]), &["n1"], ack).await;
        let service = nodes.n1.node().service.clone();
        let led = async move {
            let cluster = service.cluster().unwrap();
            lead(&service, cluster, &entry, Start::Enabled).await
        };
        // In the process, so that its tasks end with a crash.
        nodes.n1.spawn(led).await.unwrap().unwrap();
        nodes
    }

    /// `n1` owns a durable graph with two writes and no replica.
    pub(super) async fn unreplicated() -> Self {
        let plane = MemoryControlPlane::with_layout2();
        let n1 = Process::start(&plane, "n1", || build("n1")).await;
        let n2 = Process::start(&plane, "n2", || build("n2")).await;
        let id = create(n1.node(), json!({"mode": "durable"})).await;
        link(n1.node(), &id, 0).await;
        link(n1.node(), &id, 10).await;
        Self { plane, n1, n2, id }
    }

    pub(super) fn graph(&self) -> GraphId {
        GraphId::new(&*self.id).unwrap()
    }

    async fn members(&self) -> BTreeSet<ClusterNodeId> {
        let entry = self.plane.connect().graph(self.graph()).await;
        let set = entry.unwrap().unwrap().value.replica_set;
        set.unwrap().in_sync
    }

    /// Waits until `members` are in sync, also for the graph's owner.
    pub(super) async fn members_are(&self, members: &[&str]) {
        eventually(async || self.members().await == names(members)).await;
        let entry = self.plane.connect().graph(self.graph()).await;
        // The other one may not be running.
        let second = entry.unwrap().unwrap().value.owner.as_str() == "n2";
        let owner = if second { &self.n2 } else { &self.n1 };
        self.members_on(owner.node(), members).await;
    }

    /// Waits until `members` are in sync for `owner`, which learns of a new one
    /// just after the catalog has it, and may refuse writes until then.
    pub(super) async fn members_on(&self, owner: &Node, members: &[&str]) {
        let cluster = owner.cluster();
        let mut others = names(members);
        others.remove(cluster.node_id());
        let known = async || {
            let led = cluster.leading().get(&self.graph());
            led.is_some_and(|led| led.status().0.in_sync == others)
        };
        eventually(known).await;
    }

    /// How many `event`s `n1` wrote as applied.
    pub(super) fn audited(&self, event: Kind) -> u64 {
        let telemetry = self.n1.node().cluster().telemetry();
        telemetry.audit_events(event, Outcome::Applied)
    }

    /// The status and code of a write on `n1`.
    pub(super) async fn write(&self, source: u64) -> (StatusCode, Value) {
        let path = format!("/v1/graphs/{}/operations", self.id);
        let target = (source + 1).to_string();
        let body = json!({"op": "link", "source": source.to_string(), "target": target});
        let (status, body) = post_json(&self.n1.node().app, &path, body).await;
        (status, body["code"].clone())
    }

    /// Whether `source` is connected with the next vertex, as `n1` answers.
    pub(super) async fn read(&self, source: u64) -> (StatusCode, Value) {
        let path = format!("/v1/graphs/{}/operations", self.id);
        let target = (source + 1).to_string();
        let body = json!({"op": "connected", "source": source.to_string(), "target": target});
        let (status, body) = post_json(&self.n1.node().app, &path, body).await;
        if status == StatusCode::OK {
            (status, body["connected"].clone())
        } else {
            (status, body["code"].clone())
        }
    }
}

impl Drop for Nodes {
    /// A failed test must not leave a write that waits for ever.
    fn drop(&mut self) {
        if std::thread::panicking()
            && let Some(node) = self.n1.running()
        {
            node.cluster().leading().remove(&self.graph());
        }
    }
}

/// The set follows the replica; without it nothing commits, and reads go on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_set_follows_a_replica_that_stops_and_returns() {
    let ok = (StatusCode::OK, json!(true));
    let refused = |code: &str| (StatusCode::SERVICE_UNAVAILABLE, json!(code));
    let mut nodes = Nodes::new(IN_SYNC).await;
    nodes.members_are(&["n1", "n2"]).await;
    link(nodes.n1.node(), &nodes.id, 20).await;

    nodes.n2.crash().await;
    // Written here and not there: its caller cannot know.
    assert_eq!(nodes.write(30).await, refused("commit_unconfirmed"));
    nodes.members_are(&["n1"]).await;
    assert_eq!(nodes.audited(Kind::ReplicaJoin), 1);
    assert_eq!(nodes.audited(Kind::ReplicaLeave), 1);
    eventually(async || nodes.write(40).await == refused("replication_unavailable")).await;
    assert_eq!(nodes.read(20).await, ok);
    let unknown = (StatusCode::NOT_FOUND, json!("unknown_node"));
    assert_eq!(nodes.read(30).await, unknown);

    nodes.n2.restart().await;
    nodes.members_are(&["n1", "n2"]).await;
    // The write that waited is committed now.
    eventually(async || nodes.read(30).await == ok).await;
    link(nodes.n1.node(), &nodes.id, 50).await;
}

/// At level `leader` a commit waits for no replica, but writes stop while no
/// replica has the newest ones for too long.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn at_level_leader_writes_stop_when_the_replicas_are_far_behind() {
    let mut nodes = Nodes::new(ReplicaAck::Leader).await;
    nodes.members_are(&["n1", "n2"]).await;
    nodes.n2.crash().await;
    link(nodes.n1.node(), &nodes.id, 20).await;
    let lagging = (
        StatusCode::SERVICE_UNAVAILABLE,
        json!("replication_lagging"),
    );
    eventually(async || nodes.write(30).await == lagging).await;
    assert_eq!(nodes.read(20).await, (StatusCode::OK, json!(true)));
    // One event for the period, not one per refused write.
    assert_eq!(nodes.write(30).await, lagging);
    eventually(async || nodes.audited(Kind::ReplicationLag) == 1).await;
    assert_eq!(nodes.audited(Kind::ReplicationLagEnd), 0);

    nodes.n2.restart().await;
    eventually(async || nodes.write(40).await.0 == StatusCode::OK).await;
    eventually(async || nodes.audited(Kind::ReplicationLagEnd) == 1).await;
    assert_eq!(nodes.audited(Kind::ReplicationLag), 1);
}

/// A restarted leader does not know which of its last writes were committed:
/// it answers nothing until its replica has them all.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_leader_serves_once_its_log_is_committed() {
    let ok = (StatusCode::OK, json!(true));
    let mut nodes = Nodes::new(IN_SYNC).await;
    nodes.members_are(&["n1", "n2"]).await;
    link(nodes.n1.node(), &nodes.id, 20).await;
    nodes.n2.crash().await;
    nodes.n1.crash().await;

    nodes.n1.restart().await;
    let unavailable = (
        StatusCode::SERVICE_UNAVAILABLE,
        json!("replication_unavailable"),
    );
    eventually(async || nodes.read(20).await == unavailable).await;
    let leading = nodes.n1.node().cluster().leading().clone();
    eventually(async || leading.get(&nodes.graph()).is_some()).await;
    assert!(leading.get(&nodes.graph()).unwrap().commits().in_doubt());
    assert_eq!(nodes.read(20).await, unavailable);
    drop(leading);

    nodes.n2.restart().await;
    eventually(async || nodes.read(20).await == ok).await;
    link(nodes.n1.node(), &nodes.id, 30).await;
    assert_eq!(nodes.read(30).await, ok);
}

/// A leader that loses its claim while a write waits for a replica does not
/// know whether the write counts. Once it has the claim again it reads the
/// graph from its files, and the replica's return settles the write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_graph_that_failed_in_a_commit_is_served_again() {
    let ok = (StatusCode::OK, json!(true));
    let mut nodes = Nodes::new(IN_SYNC).await;
    nodes.members_are(&["n1", "n2"]).await;
    nodes.n2.crash().await;
    let plane = nodes.plane.connect();
    let epoch = async || {
        plane
            .graph(nodes.graph())
            .await
            .unwrap()
            .unwrap()
            .value
            .epoch
    };
    let before = epoch().await;
    let lost = async {
        tokio::time::sleep(Duration::from_millis(300)).await;
        let node = plane.node(n("n1")).await.unwrap().unwrap();
        plane.revoke_lease(node.value.lease).await.unwrap();
    };
    let ((status, code), ()) = tokio::join!(nodes.write(20), lost);
    assert_eq!(
        (status, code),
        (StatusCode::SERVICE_UNAVAILABLE, json!("commit_unconfirmed"))
    );
    let service = nodes.n1.node().service.clone();
    let failed = || {
        let id = crate::graphs::graph_id(&nodes.id).unwrap();
        let tenant = knotrel_runtime::TenantId::local_default();
        service.runtime().get(&tenant, &id).unwrap().is_failed()
    };
    eventually(async || epoch().await > before && !failed()).await;
    assert_ne!(nodes.read(20).await, ok, "no other copy has it yet");
    drop(service);

    nodes.n2.restart().await;
    eventually(async || nodes.read(20).await == ok).await;
    assert_eq!(nodes.read(10).await, ok);
    link(nodes.n1.node(), &nodes.id, 30).await;
    assert_eq!(nodes.read(30).await, ok);
}

/// A write that waits for a replica does not keep a deleted graph.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replicated_graph_can_be_deleted() {
    let mut nodes = Nodes::new(IN_SYNC).await;
    nodes.members_are(&["n1", "n2"]).await;
    nodes.n2.crash().await;
    let (status, code) = nodes.write(20).await;
    assert_eq!(
        (status, code),
        (StatusCode::SERVICE_UNAVAILABLE, json!("commit_unconfirmed"))
    );
    let path = format!("/v1/graphs/{}", nodes.id);
    let reply = send(nodes.n1.node(), "DELETE", &path, None, None).await;
    assert!(reply.status.is_success(), "{:?}", reply.body);
    let gone = async || {
        let entry = nodes.plane.connect().graph(nodes.graph()).await;
        entry.unwrap().is_none()
    };
    eventually(gone).await;
    let leading = nodes.n1.node().cluster().leading();
    assert!(leading.get(&nodes.graph()).is_none());
}
