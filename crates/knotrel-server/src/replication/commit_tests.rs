//! Replicated commits of a durable graph (ADR 0056 decisions 1 to 5), with
//! the real write path and rules; the test plays the replicas and etcd.

use super::plan_tests::{Gate, Running, gated, queue, send, until};
use super::*;
use crate::replication::commit::{Behind, Commits};

struct Replicated {
    service: Service,
    commits: Arc<Commits>,
    log: Arc<Gate>,
    _dir: GraphDir,
}

/// A graph with one edge from before replication, led by `n1` with the given
/// in-sync set.
async fn replicated(engine: EngineConfig, members: &[&str]) -> Replicated {
    let dir = GraphDir::new("replicated");
    let log = Gate::new();
    let limits = GraphLimits::default();
    let service = gated(&dir, Arc::clone(&log) as _, engine, limits, true);
    done(send(&service, (vec![link(1, 2)], None))).await;
    let commits = Commits::for_test(members, 1, 1);
    let gate = Arc::clone(&commits);
    service
        .graph
        .write_now(|state| {
            state
                .durable
                .as_mut()
                .unwrap()
                .replicate_through(Some(gate))
        })
        .unwrap();
    Replicated {
        service,
        commits,
        log,
        _dir: dir,
    }
}

pub(super) async fn done(write: Running) -> ExecutionResult {
    write.await.unwrap().unwrap()
}

fn refused(error: &ServiceError) -> bool {
    matches!(error, ServiceError::Cluster(ClusterRefusal::Unreplicated))
}

fn unconfirmed(error: &ServiceError) -> bool {
    matches!(
        error,
        ServiceError::Cluster(ClusterRefusal::CommitUnconfirmed)
    )
}

impl Replicated {
    fn write(&self, i: u64) -> Running {
        send(&self.service, (vec![link(i, i + 1)], None))
    }

    /// Waits until the leader's log is synced up to `end`.
    async fn synced(&self, end: u64) {
        until(|| self.commits.progress_for_test().0 >= end).await;
    }

    fn confirm(&self, node: &str, end: u64) {
        self.commits.confirm_for_test(node, &*self.log, end);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_is_shown_and_answered_once_every_member_has_it() {
    for engine in ENGINES {
        let graph = replicated(engine, &["n1", "n2", "n3"]).await;
        let write = graph.write(2);
        graph.synced(2).await;
        // Written together with the epoch of its leader.
        assert_eq!(graph.log.epochs().last_epoch(), 3);
        assert!(!is_connected(&graph.service, 1, 3).await);
        graph.confirm("n2", 2);
        // The next writes join the group after this one.
        let group = queue(
            &graph.service,
            (3..6).map(|i| (vec![link(i, i + 1)], None)).collect(),
        )
        .await;
        assert!(!is_connected(&graph.service, 1, 3).await);
        assert_eq!(graph.commits.progress_for_test(), (2, Some(1)));
        graph.confirm("n3", 2);
        assert_eq!(done(write).await.metadata.state_version, "2");
        assert!(is_connected(&graph.service, 1, 3).await);
        graph.synced(5).await;
        graph.confirm("n2", 5);
        graph.confirm("n3", 5);
        for write in group {
            done(write).await;
        }
        assert_eq!(graph.commits.progress_for_test(), (5, Some(5)));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_blocked_commit_refuses_writes_serves_reads_and_ends_with_a_member() {
    for engine in ENGINES {
        let graph = replicated(engine, &["n1", "n2"]).await;
        let write = send(&graph.service, (vec![link(2, 3)], Some("k".into())));
        graph.synced(2).await;
        let behind = queue(&graph.service, vec![(vec![link(3, 4)], None)]).await;
        // n2 leaves: nobody but the leader is in sync.
        graph.commits.observe_for_test(2, &["n1"]);
        for write in behind {
            assert!(refused(&write.await.unwrap().unwrap_err()));
        }
        assert!(refused(&graph.write(4).await.unwrap().unwrap_err()));
        assert!(is_connected(&graph.service, 1, 2).await);
        assert!(!is_connected(&graph.service, 1, 3).await);
        assert!(!write.is_finished());
        let (behind, blocked) = graph.commits.behind_for_test("n2");
        assert!(blocked && behind.time > Duration::ZERO);

        graph.confirm("n3", 2);
        let (behind, _) = graph.commits.behind_for_test("n3");
        assert_eq!(behind, Behind::default(), "it lacks nothing");
        graph.commits.add_for_test("n3");
        assert!(!write.is_finished(), "etcd has not confirmed n3");
        graph.commits.observe_for_test(3, &["n1", "n3"]);
        done(write).await;
        assert!(!graph.commits.behind_for_test("n3").1);
        assert!(is_connected(&graph.service, 1, 3).await);
        // The refused writes left nothing, and a retry finds its answer.
        let retry = send(&graph.service, (vec![link(2, 3)], Some("k".into())));
        assert_eq!(done(retry).await.metadata.state_version, "2");
        assert_eq!(graph.log.durable_position(), CommitPosition::new(2));

        // With no commit in progress, writes are refused at once.
        graph.commits.observe_for_test(4, &["n1"]);
        assert!(refused(&graph.write(4).await.unwrap().unwrap_err()));
        assert!(is_connected(&graph.service, 1, 3).await);
        assert_eq!(graph.log.durable_position(), CommitPosition::new(2));
    }
}

/// The records count from what the replica confirmed, and the time from when it
/// last had everything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_lag_of_a_replica_is_what_it_lacks() {
    let graph = replicated(ENGINES[0], &["n1", "n2"]).await;
    let lag = |node: &str| graph.commits.behind_for_test(node).0;
    assert_eq!(lag("n2").records, 0, "not heard of yet");
    graph.confirm("n2", 1);
    assert_eq!(lag("n2"), Behind::default());
    let pause = Duration::from_millis(20);
    tokio::time::sleep(pause).await;
    graph.commits.synced_for_test(4);
    assert_eq!(lag("n2").records, 3);
    assert!(lag("n2").time >= pause);
}

/// A batch with both a mutation and a query holds the lock until its commit:
/// reads wait, and are refused once the commit is blocked (decision 3).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_that_cannot_be_planned_holds_reads_until_it_commits() {
    for engine in ENGINES {
        let graph = replicated(engine, &["n1", "n2"]).await;
        let operations = vec![link(2, 3), connected(1, 3)];
        let write = send(&graph.service, (operations, None));
        graph.synced(2).await;
        let query = send(&graph.service, (vec![connected(1, 3)], None));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!query.is_finished());
        graph.confirm("n2", 2);
        done(write).await;
        done(query).await;

        let write = send(&graph.service, (vec![link(3, 4), connected(1, 4)], None));
        graph.synced(3).await;
        graph.commits.observe_for_test(2, &["n1"]);
        tokio::time::sleep(Duration::from_millis(100)).await;
        let query = send(&graph.service, (vec![connected(1, 4)], None));
        assert!(refused(&query.await.unwrap().unwrap_err()));
        graph.commits.observe_for_test(3, &["n1", "n2"]);
        graph.confirm("n2", 3);
        done(write).await;
        assert!(is_connected(&graph.service, 1, 4).await);
    }
}

/// A node that stops leading answers "unknown" for what it had synced, never
/// shows it, and serves nothing until the graph is recovered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_that_ends_with_its_leader_is_unconfirmed() {
    for engine in ENGINES {
        for planned in [true, false] {
            let graph = replicated(engine, &["n1", "n2"]).await;
            let mut operations = vec![link(2, 3)];
            if !planned {
                operations.push(connected(1, 3));
            }
            let write = send(&graph.service, (operations, None));
            graph.synced(2).await;
            graph.commits.end();
            // Too late: this leader commits nothing any more.
            graph.confirm("n2", 2);
            assert!(unconfirmed(&write.await.unwrap().unwrap_err()));
            assert_eq!(graph.commits.progress_for_test(), (2, Some(1)));
            assert!(graph.service.graph.is_failed());
            let query = send(&graph.service, (vec![connected(1, 2)], None));
            assert!(query.await.unwrap().is_err());
            assert_eq!(graph.log.durable_position(), CommitPosition::new(2));
        }
    }
}

/// A new leader whose log goes further than what it knows to be committed
/// takes no write until all of it is committed again (decision 5).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_in_doubt_takes_no_write() {
    let graph = replicated(EngineConfig::ClusterForest, &["n1", "n2"]).await;
    let doubt = Commits::for_test(&["n1", "n2"], 1, 0);
    let gate = Arc::clone(&doubt);
    graph
        .service
        .graph
        .write_now(|state| {
            state
                .durable
                .as_mut()
                .unwrap()
                .replicate_through(Some(gate))
        })
        .unwrap();
    assert!(refused(&graph.write(2).await.unwrap().unwrap_err()));
    doubt.confirm_for_test("n2", &*graph.log, 1);
    assert_eq!(doubt.progress_for_test(), (1, Some(1)));
    let write = graph.write(2);
    until(|| doubt.progress_for_test().0 == 2).await;
    doubt.confirm_for_test("n2", &*graph.log, 2);
    done(write).await;
}
