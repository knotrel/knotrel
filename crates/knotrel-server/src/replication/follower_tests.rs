//! A replica that follows a real leader: the leader's write path, log and
//! rules, and the replica's copy, graph and rules. Only the network between
//! them is missing.

use super::plan_tests::{Running, send, until};
use super::replicated_tests::done;
use super::*;
use crate::replication::commit::Commits;
use crate::replication::follower::{Failure, Followed, Follower};
use knotrel_cluster::Epoch;
use knotrel_storage::transfer::{CopyOptions, ReplicaCopy, TransferSource};
use knotrel_storage::wal::EpochHistory;

/// A leader with a checkpoint at position 1 and a second member, `n2`.
struct Led {
    service: Service,
    commits: Arc<Commits>,
    log: Arc<dyn LogStore>,
    source: TransferSource,
    engine: EngineConfig,
    dir: GraphDir,
}

async fn led(engine: EngineConfig) -> Led {
    let dir = GraphDir::new("led");
    let service = open(&dir, engine, 0);
    done(send(&service, (vec![link(1, 2)], None))).await;
    service.checkpoint(&Target::Default).await.unwrap().unwrap();
    let commits = Commits::for_test(&["n1", "n2"], 1, 1);
    let gate = Arc::clone(&commits);
    let (log, checkpoints) = service
        .graph
        .write_now(|state| {
            let durable = state.durable.as_mut().unwrap();
            durable.replicate_through(Some(gate));
            (Arc::clone(durable.log()), Arc::clone(durable.checkpoints()))
        })
        .unwrap();
    let source = TransferSource::open(DEFAULT_GRAPH_ID, checkpoints, Arc::clone(&log)).unwrap();
    Led {
        service,
        commits,
        log,
        source,
        engine,
        dir,
    }
}

impl Led {
    fn copy_dir(&self) -> PathBuf {
        self.dir.0.join("replica")
    }

    /// The first copy of `n2`.
    fn copy(&mut self) -> ReplicaCopy {
        let mut bytes = Vec::new();
        self.source.write_checkpoint(&mut bytes).unwrap();
        let at = self.source.checkpoint().position;
        let epoch = self.log.epochs().epoch_at(at);
        let options = CopyOptions::default();
        let len = bytes.len() as u64;
        let dir = self.copy_dir();
        ReplicaCopy::receive(dir, DEFAULT_GRAPH_ID, 1, epoch, &bytes[..], len, options).unwrap()
    }

    fn follow(&self, copy: ReplicaCopy, checkpoint_bytes: u64) -> Follower {
        let options = options(checkpoint_bytes);
        Follower::open(copy, Epoch::new(3), settings(self.engine), options, 16).unwrap()
    }

    fn fetch(&self, follower: &mut Follower) -> Result<Followed, Failure> {
        let epochs: EpochHistory = self.log.epochs();
        follower.fetch_for_test("n2", &self.commits, &self.source, &epochs)
    }

    fn write(&self, operations: Vec<Operation>, key: &str) -> Running {
        send(&self.service, (operations, Some(key.into())))
    }

    /// Waits until the leader's log is synced up to `end`.
    async fn synced(&self, end: u64) {
        until(|| self.commits.progress_for_test().0 >= end).await;
    }

    /// The leader's graph and its idempotency window.
    fn image(&self) -> knotrel_storage::LogicalImage {
        self.service
            .graph
            .write_now(|state| {
                let log = state.durable.as_ref().unwrap();
                crate::durable::CheckpointCopy::capture(
                    &state.graph,
                    log.graph_id(),
                    None,
                    log.position(),
                )
            })
            .unwrap()
            .into_image()
            .unwrap()
    }
}

fn at(position: u64) -> CommitPosition {
    CommitPosition::new(position)
}

/// The replica confirms a write, which commits it, and applies it once the
/// next answer says so. In the end it holds the leader's graph.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_confirms_then_applies_what_is_committed() {
    for engine in ENGINES {
        let mut led = led(engine).await;
        let copy = led.copy();
        let mut replica = led.follow(copy, 0);
        for end in 2..8 {
            let write = led.write(vec![link(end, end + 1)], &format!("k{end}"));
            led.synced(end).await;
            // Brings the record, which is not committed yet.
            assert_eq!(led.fetch(&mut replica), Ok(Followed::Records));
            assert_eq!(replica.copy().end(), at(end));
            assert_eq!(replica.applied(), at(end - 1));
            assert!(!write.is_finished());
            // Confirms it, and learns that it is committed.
            assert_eq!(led.fetch(&mut replica), Ok(Followed::Records));
            assert_eq!(replica.applied(), at(end));
            done(write).await;
        }
        assert_eq!(replica.image_for_test(), led.image());
    }
}

/// After a restart the replica shows only what its checkpoint holds, though
/// its log has more, until the leader says again what is committed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_replica_waits_to_learn_what_is_committed() {
    for engine in ENGINES {
        let mut led = led(engine).await;
        let copy = led.copy();
        let mut replica = led.follow(copy, 0);
        let write = led.write(vec![link(2, 3)], "k2");
        led.synced(2).await;
        led.fetch(&mut replica).unwrap();
        drop(replica);

        let options = CopyOptions::default();
        let copy = ReplicaCopy::open(led.copy_dir(), DEFAULT_GRAPH_ID, options)
            .unwrap()
            .unwrap();
        let mut replica = led.follow(copy, 0);
        assert_eq!((replica.applied(), replica.copy().end()), (at(1), at(2)));
        led.fetch(&mut replica).unwrap();
        assert_eq!(replica.applied(), at(2));
        done(write).await;
        assert_eq!(replica.image_for_test(), led.image());
    }
}

/// A checkpoint of the replica holds what is applied, not the records after
/// it, and the replica starts again from it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_checkpoints_only_what_is_committed() {
    let mut led = led(EngineConfig::ClusterForest).await;
    let copy = led.copy();
    let mut replica = led.follow(copy, 1);
    assert_eq!(replica.checkpoint_if_due(None), Ok(None));
    let write = led.write(vec![link(2, 3)], "k2");
    led.synced(2).await;
    led.fetch(&mut replica).unwrap();
    assert_eq!(replica.checkpoint_if_due(None), Ok(None));
    led.fetch(&mut replica).unwrap();
    done(write).await;
    let behind = led.write(vec![link(3, 4)], "k3");
    led.synced(3).await;
    led.fetch(&mut replica).unwrap();
    assert_eq!(replica.checkpoint_if_due(None), Ok(Some(at(2))));
    drop(replica);

    let options = CopyOptions::default();
    let copy = ReplicaCopy::open(led.copy_dir(), DEFAULT_GRAPH_ID, options)
        .unwrap()
        .unwrap();
    let mut replica = led.follow(copy, 0);
    assert_eq!((replica.applied(), replica.copy().end()), (at(2), at(3)));
    led.fetch(&mut replica).unwrap();
    done(behind).await;
    assert_eq!(replica.image_for_test(), led.image());
}

/// Records of a leader that is gone are set aside, never applied. A replica
/// that another copy replaced has to start again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn records_that_were_never_committed_are_not_applied() {
    let mut led = led(EngineConfig::ClusterForest).await;
    let copy = led.copy();
    let lost = knotrel_storage::wal::LogRecord {
        before: at(1),
        after: at(2),
        operations: b"never read".to_vec(),
        idempotency: None,
        outcomes: Vec::new(),
        epoch: 2,
    };
    copy.log().append(&lost).unwrap();
    copy.log().sync().unwrap();
    let mut replica = led.follow(copy, 0);
    assert_eq!((replica.applied(), replica.copy().end()), (at(1), at(2)));
    let write = led.write(vec![link(2, 3)], "k2");
    led.synced(2).await;
    let Ok(Followed::SetAside(aside)) = led.fetch(&mut replica) else {
        panic!("{replica:?}");
    };
    assert_eq!((aside.from, aside.to, aside.records), (at(1), at(2), 1));
    led.fetch(&mut replica).unwrap();
    led.fetch(&mut replica).unwrap();
    done(write).await;
    assert_eq!(replica.image_for_test(), led.image());

    led.commits.observe_for_test(2, &["n1", "n3"]);
    led.commits.start_copy_for_test("n2", 9);
    assert_eq!(led.fetch(&mut replica), Ok(Followed::StartAgain));
    // A later epoch is not this leader's.
    replica.learn_epoch(Epoch::new(4));
    assert_eq!(led.fetch(&mut replica), Err(Failure::Retry("stale".into())));
}

/// A record whose outcome differs from the leader's stops the replica, which
/// keeps its files and never shows the change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_replica_that_gets_another_outcome_stops() {
    let mut led = led(EngineConfig::ClusterForest).await;
    let copy = led.copy();
    // The leader's own log, with a record that its engine never applied.
    let wrong = knotrel_storage::wal::LogRecord {
        before: at(1),
        after: at(2),
        operations: crate::durable::encode_operations(
            crate::durable::RequestKind::Operation,
            &[link(1, 2)],
        ),
        idempotency: None,
        outcomes: crate::durable::encode_outcomes(&[Outcome::Changed { changed: true }]),
        epoch: 3,
    };
    led.log.append(&wrong).unwrap();
    led.log.sync().unwrap();
    let mut replica = led.follow(copy, 0);
    led.commits.synced_for_test(2);
    led.fetch(&mut replica).unwrap();
    let Err(Failure::Stop(error)) = led.fetch(&mut replica) else {
        panic!("the replica goes on");
    };
    assert!(error.contains("record ending at 2"), "{error}");
    assert_eq!((replica.applied(), replica.copy().end()), (at(1), at(2)));
}
