//! A replica of one graph at run time: its copy on disk, the graph in memory,
//! and the rules of [`Replica`] between them.
//!
//! Everything here blocks on the disk or the processor: call it off the async
//! threads. One task owns the value.

use knotrel_cluster::{ClusterNodeId, Epoch};
use knotrel_runtime::{DurableLog, DurableOptions, DurableStores, GraphSync, Reservation};
use knotrel_storage::checkpoint::CheckpointStore;
use knotrel_storage::transfer::{ReplicaCopy, TransferError};
use knotrel_storage::wal::{CommitPosition, LogRecord, LogStore, SetAside, WalError};
use std::sync::Arc;
use std::time::Instant;

use super::CopyId;
use super::leader::Fetch;
use super::memory::{Memory, Shared};
use super::replica::{Answer, FetchId, Replica, Step};
use crate::graph::ServiceGraph;
use crate::snapshot::GraphSettings;

/// What a [`Follower`] did with an answer.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Followed {
    /// The records are synced, and those known to be committed are applied.
    /// Fetch again.
    Records,
    /// The records that the leader does not have are out of the log, in a
    /// file of their own. Fetch again.
    SetAside(SetAside),
    /// The copy cannot go on: ask the leader for a new one.
    StartAgain,
    /// The answer belongs to an earlier fetch.
    Ignored,
}

/// Why a [`Follower`] did not do what an answer asks. Its files are kept.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Failure {
    /// The copy or its leader broke a rule: going on could lose committed
    /// records, or show wrong ones.
    Stop(String),
    /// The leader does not have records that this copy knows to be committed.
    Refused {
        /// Up to where the two logs agree.
        to: CommitPosition,
        reason: String,
    },
    /// Damaged records, or a disk error: open the copy again from its files.
    Retry(String),
}

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let (Self::Stop(reason) | Self::Retry(reason) | Self::Refused { reason, .. }) = self;
        f.write_str(reason)
    }
}

/// A graph that follows its leader.
///
/// It shows and checkpoints only records that the leader said are committed.
/// The records after them are on disk, ready to be confirmed, applied, or set
/// aside.
///
/// Without room in memory it goes on storing the log, which is all that a
/// confirmation needs, and takes no checkpoint. The graph is built from the
/// copy once there is room.
pub(crate) struct Follower {
    copy: ReplicaCopy,
    rules: Replica,
    build: Build,
    hot: Shared,
    /// What the graph took when it was last in memory, or its size on disk.
    size: u64,
}

/// What a replica's graph is built with.
pub(crate) struct Build {
    pub(crate) settings: GraphSettings,
    pub(crate) options: DurableOptions,
    pub(crate) dedup_capacity: usize,
    pub(crate) memory: Memory,
}

/// A replica's graph in memory.
pub(crate) struct Hot {
    graph: ServiceGraph,
    sync: GraphSync,
    /// At the position of `graph`, which may be before the end of the log.
    log: DurableLog,
    room: Reservation,
    changed: Instant,
}

impl Hot {
    /// When a record was last applied.
    pub(super) fn changed(&self) -> Instant {
        self.changed
    }

    /// The bytes counted for the graph; 0 without budgets.
    pub(super) fn reserved(&self) -> u64 {
        self.room.bytes()
    }

    /// What the graph and its windows take, as for a graph that this node
    /// leads.
    fn bytes(&self) -> u64 {
        let windows = self.sync.dedup().allocated_bytes();
        let windows = windows.saturating_add(self.log.window().allocated_bytes());
        self.graph.allocated_bytes().saturating_add(windows)
    }

    /// Reserves what `record` can add. Whether there was room.
    fn has_room(&mut self, record: &LogRecord, overhead: u64) -> Result<bool, String> {
        let (_, operations) = crate::durable::decode_operations(&record.operations)?;
        let engine = self
            .graph
            .growth_bound(&crate::service::batch_ops(&operations));
        let window = record.idempotency.as_ref().map_or(0, |stamp| {
            let outcomes = crate::durable::outcomes_bound(operations.len());
            let (key, digest) = (stamp.key.len(), stamp.request_digest.len());
            let window = self.log.window();
            window.insert_bound(key as u64, digest as u64, outcomes)
        });
        let growth = engine.bytes().saturating_add(window);
        let after = self.bytes().saturating_add(overhead).saturating_add(growth);
        Ok(growth == 0 || self.room.grow_to(after).is_ok())
    }
}

impl std::fmt::Debug for Follower {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Follower")
            .field("copy", &self.copy)
            .field("rules", &self.rules)
            .field("applied", &self.applied())
            .finish_non_exhaustive()
    }
}

impl Follower {
    /// Follows with `copy`, just received or opened after a restart, whose
    /// graph is built now if there is room for it. `epoch` is the graph's
    /// epoch as the catalog has it.
    ///
    /// # Errors
    ///
    /// The reason, if the copy cannot be restored.
    pub(crate) fn open(copy: ReplicaCopy, epoch: Epoch, build: Build) -> Result<Self, String> {
        let checkpoints = copy.checkpoints().checkpoints();
        let checkpoints = checkpoints.map_err(|error| error.to_string())?;
        let newest = checkpoints.iter().max_by_key(|info| info.position);
        let newest = newest.ok_or("the copy has no checkpoint")?;
        let mut follower = Self {
            rules: Replica::new(epoch, copy.end(), newest.position),
            size: crate::residency::restore_estimate(newest.snapshot.size_bytes),
            copy,
            build,
            hot: Shared::default(),
        };
        follower.warm()?;
        Ok(follower)
    }

    /// Builds the graph if it is not in memory and there is room.
    fn warm(&mut self) -> Result<(), String> {
        let mut hot = self.hot.lock();
        if hot.is_some() {
            return Ok(());
        }
        let memory = &self.build.memory;
        let Some(room) = memory.reserve(self.size.saturating_add(memory.overhead)) else {
            return Ok(());
        };
        let log = Arc::clone(self.copy.log());
        let opened = crate::durable::open_committed(
            DurableStores {
                graph_id: log.graph_id().to_owned(),
                log,
                checkpoints: Arc::clone(self.copy.checkpoints()) as _,
                options: self.build.options,
            },
            self.build.settings,
            self.build.dedup_capacity,
        )?;
        let mut built = Hot {
            graph: opened.graph,
            sync: opened.sync,
            log: opened.log,
            room,
            changed: Instant::now(),
        };
        self.size = built.bytes();
        let whole = self.size.saturating_add(memory.overhead);
        // Larger than its files: next time that much is asked for at once.
        if built.room.grow_to(whole).is_ok() {
            built.room.settle(whole);
            *hot = Some(built);
        }
        Ok(())
    }

    /// The copy, whose end and epochs a fetch carries.
    pub(crate) fn copy(&self) -> &ReplicaCopy {
        &self.copy
    }

    /// The graph in memory, for the one who evicts it.
    pub(crate) fn hot(&self) -> &Shared {
        &self.hot
    }

    /// The position of the graph in memory; `None` while it is not there.
    pub(crate) fn applied(&self) -> Option<CommitPosition> {
        self.hot.lock().as_ref().map(|hot| hot.log.position())
    }

    /// Up to where the copy's log is known to be committed.
    pub(super) fn committed(&self) -> CommitPosition {
        self.rules.applicable()
    }

    /// See [`Replica::learn_epoch`].
    pub(crate) fn learn_epoch(&mut self, epoch: Epoch) {
        self.rules.learn_epoch(epoch);
    }

    /// Starts a fetch of the node `node`: what to send, with the commit
    /// position known here. See [`Replica::start_fetch`].
    pub(super) fn start_fetch(&mut self, node: &ClusterNodeId) -> (FetchId, Fetch, CommitPosition) {
        let id = self.rules.start_fetch();
        let fetch = Fetch {
            node: node.clone(),
            epoch: self.rules.epoch(),
            copy: CopyId(self.copy.copy_id()),
            end: self.copy.end(),
            epochs: self.copy.log().epochs(),
        };
        (id, fetch, self.rules.commit())
    }

    /// Does what the answer to the fetch `id` asks. `records` is the chunk
    /// that came with [`Answer::Records`], empty otherwise.
    ///
    /// # Errors
    ///
    /// See [`Failure`].
    pub(super) fn receive(
        &mut self,
        id: FetchId,
        answer: Answer,
        records: &[u8],
    ) -> Result<Followed, Failure> {
        let retry = |error: TransferError| Failure::Retry(error.to_string());
        let step = self.rules.accept(id, answer);
        let step = step.map_err(|refused| Failure::Refused {
            to: refused.to,
            reason: format!(
                "the leader goes back to position {}, before the committed position {}",
                refused.to, refused.commit
            ),
        })?;
        match step {
            Step::Ignore => Ok(Followed::Ignored),
            Step::StartAgain => Ok(Followed::StartAgain),
            Step::Append => {
                let received = self.copy.receive_records(records, records.len() as u64);
                // Also after an error: the records before the damage count.
                self.rules.synced(self.copy.end());
                self.apply()?;
                received.map_err(retry)?;
                Ok(Followed::Records)
            }
            Step::SetAside(position) => {
                let aside = self.copy.set_aside_after(position);
                let aside = aside.map_err(retry)?;
                self.rules.set_aside(position);
                // Never `None`: the leader answers so only if the logs differ.
                Ok(aside.map_or(Followed::Records, Followed::SetAside))
            }
        }
    }

    /// Applies the records known to be committed, each checked against the
    /// outcome that the leader logged. It stops at a record without room: the
    /// next answer tries it again.
    fn apply(&mut self) -> Result<(), Failure> {
        self.warm().map_err(Failure::Retry)?;
        let until = self.rules.applicable();
        let mut hot = self.hot.lock();
        let Some(hot) = hot.as_mut().filter(|hot| hot.log.position() < until) else {
            return Ok(());
        };
        let overhead = self.build.memory.overhead;
        let from = hot.log.position();
        let mut apply = |record: &LogRecord| -> Result<bool, String> {
            if !hot.has_room(record, overhead)? {
                return Ok(false);
            }
            let position = hot.log.position();
            let reached = crate::durable::replay(&mut hot.graph, &mut hot.sync, position, record)?;
            if reached != record.after {
                return Err(format!("the record gives position {reached}"));
            }
            hot.log.adopt(record).map_err(|error| error.to_string())?;
            hot.changed = Instant::now();
            Ok(true)
        };
        let mut failure = None;
        let mut done = false;
        let read = self.copy.log().read_from(from, &mut |record| {
            done = record.after > until;
            if !done {
                match apply(&record) {
                    Ok(applied) => done = !applied,
                    Err(reason) => {
                        failure = Some(format!("record ending at {}: {reason}", record.after));
                    }
                }
            }
            if done || failure.is_some() {
                return Err(WalError::InvalidRecord("end of the replay".into()));
            }
            Ok(())
        });
        self.size = hot.bytes();
        hot.room.settle(self.size.saturating_add(overhead));
        match (failure, read) {
            (Some(failure), _) => Err(Failure::Stop(failure)),
            (None, Err(error)) if !done => Err(Failure::Retry(error.to_string())),
            _ => Ok(()),
        }
    }

    /// Takes a checkpoint if the log has grown enough, which also frees the
    /// records before it. Returns its position.
    ///
    /// # Errors
    ///
    /// The reason. The replica goes on; a later checkpoint may succeed.
    pub(crate) fn checkpoint_if_due(
        &self,
        tenant: Option<&str>,
    ) -> Result<Option<CommitPosition>, String> {
        let hot = self.hot.lock();
        let Some(hot) = hot.as_ref().filter(|hot| hot.log.checkpoint_due()) else {
            return Ok(None);
        };
        let Some(ticket) = hot.log.begin_checkpoint() else {
            return Ok(None);
        };
        let position = ticket.position();
        let id = hot.log.graph_id();
        let copy = crate::durable::CheckpointCopy::capture(&hot.graph, id, tenant, position);
        let image = copy.into_image().map_err(|error| error.to_string())?;
        ticket.publish(&image).map_err(|error| error.to_string())?;
        Ok(Some(position))
    }
}

#[cfg(test)]
impl Follower {
    /// The graph in memory, as a checkpoint would hold it.
    pub(crate) fn image_for_test(&self) -> knotrel_storage::LogicalImage {
        let hot = self.hot.lock();
        let hot = hot.as_ref().unwrap();
        let (id, position) = (hot.log.graph_id(), hot.log.position());
        crate::durable::CheckpointCopy::capture(&hot.graph, id, None, position)
            .into_image()
            .unwrap()
    }

    /// One fetch of the node `node` answered by the leader `commits` from
    /// `source`, as the network will carry it.
    pub(crate) fn fetch_for_test(
        &mut self,
        node: &str,
        commits: &super::commit::Commits,
        source: &knotrel_storage::transfer::TransferSource,
        epochs: &knotrel_storage::wal::EpochHistory,
    ) -> Result<Followed, Failure> {
        use super::leader::FetchDecision;
        let (id, fetch, _) = self.start_fetch(&ClusterNodeId::new(node).unwrap());
        let mut records = Vec::new();
        let answer = match commits.fetch(epochs, &fetch) {
            FetchDecision::Records => {
                source
                    .write_records(fetch.end, None, u64::MAX, &mut records)
                    .unwrap();
                let commit = commits.progress().borrow().commit;
                Answer::Records { commit }
            }
            FetchDecision::Diverged(to) => Answer::Diverged(to),
            FetchDecision::NewCopy => Answer::NewCopy,
            FetchDecision::Stale => return Err(Failure::Retry("stale".into())),
        };
        self.receive(id, answer, &records)
    }
}
