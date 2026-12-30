//! A replica of one graph at run time: its copy on disk, the graph in memory,
//! and the rules of [`Replica`] between them.
//!
//! Everything here blocks on the disk or the processor: call it off the async
//! threads. One task owns the value.

use knotrel_cluster::{ClusterNodeId, Epoch};
use knotrel_runtime::{DurableLog, DurableOptions, DurableStores, GraphSync};
use knotrel_storage::transfer::{ReplicaCopy, TransferError};
use knotrel_storage::wal::{CommitPosition, LogRecord, LogStore, SetAside, WalError};

use super::CopyId;
use super::leader::Fetch;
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
    /// Damaged records, or a disk error: open the copy again from its files.
    Retry(String),
}

/// A graph that follows its leader.
///
/// It shows and checkpoints only records that the leader said are committed.
/// The records after them are on disk, ready to be confirmed, applied, or set
/// aside.
pub(crate) struct Follower {
    copy: ReplicaCopy,
    rules: Replica,
    graph: ServiceGraph,
    sync: GraphSync,
    /// At the position of `graph`, which may be before the end of the log.
    log: DurableLog,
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
    /// Builds the graph of `copy`, just received or opened after a restart.
    /// `epoch` is the graph's epoch as the catalog has it.
    ///
    /// # Errors
    ///
    /// The reason, if the copy cannot be restored with these `settings`.
    pub(crate) fn open(
        copy: ReplicaCopy,
        epoch: Epoch,
        settings: GraphSettings,
        options: DurableOptions,
        dedup_capacity: usize,
    ) -> Result<Self, String> {
        let log = std::sync::Arc::clone(copy.log());
        let opened = crate::durable::open_committed(
            DurableStores {
                graph_id: log.graph_id().to_owned(),
                log,
                checkpoints: std::sync::Arc::clone(copy.checkpoints()) as _,
                options,
            },
            settings,
            dedup_capacity,
        )?;
        Ok(Self {
            rules: Replica::new(epoch, copy.end(), opened.report.position),
            copy,
            graph: opened.graph,
            sync: opened.sync,
            log: opened.log,
        })
    }

    /// The copy, whose end and epochs a fetch carries.
    pub(crate) fn copy(&self) -> &ReplicaCopy {
        &self.copy
    }

    /// The position of the graph in memory.
    pub(crate) fn applied(&self) -> CommitPosition {
        self.log.position()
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
        let step = self.rules.accept(id, answer).map_err(|refused| {
            Failure::Stop(format!(
                "the leader goes back to position {}, before the committed position {}",
                refused.to, refused.commit
            ))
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
    /// outcome that the leader logged.
    fn apply(&mut self) -> Result<(), Failure> {
        let until = self.rules.applicable();
        let applied = self.applied();
        if applied >= until {
            return Ok(());
        }
        let (graph, sync, log) = (&mut self.graph, &mut self.sync, &mut self.log);
        let mut apply = |record: &LogRecord| -> Result<(), String> {
            let reached = crate::durable::replay(graph, sync, log.position(), record)?;
            if reached != record.after {
                return Err(format!("the record gives position {reached}"));
            }
            log.adopt(record).map_err(|error| error.to_string())
        };
        let mut failure = None;
        let mut done = false;
        let read = self.copy.log().read_from(applied, &mut |record| {
            done = record.after > until;
            if !done && let Err(reason) = apply(&record) {
                failure = Some(format!("record ending at {}: {reason}", record.after));
            }
            if done || failure.is_some() {
                return Err(WalError::InvalidRecord("end of the replay".into()));
            }
            Ok(())
        });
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
        if !self.log.checkpoint_due() {
            return Ok(None);
        }
        let Some(ticket) = self.log.begin_checkpoint() else {
            return Ok(None);
        };
        let position = ticket.position();
        let id = self.log.graph_id();
        let copy = crate::durable::CheckpointCopy::capture(&self.graph, id, tenant, position);
        let image = copy.into_image().map_err(|error| error.to_string())?;
        ticket.publish(&image).map_err(|error| error.to_string())?;
        Ok(Some(position))
    }
}

#[cfg(test)]
impl Follower {
    /// The graph in memory, as a checkpoint would hold it.
    pub(crate) fn image_for_test(&self) -> knotrel_storage::LogicalImage {
        let id = self.log.graph_id();
        crate::durable::CheckpointCopy::capture(&self.graph, id, None, self.applied())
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
