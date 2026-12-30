//! The replica's side: what a copy does with the leader's answers.

use knotrel_cluster::Epoch;
use knotrel_storage::wal::CommitPosition;

/// Names one fetch of one [`Replica`] value. An answer must never reach a
/// later value, for example after a restart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct FetchId(u64);

/// A leader's answer to a fetch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Answer {
    /// Records after the replica's end, perhaps none, and the leader's commit
    /// position (`None` while the leader does not serve).
    Records { commit: Option<CommitPosition> },
    /// The two logs agree only up to this position.
    Diverged(CommitPosition),
    /// This copy cannot go on.
    NewCopy,
}

/// What the replica does with an [`Answer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Step {
    /// Append and sync the records, then call [`Replica::synced`], and apply
    /// up to [`Replica::applicable`].
    Append,
    /// Set the records after this position aside
    /// ([`LocalLogStore::set_aside_after`](knotrel_storage::wal::LocalLogStore::set_aside_after)),
    /// then call [`Replica::set_aside`].
    SetAside(CommitPosition),
    /// Ask the leader for a new copy, under a new [`CopyId`](super::CopyId).
    /// Ask again under the same one until it arrives.
    StartAgain,
    /// The answer belongs to an earlier fetch: do nothing.
    Ignore,
}

/// The leader asks to give up records that this replica knows to be
/// committed. An invariant is broken: the replica stops and keeps its files
/// (INV-4).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct CommittedRecordsRefused {
    /// The position the leader's answer goes back to.
    pub(super) to: CommitPosition,
    /// The commit position the replica had learned.
    pub(super) commit: CommitPosition,
}

/// What a replica knows about its copy.
#[derive(Debug, Clone)]
pub(super) struct Replica {
    epoch: Epoch,
    end: CommitPosition,
    commit: CommitPosition,
    /// The fetch whose answer is awaited, and the number of fetches so far.
    awaited: Option<FetchId>,
    fetches: u64,
}

impl Replica {
    /// A copy whose synced log ends at `end`, and that knows its records up
    /// to `commit` to be committed: at a start, those in its newest
    /// checkpoint, which only ever holds committed ones.
    pub(super) fn new(epoch: Epoch, end: CommitPosition, commit: CommitPosition) -> Self {
        Self {
            epoch,
            end,
            commit,
            awaited: None,
            fetches: 0,
        }
    }

    /// Learns that the graph is at `epoch`. Answers to fetches of an older
    /// epoch no longer count.
    pub(super) fn learn_epoch(&mut self, epoch: Epoch) {
        if epoch > self.epoch {
            self.epoch = epoch;
            self.awaited = None;
        }
    }

    pub(super) fn epoch(&self) -> Epoch {
        self.epoch
    }

    /// The commit position learned so far; it may be after the end of the
    /// copy's log.
    pub(super) fn commit(&self) -> CommitPosition {
        self.commit
    }

    /// Up to where the copy may be applied: never a record that is not known
    /// to be committed.
    pub(super) fn applicable(&self) -> CommitPosition {
        self.commit.min(self.end)
    }

    /// Starts a fetch from the copy's end. An earlier one is given up.
    pub(super) fn start_fetch(&mut self) -> FetchId {
        self.fetches += 1;
        let id = FetchId(self.fetches);
        self.awaited = Some(id);
        id
    }

    /// Decides what to do with the answer to the fetch `id`.
    ///
    /// Only the awaited fetch counts: an answer given to an earlier state of
    /// the log could take back records confirmed since.
    ///
    /// # Errors
    ///
    /// [`CommittedRecordsRefused`] if the answer goes back before the commit
    /// position.
    pub(super) fn accept(
        &mut self,
        id: FetchId,
        answer: Answer,
    ) -> Result<Step, CommittedRecordsRefused> {
        if self.awaited != Some(id) {
            return Ok(Step::Ignore);
        }
        self.awaited = None;
        match answer {
            Answer::Records { commit } => {
                // The leader found this log to be a part of its own.
                self.commit = self.commit.max(commit.unwrap_or(self.commit));
                Ok(Step::Append)
            }
            Answer::Diverged(to) if to < self.applicable() => Err(CommittedRecordsRefused {
                to,
                commit: self.commit,
            }),
            Answer::Diverged(to) => Ok(Step::SetAside(to)),
            Answer::NewCopy => Ok(Step::StartAgain),
        }
    }

    /// Notes that the copy's log is synced up to `end`.
    pub(super) fn synced(&mut self, end: CommitPosition) {
        self.end = self.end.max(end);
    }

    /// Notes that the records after `end` were set aside.
    pub(super) fn set_aside(&mut self, end: CommitPosition) {
        self.end = self.end.min(end);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(position: u64) -> CommitPosition {
        CommitPosition::new(position)
    }

    fn records(commit: u64) -> Answer {
        Answer::Records {
            commit: Some(p(commit)),
        }
    }

    #[test]
    fn records_are_applied_only_once_committed() {
        let mut replica = Replica::new(Epoch::new(1), p(4), p(2));
        assert_eq!(replica.applicable(), p(2));
        let id = replica.start_fetch();
        assert_eq!(replica.accept(id, records(6)), Ok(Step::Append));
        assert_eq!(replica.applicable(), p(4), "no further than the log");
        replica.synced(p(7));
        assert_eq!((replica.applicable(), replica.commit()), (p(6), p(6)));
        // A leader that does not serve yet, or knows less, takes nothing back.
        for answer in [Answer::Records { commit: None }, records(3)] {
            let id = replica.start_fetch();
            assert_eq!(replica.accept(id, answer), Ok(Step::Append));
            assert_eq!(replica.commit(), p(6));
        }
    }

    #[test]
    fn only_the_awaited_answer_counts() {
        let mut replica = Replica::new(Epoch::new(1), p(6), p(2));
        let first = replica.start_fetch();
        let second = replica.start_fetch();
        let diverged = Answer::Diverged(p(4));
        assert_eq!(replica.accept(first, diverged), Ok(Step::Ignore));
        assert_eq!(replica.accept(second, diverged), Ok(Step::SetAside(p(4))));
        replica.set_aside(p(4));
        replica.synced(p(6));
        // Repeated after the leader's own records were synced.
        assert_eq!(replica.accept(second, diverged), Ok(Step::Ignore));
        // Of an older epoch.
        let third = replica.start_fetch();
        replica.learn_epoch(Epoch::new(1));
        replica.learn_epoch(Epoch::new(2));
        assert_eq!(replica.epoch(), Epoch::new(2));
        assert_eq!(replica.accept(third, diverged), Ok(Step::Ignore));
        let fourth = replica.start_fetch();
        assert_eq!(
            replica.accept(fourth, Answer::NewCopy),
            Ok(Step::StartAgain)
        );
    }

    #[test]
    fn committed_records_are_never_given_up() {
        let mut replica = Replica::new(Epoch::new(2), p(6), p(4));
        let id = replica.start_fetch();
        assert_eq!(
            replica.accept(id, Answer::Diverged(p(3))),
            Err(CommittedRecordsRefused {
                to: p(3),
                commit: p(4)
            })
        );
    }
}
