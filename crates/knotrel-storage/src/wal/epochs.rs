//! The epochs of a log's records (ADR 0038 decision 3, ADR 0056 decision 6).
//!
//! In a replicated graph every record carries the ownership epoch of the
//! leader that wrote it. A leader never writes a position twice in one
//! epoch, so two logs that hold a record at the same position with the same
//! epoch hold the same records up to it (the *log matching property*). The
//! places where the epoch changes are therefore enough to tell how far two
//! logs agree ([`EpochHistory::agrees_until`]).

use super::CommitPosition;

/// A run of records with the same epoch: those after `from`, up to the next
/// run or the end of the log.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EpochRun {
    /// The epoch of the records; 0 for records without one.
    pub epoch: u64,
    /// The position before the first record of the run.
    pub from: CommitPosition,
}

/// The epochs of a log, oldest first. Epochs never decrease along a log.
///
/// The first run also gives the epoch of the last record *before* the log's
/// first position, which the log no longer holds (or never held, if it
/// starts at a checkpoint).
///
/// ```
/// use knotrel_storage::wal::{CommitPosition, EpochHistory};
/// let p = CommitPosition::new;
/// // Two logs share epoch 1 up to position 4, where a new leader took over.
/// let mut leader = EpochHistory::new(p(0), 1);
/// leader.record(p(4), 3);
/// let mut old = EpochHistory::new(p(0), 1);
/// assert_eq!(leader.epoch_at(p(4)), 1);
/// assert_eq!(leader.epoch_at(p(5)), 3);
/// // The old leader went on to position 6 in epoch 1.
/// assert_eq!(leader.agrees_until(p(9), &old, p(6)), Some(p(4)));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EpochHistory {
    /// Never empty. Epochs ascend strictly; `from` never decreases, and only
    /// the first two runs may share it.
    runs: Vec<EpochRun>,
}

impl EpochHistory {
    /// The history of an empty log at `base`, whose record at `base` was
    /// written in `epoch` (0 if it has none).
    #[must_use]
    pub fn new(base: CommitPosition, epoch: u64) -> Self {
        Self {
            runs: vec![EpochRun { epoch, from: base }],
        }
    }

    /// The history with these runs, as [`runs`](Self::runs) returned them on
    /// another node; `None` if no log has them.
    #[must_use]
    pub fn from_runs(runs: Vec<EpochRun>) -> Option<Self> {
        let ordered = runs.windows(2).enumerate().all(|(i, pair)| {
            let moves = pair[0].from < pair[1].from || (i == 0 && pair[0].from == pair[1].from);
            pair[0].epoch < pair[1].epoch && moves
        });
        (!runs.is_empty() && ordered).then_some(Self { runs })
    }

    /// Notes a record that starts at `before` and was written in `epoch`,
    /// which must not be older than [`last_epoch`](Self::last_epoch).
    pub fn record(&mut self, before: CommitPosition, epoch: u64) {
        debug_assert!(epoch >= self.last_epoch());
        if epoch != self.last_epoch() {
            self.runs.push(EpochRun {
                epoch,
                from: before,
            });
        }
    }

    /// The runs, oldest first; never empty.
    #[must_use]
    pub fn runs(&self) -> &[EpochRun] {
        &self.runs
    }

    /// The epoch of the newest record.
    #[must_use]
    pub fn last_epoch(&self) -> u64 {
        self.runs[self.runs.len() - 1].epoch
    }

    /// Whether any record carries an epoch.
    #[must_use]
    pub fn is_tagged(&self) -> bool {
        self.last_epoch() > 0
    }

    /// The epoch of the record that ends at `position`, which must be within
    /// the log.
    #[must_use]
    pub fn epoch_at(&self, position: CommitPosition) -> u64 {
        self.runs[self.run_at(position)].epoch
    }

    fn run_at(&self, position: CommitPosition) -> usize {
        self.runs
            .iter()
            .rposition(|run| run.from < position)
            .unwrap_or(0)
    }

    /// The last position up to which this log, which ends at `end`, and
    /// `other`, which ends at `other_end`, hold the same records. `None` if
    /// they have no position in common, for example because one starts after
    /// the point where they part.
    #[must_use]
    pub fn agrees_until(
        &self,
        end: CommitPosition,
        other: &Self,
        other_end: CommitPosition,
    ) -> Option<CommitPosition> {
        (0..self.runs.len()).rev().find_map(|mine| {
            let theirs = other
                .runs
                .iter()
                .position(|run| run.epoch == self.runs[mine].epoch)?;
            let position = self
                .run_end(mine, end)
                .min(other.run_end(theirs, other_end));
            // Both must hold a record of that epoch at the position.
            (self.holds(mine, position) && other.holds(theirs, position)).then_some(position)
        })
    }

    fn run_end(&self, run: usize, end: CommitPosition) -> CommitPosition {
        self.runs.get(run + 1).map_or(end, |next| next.from)
    }

    /// Whether `position`, not after the run's end, is one of the run's. The
    /// first run also holds the log's first position.
    fn holds(&self, run: usize, position: CommitPosition) -> bool {
        self.runs[run].from < position || (run == 0 && self.runs[0].from == position)
    }

    /// Forgets the records up to `base`, the log's new first position.
    pub(super) fn drop_before(&mut self, base: CommitPosition) {
        let kept = self.run_at(base);
        self.runs.drain(..kept);
        self.runs[0].from = base;
    }

    /// Forgets the records after `end`, the log's new last position.
    pub(super) fn drop_after(&mut self, end: CommitPosition) {
        let kept = self.run_at(end);
        self.runs.truncate(kept + 1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(n: u64) -> CommitPosition {
        CommitPosition::new(n)
    }

    /// The history of a log that starts at `base` with the epochs `tags`,
    /// one record per position; `tags[0]` is the epoch at `base`.
    fn history(base: u64, tags: &[u64]) -> EpochHistory {
        let mut history = EpochHistory::new(p(base), tags[0]);
        for (n, &tag) in tags[1..].iter().enumerate() {
            history.record(p(base + n as u64), tag);
        }
        history
    }

    /// Every way to have up to `len` tags that never decrease, up to `max`.
    fn ascending(len: usize, max: u64) -> Vec<Vec<u64>> {
        let mut all = vec![vec![]];
        let mut last = all.clone();
        for _ in 0..len {
            last = last
                .iter()
                .flat_map(|tags| {
                    let from = tags.last().copied().unwrap_or(0);
                    (from..=max).map(|tag| [tags.as_slice(), &[tag]].concat())
                })
                .collect();
            all.extend(last.clone());
        }
        all
    }

    /// Two logs of one graph, whole from position 0, can only differ after a
    /// common prefix, and never again hold the same epoch at a position.
    fn possible(a: &[u64], b: &[u64]) -> bool {
        let common = a.iter().zip(b).take_while(|(x, y)| x == y).count();
        // One leader per epoch: an epoch written after the logs part belongs
        // to one of them only.
        !a[common..].iter().any(|tag| b[common..].contains(tag))
    }

    /// Against every pair of logs with up to 5 records in epochs 0 to 3, and
    /// every pair of first positions.
    #[test]
    fn runs_from_another_node_must_be_those_of_a_log() {
        let run = |epoch, from| EpochRun {
            epoch,
            from: CommitPosition::new(from),
        };
        for valid in [
            vec![run(0, 0)],
            vec![run(1, 4), run(2, 4), run(5, 9)],
            vec![run(1, 4), run(2, 6)],
        ] {
            let history = EpochHistory::from_runs(valid.clone()).unwrap();
            assert_eq!(history.runs(), valid);
        }
        for invalid in [
            vec![],
            vec![run(2, 0), run(2, 4)],
            vec![run(3, 0), run(2, 4)],
            vec![run(1, 5), run(2, 4)],
            vec![run(1, 0), run(2, 4), run(3, 4)],
        ] {
            assert_eq!(EpochHistory::from_runs(invalid), None);
        }
    }

    #[test]
    fn agreement_is_exact_for_every_pair_of_histories() {
        let logs = ascending(6, 3);
        let mut checked = 0;
        for a in logs.iter().filter(|log| !log.is_empty()) {
            for b in logs.iter().filter(|log| !log.is_empty()) {
                if !possible(a, b) {
                    continue;
                }
                let same = a.iter().zip(b).take_while(|(x, y)| x == y).count();
                for first_a in 0..a.len() {
                    for first_b in 0..b.len() {
                        let (ha, hb) = (
                            history(first_a as u64, &a[first_a..]),
                            history(first_b as u64, &b[first_b..]),
                        );
                        let (end_a, end_b) = (p(a.len() as u64 - 1), p(b.len() as u64 - 1));
                        let expected = (same > first_a.max(first_b)).then(|| p(same as u64 - 1));
                        assert_eq!(
                            ha.agrees_until(end_a, &hb, end_b),
                            expected,
                            "{a:?} from {first_a}, {b:?} from {first_b}"
                        );
                        checked += 1;
                    }
                }
            }
        }
        assert!(checked > 10_000, "{checked}");
    }

    #[test]
    fn dropping_either_end_equals_building_the_shorter_log() {
        for tags in ascending(6, 3).iter().filter(|tags| !tags.is_empty()) {
            let whole = history(0, tags);
            for (n, &tag) in tags.iter().enumerate() {
                assert_eq!(whole.epoch_at(p(n as u64)), tag, "{tags:?} at {n}");
                let mut later = whole.clone();
                later.drop_before(p(n as u64));
                assert_eq!(later, history(n as u64, &tags[n..]), "{tags:?} from {n}");
                let mut earlier = whole.clone();
                earlier.drop_after(p(n as u64));
                assert_eq!(earlier, history(0, &tags[..=n]), "{tags:?} to {n}");
            }
        }
    }
}
