//! How much the leader has that no replica has (ADR 0039 decision 6). At
//! level `leader` this is what losing the leader would lose, so writes are
//! refused while it is at a limit.

use std::collections::VecDeque;
use std::time::Instant;

use knotrel_storage::wal::{CommitPosition, LogStore, SegmentInfo, WalError};

use crate::ReplicationLimits;

/// Records and their bytes in the log, counted from the start of the epoch.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct Written {
    records: u64,
    bytes: u64,
}

/// The bytes of `log` that a hold at `position` can keep from being removed.
/// The newest segment does not count: it is never removed.
pub(super) fn retained(log: &dyn LogStore, position: CommitPosition) -> u64 {
    let segments = log.segments_from(position).unwrap_or_default();
    let older = segments.iter().filter(|segment| !segment.active);
    older.map(|segment| segment.size_bytes).sum()
}

/// One synced group of records that no replica is known to have.
#[derive(Debug, Clone, Copy)]
struct Group {
    end: CommitPosition,
    /// Everything up to `end`.
    written: Written,
    synced: Instant,
}

/// The records of this epoch that no replica has confirmed.
///
/// Counted per group: a replica that has a part of a group does not have the
/// group, so the lag is never understated.
#[derive(Debug)]
pub(super) struct Lag {
    limits: ReplicationLimits,
    /// The newest segment at the last count, whose size was counted.
    counted: Option<SegmentInfo>,
    end: CommitPosition,
    written: Written,
    /// What the most advanced replica has.
    held: Written,
    groups: VecDeque<Group>,
}

impl Lag {
    /// The lag of a leader whose `log` is synced: none at the start of its
    /// epoch.
    ///
    /// # Errors
    ///
    /// Those of [`LogStore::segments_from`].
    pub(super) fn new(limits: ReplicationLimits, log: &dyn LogStore) -> Result<Self, WalError> {
        let end = log.durable_position();
        let newest = log.segments_from(CommitPosition::ZERO)?.pop();
        Ok(Self {
            limits,
            counted: newest,
            end,
            written: Written::default(),
            held: Written::default(),
            groups: VecDeque::new(),
        })
    }

    /// Counts what `log` has synced since the last call.
    ///
    /// # Errors
    ///
    /// Those of [`LogStore::segments_from`]; nothing is counted then.
    pub(super) fn synced(&mut self, log: &dyn LogStore, now: Instant) -> Result<(), WalError> {
        let segments = log.segments_from(self.end)?;
        let newest = segments.last().copied();
        let Some(newest) = newest.filter(|newest| newest.end > self.end) else {
            return Ok(());
        };
        for segment in segments {
            let before = self.counted.filter(|counted| counted.base == segment.base);
            let (records, bytes) = before.map_or((0, 0), |b| (b.records, b.size_bytes));
            self.written.records += segment.records.saturating_sub(records);
            self.written.bytes += segment.size_bytes.saturating_sub(bytes);
        }
        self.counted = Some(newest);
        self.end = newest.end;
        self.groups.push_back(Group {
            end: newest.end,
            written: self.written,
            synced: now,
        });
        Ok(())
    }

    /// Notes that a replica has everything up to `end`.
    pub(super) fn confirmed(&mut self, end: CommitPosition) {
        while let Some(group) = self.groups.pop_front_if(|group| group.end <= end) {
            self.held = group.written;
        }
    }

    /// Whether a measure is at its limit.
    pub(super) fn at_limit(&self, now: Instant) -> bool {
        let Some(oldest) = self.groups.front() else {
            return false;
        };
        self.written.records - self.held.records >= self.limits.max_lag_records
            || self.written.bytes - self.held.bytes >= self.limits.max_lag_bytes
            || now.saturating_duration_since(oldest.synced) >= self.limits.max_lag
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use knotrel_storage::wal::{LogRecord, MemoryLogStore};

    use super::*;

    fn never() -> ReplicationLimits {
        ReplicationLimits {
            max_lag_records: u64::MAX,
            max_lag_bytes: u64::MAX,
            max_lag: Duration::MAX,
            ..ReplicationLimits::default()
        }
    }

    /// Appends records up to `end` and syncs them as one group.
    fn write(log: &dyn LogStore, end: u64) {
        for before in log.durable_position().get()..end {
            let record = LogRecord {
                before: CommitPosition::new(before),
                after: CommitPosition::new(before + 1),
                operations: vec![7; 100],
                outcomes: Vec::new(),
                idempotency: None,
                epoch: 0,
            };
            log.append(&record).unwrap();
        }
        log.sync().unwrap();
    }

    fn log_with(records: u64) -> MemoryLogStore {
        let log = MemoryLogStore::new("g", CommitPosition::ZERO, 3);
        write(&log, records);
        log
    }

    #[test]
    fn records_and_bytes_count_from_the_most_advanced_replica() {
        let log = log_with(3);
        let now = Instant::now();
        let limits = ReplicationLimits {
            max_lag_records: 4,
            ..never()
        };
        let mut lag = Lag::new(limits, &log).unwrap();
        assert!(!lag.at_limit(now), "the earlier records do not count");
        write(&log, 6);
        lag.synced(&log, now).unwrap();
        assert!(!lag.at_limit(now));
        write(&log, 7);
        lag.synced(&log, now).unwrap();
        assert!(lag.at_limit(now), "four records");
        // A part of the first group, then all of it, then a late answer.
        lag.confirmed(CommitPosition::new(5));
        assert!(lag.at_limit(now));
        lag.confirmed(CommitPosition::new(6));
        assert!(!lag.at_limit(now));
        lag.confirmed(CommitPosition::new(4));
        assert!(!lag.at_limit(now));

        let one = ReplicationLimits {
            max_lag_bytes: 100,
            ..never()
        };
        let two = ReplicationLimits {
            max_lag_bytes: 1000,
            ..never()
        };
        for (limits, at_limit) in [(one, true), (two, false)] {
            let mut lag = Lag::new(limits, &log).unwrap();
            write(&log, log.durable_position().get() + 1);
            lag.synced(&log, now).unwrap();
            assert_eq!(lag.at_limit(now), at_limit, "{limits:?}");
        }
    }

    #[test]
    fn the_time_runs_from_the_oldest_record_that_no_replica_has() {
        let log = log_with(1);
        let start = Instant::now();
        let after = |ms| start + Duration::from_millis(ms);
        let limits = ReplicationLimits {
            max_lag: Duration::from_millis(50),
            ..never()
        };
        let mut lag = Lag::new(limits, &log).unwrap();
        assert!(!lag.at_limit(after(500)), "nothing is missing");
        for (end, at) in [(2, 0), (3, 30)] {
            write(&log, end);
            lag.synced(&log, after(at)).unwrap();
        }
        assert!(!lag.at_limit(after(49)));
        assert!(lag.at_limit(after(50)));
        lag.confirmed(CommitPosition::new(2));
        assert!(!lag.at_limit(after(79)));
        assert!(lag.at_limit(after(80)));
        lag.confirmed(CommitPosition::new(3));
        assert!(!lag.at_limit(after(500)));
    }

    /// Without new records nothing is counted twice.
    #[test]
    fn a_call_without_news_counts_nothing() {
        let log = log_with(1);
        let now = Instant::now();
        let mut lag = Lag::new(
            ReplicationLimits {
                max_lag_records: 2,
                ..never()
            },
            &log,
        )
        .unwrap();
        write(&log, 2);
        for _ in 0..3 {
            lag.synced(&log, now).unwrap();
        }
        assert!(!lag.at_limit(now));
    }

    /// Segments hold three records here, and the newest is always kept.
    #[test]
    fn a_hold_keeps_the_older_segments_after_its_position() {
        let log = log_with(8);
        let at = |position| retained(&log, CommitPosition::new(position));
        assert!(at(0) > at(4) && at(4) > 0);
        assert_eq!(at(7), 0);
    }
}
