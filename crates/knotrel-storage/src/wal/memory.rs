//! In-memory log store with fault injection.

use std::collections::BTreeMap;
use std::io;
use std::sync::{Mutex, MutexGuard, PoisonError};

use super::{
    CommitPosition, EpochHistory, HoldId, LogRecord, LogStore, SegmentInfo, WalError, check_epoch,
    segment_deletable,
};
use crate::error::IoOp;

/// Bytes counted per record in [`SegmentInfo::size_bytes`] in addition to its
/// variable fields; an approximation of the framing of a stored record.
const RECORD_OVERHEAD: u64 = 64;

/// A [`LogStore`] kept in memory, for tests of the packages that build on the
/// log contract (residency, backup, the commit path).
///
/// It follows the whole contract: contiguous appends, durability only after
/// [`sync`](LogStore::sync), failure after an injected error, holds and the
/// retention rule. Segments hold a fixed number of records, and
/// [`SegmentInfo::size_bytes`] is an approximation.
///
/// Faults: [`fail_next_append`](Self::fail_next_append) and
/// [`fail_next_sync`](Self::fail_next_sync) make the next call fail with an
/// I/O error, which fails the store; [`crash`](Self::crash) returns what a
/// restart would find: only the synced records.
///
/// ```
/// use knotrel_storage::wal::{CommitPosition, LogRecord, LogStore, MemoryLogStore, WalError};
/// let log = MemoryLogStore::new("g_1", CommitPosition::ZERO, 2);
/// let record = |n: u64| LogRecord {
///     before: CommitPosition::new(n),
///     after: CommitPosition::new(n + 1),
///     operations: vec![n as u8],
///     idempotency: None,
///     outcomes: vec![],
///     epoch: 0,
/// };
/// log.append(&record(0))?;
/// log.append(&record(1))?;
/// assert_eq!(log.sync()?, CommitPosition::new(2));
/// log.append(&record(2))?; // not synced
/// let restarted = log.crash();
/// assert_eq!(restarted.durable_position(), CommitPosition::new(2));
///
/// log.fail_next_sync(std::io::ErrorKind::StorageFull);
/// assert!(matches!(log.sync(), Err(WalError::Io { .. })));
/// assert_eq!(log.append(&record(3)), Err(WalError::Failed));
/// # Ok::<(), WalError>(())
/// ```
#[derive(Debug)]
pub struct MemoryLogStore {
    graph_id: String,
    records_per_segment: usize,
    state: Mutex<State>,
}

#[derive(Debug, Clone)]
struct Segment {
    base: CommitPosition,
    /// The epoch of the record that ends at `base`.
    base_epoch: u64,
    records: Vec<LogRecord>,
}

impl Segment {
    fn end(&self) -> CommitPosition {
        self.records.last().map_or(self.base, |record| record.after)
    }

    fn size_bytes(&self) -> u64 {
        self.records
            .iter()
            .map(|record| {
                let stamp = record
                    .idempotency
                    .as_ref()
                    .map_or(0, |s| s.key.len() + s.request_digest.len());
                RECORD_OVERHEAD + (record.operations.len() + record.outcomes.len() + stamp) as u64
            })
            .sum()
    }
}

#[derive(Debug, Clone, Default)]
struct State {
    /// Never empty: the last segment is the active one.
    segments: Vec<Segment>,
    durable: CommitPosition,
    failed: bool,
    fail_append: Option<io::ErrorKind>,
    fail_sync: Option<io::ErrorKind>,
    holds: BTreeMap<HoldId, CommitPosition>,
    next_hold: u64,
    /// The floor of the last [`LogStore::remove_segments`] call, reused when
    /// a hold is released.
    floor: Option<CommitPosition>,
}

impl State {
    fn appended(&self) -> CommitPosition {
        self.segments
            .last()
            .map_or(CommitPosition::ZERO, Segment::end)
    }

    fn epochs(&self) -> EpochHistory {
        let (base, epoch) = self
            .segments
            .first()
            .map_or((CommitPosition::ZERO, 0), |s| (s.base, s.base_epoch));
        let mut epochs = EpochHistory::new(base, epoch);
        for record in self.segments.iter().flat_map(|s| &s.records) {
            epochs.record(record.before, record.epoch);
        }
        epochs
    }

    /// The epoch of the last record appended.
    fn last_epoch(&self) -> u64 {
        self.segments.last().map_or(0, |segment| {
            segment
                .records
                .last()
                .map_or(segment.base_epoch, |record| record.epoch)
        })
    }

    fn first(&self) -> CommitPosition {
        self.segments
            .first()
            .map_or(CommitPosition::ZERO, |s| s.base)
    }

    fn check_usable(&self) -> Result<(), WalError> {
        if self.failed {
            Err(WalError::Failed)
        } else {
            Ok(())
        }
    }

    /// Removes the segments the retention rule allows for the recorded
    /// floor and the current holds, oldest first; returns how many.
    fn remove_covered(&mut self) -> usize {
        let holds: Vec<CommitPosition> = self.holds.values().copied().collect();
        let last = self.segments.len() - 1;
        let floor = self.floor;
        let removable = self
            .segments
            .iter()
            .enumerate()
            .take_while(|(index, segment)| {
                let info = SegmentInfo {
                    base: segment.base,
                    end: segment.end(),
                    records: segment.records.len() as u64,
                    size_bytes: 0,
                    active: *index == last,
                };
                segment_deletable(&info, floor, &holds)
            })
            .count();
        self.segments.drain(..removable);
        removable
    }

    fn unavailable(&self, requested: CommitPosition, last: CommitPosition) -> WalError {
        WalError::PositionUnavailable {
            requested,
            first: self.first(),
            last,
        }
    }
}

impl MemoryLogStore {
    /// An empty log of graph `graph_id` at position `base`, whose segments
    /// hold `records_per_segment` records (at least 1).
    #[must_use]
    pub fn new(graph_id: &str, base: CommitPosition, records_per_segment: usize) -> Self {
        Self {
            graph_id: graph_id.to_owned(),
            records_per_segment: records_per_segment.max(1),
            state: Mutex::new(State {
                segments: vec![Segment {
                    base,
                    base_epoch: 0,
                    records: Vec::new(),
                }],
                durable: base,
                ..State::default()
            }),
        }
    }

    /// Makes the next [`append`](LogStore::append) fail with an I/O error of
    /// `kind`, which fails the store.
    pub fn fail_next_append(&self, kind: io::ErrorKind) {
        self.lock().fail_append = Some(kind);
    }

    /// Makes the next [`sync`](LogStore::sync) fail with an I/O error of
    /// `kind`, which fails the store.
    pub fn fail_next_sync(&self, kind: io::ErrorKind) {
        self.lock().fail_sync = Some(kind);
    }

    /// Whether the store failed.
    #[must_use]
    pub fn is_failed(&self) -> bool {
        self.lock().failed
    }

    /// What a restart after a process kill would find: a new, usable store
    /// with the synced records only, the same segments and no holds.
    #[must_use]
    pub fn crash(&self) -> Self {
        let state = self.lock();
        let durable = state.durable;
        // A segment started by an unsynced append stays, empty, as a real
        // store's synced segment header would.
        let mut segments = state.segments.clone();
        for segment in &mut segments {
            segment.records.retain(|record| record.after <= durable);
        }
        Self {
            graph_id: self.graph_id.clone(),
            records_per_segment: self.records_per_segment,
            state: Mutex::new(State {
                segments,
                durable,
                ..State::default()
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // Every mutation leaves the state consistent before it can panic.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl LogStore for MemoryLogStore {
    fn graph_id(&self) -> &str {
        &self.graph_id
    }

    fn first_position(&self) -> CommitPosition {
        self.lock().first()
    }

    fn appended_position(&self) -> CommitPosition {
        self.lock().appended()
    }

    fn durable_position(&self) -> CommitPosition {
        self.lock().durable
    }

    fn epochs(&self) -> EpochHistory {
        self.lock().epochs()
    }

    fn append(&self, record: &LogRecord) -> Result<CommitPosition, WalError> {
        let mut state = self.lock();
        state.check_usable()?;
        record.validate()?;
        let expected = state.appended();
        if record.before != expected {
            return Err(WalError::PositionMismatch {
                expected,
                found: record.before,
            });
        }
        check_epoch(record, state.last_epoch())?;
        if let Some(kind) = state.fail_append.take() {
            state.failed = true;
            return Err(WalError::Io {
                op: IoOp::Write,
                kind,
            });
        }
        let full = state
            .segments
            .last()
            .is_some_and(|segment| segment.records.len() >= self.records_per_segment);
        if full {
            let base_epoch = state.last_epoch();
            state.segments.push(Segment {
                base: expected,
                base_epoch,
                records: Vec::new(),
            });
        }
        let last = state.segments.len() - 1;
        state.segments[last].records.push(record.clone());
        Ok(record.after)
    }

    fn sync(&self) -> Result<CommitPosition, WalError> {
        let mut state = self.lock();
        state.check_usable()?;
        if let Some(kind) = state.fail_sync.take() {
            state.failed = true;
            return Err(WalError::Io {
                op: IoOp::Sync,
                kind,
            });
        }
        state.durable = state.appended();
        Ok(state.durable)
    }

    fn segments_from(&self, position: CommitPosition) -> Result<Vec<SegmentInfo>, WalError> {
        let state = self.lock();
        state.check_usable()?;
        let last = state.segments.len() - 1;
        // The durable view, as a real store reports it.
        Ok(state
            .segments
            .iter()
            .map(|segment| {
                let mut durable = segment.clone();
                durable
                    .records
                    .retain(|record| record.after <= state.durable);
                durable
            })
            .enumerate()
            .filter(|(index, segment)| segment.end() > position || *index == last)
            .map(|(index, segment)| SegmentInfo {
                base: segment.base,
                end: segment.end(),
                records: segment.records.len() as u64,
                size_bytes: segment.size_bytes(),
                active: index == last,
            })
            .collect())
    }

    fn read_from(
        &self,
        position: CommitPosition,
        visit: &mut dyn FnMut(LogRecord) -> Result<(), WalError>,
    ) -> Result<CommitPosition, WalError> {
        // Copied out so `visit` runs without the lock.
        let (records, durable) = {
            let state = self.lock();
            state.check_usable()?;
            if position < state.first() || position > state.durable {
                return Err(state.unavailable(position, state.durable));
            }
            let records: Vec<LogRecord> = state
                .segments
                .iter()
                .flat_map(|segment| &segment.records)
                .filter(|record| record.after > position && record.after <= state.durable)
                .cloned()
                .collect();
            (records, state.durable)
        };
        let mut last = position;
        for record in records {
            last = record.after;
            visit(record)?;
        }
        debug_assert!(last <= durable);
        Ok(last)
    }

    fn place_hold(&self, position: CommitPosition) -> Result<HoldId, WalError> {
        let mut state = self.lock();
        state.check_usable()?;
        let appended = state.appended();
        if position < state.first() || position > appended {
            return Err(state.unavailable(position, appended));
        }
        let hold = HoldId::new(state.next_hold);
        state.next_hold += 1;
        state.holds.insert(hold, position);
        Ok(hold)
    }

    fn release_hold(&self, hold: HoldId) -> Result<(), WalError> {
        let mut state = self.lock();
        state.holds.remove(&hold).ok_or(WalError::UnknownHold)?;
        if !state.failed {
            state.remove_covered();
        }
        Ok(())
    }

    fn holds(&self) -> Vec<CommitPosition> {
        self.lock().holds.values().copied().collect()
    }

    fn remove_segments(&self, floor: CommitPosition) -> Result<usize, WalError> {
        let mut state = self.lock();
        state.check_usable()?;
        state.floor = Some(floor);
        Ok(state.remove_covered())
    }
}
