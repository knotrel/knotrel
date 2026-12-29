//! The write-ahead log of a durable graph.
//!
//! **Experimental, planned for Knotrel 1.4.0.** Implements the storage side
//! of [ADR 0019](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0019-durable-writes.md)
//! and the shared contracts of sections 2.2 to 2.4 of the
//! [v1.4 durable storage integration specification](https://github.com/knotrel/knotrel/blob/main/docs/design/v1.4-durable-storage-integration.md).
//!
//! # Model
//!
//! - A durable graph has one log, a sequence of [`LogRecord`]s. Each record is
//!   one atomic batch that changed the graph, and carries the
//!   [`CommitPosition`] before and after it. Positions are contiguous: a
//!   record's `before` is the previous record's `after`.
//! - [`LogStore::append`] adds a record; it is **not** durable until a
//!   following [`LogStore::sync`] returns. Group commit appends several
//!   records and syncs once. The durable position is the highest synced one.
//! - The log is split into segments ([`SegmentInfo`]). Only whole segments are
//!   removed, oldest first, and only when the [retention rule](segment_deletable)
//!   allows it: every record of the segment is at or below the older retained
//!   checkpoint ([`retained_floor`]), no truncation hold covers it, and it is
//!   not the active segment.
//! - A truncation hold ([`LogStore::place_hold`]) keeps every segment needed
//!   to read the records after a position, for example while a backup copies
//!   them (ADR 0021) or a migration streams them (ADR 0028).
//! - Segments are removed by [`LogStore::remove_segments`], which the commit
//!   path calls after each published checkpoint with the [`retained_floor`],
//!   and by [`LogStore::release_hold`], which removes at once, for the last
//!   floor passed, the segments that only the released hold kept.
//! - After an append or sync error the store is failed: every later call
//!   returns [`WalError::Failed`], and the graph comes back only by reopening
//!   the log from disk. A failed `fsync` is never retried on the same file.
//! - In the log of a replicated graph each record carries the epoch of the
//!   leader that wrote it, and epochs never decrease along the log
//!   ([`EpochHistory`], ADR 0038 decision 3). Once a record has an epoch,
//!   every later one has.
//!
//! The store keeps the operations and outcomes as opaque bytes: their
//! canonical encoding belongs to the runtime, so this crate stays independent
//! of `knotrel-core` and of the engines.
//!
//! [`LocalLogStore`] keeps the log in local segment files (format version
//! [`SEGMENT_FORMAT_VERSION`], or [`EPOCH_SEGMENT_FORMAT_VERSION`] from the
//! first record with an epoch on); [`MemoryLogStore`] is an in-memory
//! implementation with fault injection, for tests of the packages that build
//! on this contract.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::io;

use crate::crc::crc32c;
use crate::error::{CorruptKind, IoOp};

mod epochs;
mod local;
mod memory;
pub(crate) mod segment;

pub use epochs::{EpochHistory, EpochRun};
pub use local::{
    DEFAULT_MAX_RECORD_BYTES, DEFAULT_SEGMENT_BYTES, LocalLogOptions, LocalLogStore,
    RecoveryReport, SetAside, read_log, verify_log,
};
pub use memory::MemoryLogStore;
pub use segment::{EPOCH_SEGMENT_FORMAT_VERSION, SEGMENT_FORMAT_VERSION};

/// Maximum length in bytes of an idempotency key in a record or a window.
/// The server applies its own, smaller bound to request headers.
pub const MAX_IDEMPOTENCY_KEY_BYTES: usize = 256;
/// Maximum length in bytes of a request digest.
pub const MAX_REQUEST_DIGEST_BYTES: usize = 64;
/// Maximum length in bytes of the encoded outcomes of one record.
pub const MAX_OUTCOMES_BYTES: usize = 16 * 1024 * 1024;
/// Number of distinct idempotency keys an [`IdempotencyWindow`] keeps by
/// default: the last 10 000 keys of the graph, in commit order (ADR 0019,
/// decision 6).
pub const IDEMPOTENCY_WINDOW_KEYS: usize = 10_000;
/// Number of published checkpoints kept by retention: the newest one and the
/// one before it (integration specification, section 2.4).
pub const RETAINED_CHECKPOINTS: usize = 2;

/// The commit position of a durable graph: its `state_version` after a
/// record, an unsigned 64-bit integer (integration specification, section
/// 2.2).
///
/// A log that has no record yet is at the position it was created at, usually
/// [`CommitPosition::ZERO`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct CommitPosition(u64);

impl CommitPosition {
    /// Position 0, of a graph that has never changed.
    pub const ZERO: Self = Self(0);

    /// The position with the given `state_version`.
    #[must_use]
    pub const fn new(state_version: u64) -> Self {
        Self(state_version)
    }

    /// The `state_version`.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for CommitPosition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// The idempotency key of a mutating request and the digest of the request,
/// stored in its record (ADR 0019, decision 6).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct IdempotencyStamp {
    /// The key, 1 to [`MAX_IDEMPOTENCY_KEY_BYTES`] bytes of UTF-8.
    pub key: String,
    /// The digest of the request, 1 to [`MAX_REQUEST_DIGEST_BYTES`] bytes.
    /// The runtime chooses the digest function; the store compares bytes.
    pub request_digest: Vec<u8>,
}

/// One record of the log: one atomic batch that changed the graph.
///
/// A batch that changes nothing writes no record (ADR 0019, decision 3).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct LogRecord {
    /// The position before the batch: the previous record's `after`.
    pub before: CommitPosition,
    /// The position after the batch, greater than `before`.
    pub after: CommitPosition,
    /// The canonical operations, encoded by the runtime. Replaying them on
    /// the graph at `before` must give the graph at `after`. A replace import
    /// is one record.
    pub operations: Vec<u8>,
    /// The idempotency key and request digest, if the request had a key.
    pub idempotency: Option<IdempotencyStamp>,
    /// The outcomes of the batch, encoded by the runtime, at most
    /// [`MAX_OUTCOMES_BYTES`] bytes. Recovery compares the replayed outcomes
    /// with them, and an idempotent retry returns them.
    pub outcomes: Vec<u8>,
    /// The ownership epoch of the leader that wrote the record, in the log of
    /// a graph that is or was replicated; 0 in every other log (ADR 0038
    /// decision 3). New in 1.9.0.
    pub epoch: u64,
}

impl LogRecord {
    /// CRC-32C of [`outcomes`](Self::outcomes): the digest stored in the
    /// record and checked when it is read back.
    ///
    /// ```
    /// use knotrel_storage::wal::{CommitPosition, LogRecord};
    /// let record = LogRecord {
    ///     before: CommitPosition::new(4),
    ///     after: CommitPosition::new(5),
    ///     operations: b"ops".to_vec(),
    ///     idempotency: None,
    ///     outcomes: b"123456789".to_vec(),
    ///     epoch: 0,
    /// };
    /// assert_eq!(record.outcomes_digest(), 0xE306_9283);
    /// ```
    #[must_use]
    pub fn outcomes_digest(&self) -> u32 {
        crc32c(&self.outcomes)
    }

    /// Checks the record's own rules: `after > before`, and every field
    /// within its bound.
    ///
    /// # Errors
    ///
    /// [`WalError::InvalidRecord`] naming the first rule broken.
    pub fn validate(&self) -> Result<(), WalError> {
        if self.after <= self.before {
            return Err(WalError::InvalidRecord(
                "after must be greater than before".into(),
            ));
        }
        if let Some(stamp) = &self.idempotency {
            check_stamp(&stamp.key, &stamp.request_digest)?;
        }
        if self.outcomes.len() > MAX_OUTCOMES_BYTES {
            return Err(WalError::InvalidRecord(
                "outcomes exceed their bound".into(),
            ));
        }
        Ok(())
    }
}

/// Checks that `record` may follow records of epoch `last`.
fn check_epoch(record: &LogRecord, last: u64) -> Result<(), WalError> {
    if record.epoch < last {
        return Err(WalError::InvalidRecord(
            "the epoch is older than the previous record's".into(),
        ));
    }
    Ok(())
}

/// Checks an idempotency key and request digest against their bounds.
fn check_stamp(key: &str, digest: &[u8]) -> Result<(), WalError> {
    if key.is_empty() || key.len() > MAX_IDEMPOTENCY_KEY_BYTES {
        return Err(WalError::InvalidRecord(
            "idempotency key must have 1 to MAX_IDEMPOTENCY_KEY_BYTES bytes".into(),
        ));
    }
    if digest.is_empty() || digest.len() > MAX_REQUEST_DIGEST_BYTES {
        return Err(WalError::InvalidRecord(
            "request digest must have 1 to MAX_REQUEST_DIGEST_BYTES bytes".into(),
        ));
    }
    Ok(())
}

/// One segment of a log.
///
/// A segment holds the contiguous records from `base` (exclusive) to `end`
/// (inclusive). Segments are contiguous: a segment's `base` is the previous
/// segment's `end`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SegmentInfo {
    /// The position before the segment's first record; it also names the
    /// segment.
    pub base: CommitPosition,
    /// The position after the segment's last record, `base` if it has none.
    pub end: CommitPosition,
    /// Number of records in the segment.
    pub records: u64,
    /// Size of the segment in bytes, as stored.
    ///
    /// [`LogStore::segments_from`] reports the durable part of each segment:
    /// `end`, `records` and `size_bytes` cover the synced records only.
    pub size_bytes: u64,
    /// Whether this is the active segment, the one appends go to. The active
    /// segment is never removed.
    pub active: bool,
}

/// Identifies a truncation hold placed with [`LogStore::place_hold`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct HoldId(u64);

impl HoldId {
    /// The hold with the given number.
    #[must_use]
    pub const fn new(number: u64) -> Self {
        Self(number)
    }

    /// The hold's number.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

/// The retention floor: the position of the older of the
/// [`RETAINED_CHECKPOINTS`] newest published checkpoints, or `None` while
/// fewer are published (then no segment may be removed).
///
/// `published` are the positions of the checkpoints that verify, in any order.
///
/// ```
/// use knotrel_storage::wal::{CommitPosition, retained_floor};
/// let p = CommitPosition::new;
/// assert_eq!(retained_floor(&[p(10)]), None);
/// assert_eq!(retained_floor(&[p(10), p(30), p(20)]), Some(p(20)));
/// ```
#[must_use]
pub fn retained_floor(published: &[CommitPosition]) -> Option<CommitPosition> {
    let mut positions = published.to_vec();
    positions.sort_unstable_by(|a, b| b.cmp(a));
    positions.get(RETAINED_CHECKPOINTS - 1).copied()
}

/// The segment retention rule (integration specification, section 2.4).
///
/// A segment may be removed only if:
///
/// - it is not the active segment;
/// - every record in it is at or below `floor` ([`retained_floor`]), so
///   `floor` is `Some` and `segment.end <= floor`;
/// - no truncation hold covers it. A hold at position `h` covers every
///   segment holding a record after `h`, that is every segment with
///   `end > h`.
///
/// Every condition is monotone in `end`, so the removable segments of a log
/// are always a prefix of it, and removing them oldest first leaves a
/// contiguous log at every step.
///
/// ```
/// use knotrel_storage::wal::{CommitPosition, SegmentInfo, segment_deletable};
/// let p = CommitPosition::new;
/// let segment = SegmentInfo { base: p(0), end: p(10), records: 10, size_bytes: 512, active: false };
/// assert!(segment_deletable(&segment, Some(p(10)), &[]));
/// assert!(!segment_deletable(&segment, Some(p(9)), &[]));
/// assert!(!segment_deletable(&segment, None, &[]));
/// assert!(!segment_deletable(&segment, Some(p(20)), &[p(5)]));
/// assert!(segment_deletable(&segment, Some(p(20)), &[p(10)]));
/// ```
#[must_use]
pub fn segment_deletable(
    segment: &SegmentInfo,
    floor: Option<CommitPosition>,
    holds: &[CommitPosition],
) -> bool {
    !segment.active
        && floor.is_some_and(|floor| segment.end <= floor)
        && holds.iter().all(|&hold| segment.end <= hold)
}

/// A durable graph's log (integration specification, sections 2.2 and 2.4).
///
/// One store holds the log of one graph. Methods take `&self`: an
/// implementation serializes its operations internally, so a backup can list
/// segments and place holds while the graph's writer appends.
///
/// # Contract
///
/// - [`append`](Self::append) accepts only the next contiguous record
///   (`record.before == appended_position()`). It does not make the record
///   durable.
/// - [`sync`](Self::sync) makes every appended record durable and returns the
///   new durable position. The caller acknowledges a record only after a sync
///   that covers it returned.
/// - An error of `append` or `sync` fails the store: the outcome of the
///   records appended since the last successful sync is unknown, and every
///   later call, reads included, returns [`WalError::Failed`].
/// - Records are read back exactly as appended, with their checksums
///   verified; any invalid record other than the torn tail found when the log
///   is opened is reported as [`WalError::Corrupt`].
pub trait LogStore: Send + Sync + fmt::Debug {
    /// The graph this log belongs to (its `GraphId`, recorded in every
    /// segment).
    fn graph_id(&self) -> &str;

    /// The `base` of the oldest segment: records after this position can be
    /// read.
    fn first_position(&self) -> CommitPosition;

    /// The position after the last appended record, durable or not.
    fn appended_position(&self) -> CommitPosition;

    /// The durable position: after the last record covered by a successful
    /// [`sync`](Self::sync).
    fn durable_position(&self) -> CommitPosition;

    /// The epochs of the appended records, durable or not.
    fn epochs(&self) -> EpochHistory;

    /// Appends `record` to the active segment, starting a new segment first
    /// if the active one is full. Returns `record.after`.
    ///
    /// # Errors
    ///
    /// - [`WalError::InvalidRecord`] or [`WalError::RecordTooLarge`] if the
    ///   record breaks its rules, or its epoch is older than the log's
    ///   newest; nothing is written and the store stays usable;
    /// - [`WalError::PositionMismatch`] if `record.before` is not the
    ///   appended position; nothing is written and the store stays usable;
    /// - [`WalError::Io`] if writing fails; the store is then failed;
    /// - [`WalError::Failed`] if the store already failed.
    fn append(&self, record: &LogRecord) -> Result<CommitPosition, WalError>;

    /// Makes every appended record durable and returns the durable position.
    ///
    /// # Errors
    ///
    /// - [`WalError::Io`] if the sync fails; the store is then failed and
    ///   the sync is never retried on the same file;
    /// - [`WalError::Failed`] if the store already failed.
    fn sync(&self) -> Result<CommitPosition, WalError>;

    /// The segments that hold a record after `position`, oldest first. With
    /// `position` below [`first_position`](Self::first_position), every
    /// segment.
    ///
    /// # Errors
    ///
    /// [`WalError::Io`] or [`WalError::Failed`].
    fn segments_from(&self, position: CommitPosition) -> Result<Vec<SegmentInfo>, WalError>;

    /// Reads the durable records after `position`, in order, and passes each
    /// to `visit`. Returns the position after the last record read.
    ///
    /// # Errors
    ///
    /// - [`WalError::PositionUnavailable`] if `position` is below
    ///   [`first_position`](Self::first_position) or above the durable
    ///   position;
    /// - [`WalError::Corrupt`] or [`WalError::Io`] if a record cannot be read;
    /// - [`WalError::Failed`];
    /// - any error `visit` returns, which stops the reading.
    fn read_from(
        &self,
        position: CommitPosition,
        visit: &mut dyn FnMut(LogRecord) -> Result<(), WalError>,
    ) -> Result<CommitPosition, WalError>;

    /// Places a truncation hold that keeps every segment holding a record
    /// after `position`, until [`release_hold`](Self::release_hold). Holds
    /// live in memory only and end when the store is dropped.
    ///
    /// # Errors
    ///
    /// [`WalError::PositionUnavailable`] if `position` is below
    /// [`first_position`](Self::first_position) or above the appended
    /// position; [`WalError::Failed`].
    fn place_hold(&self, position: CommitPosition) -> Result<HoldId, WalError>;

    /// Releases a hold, then removes the segments that only this hold kept:
    /// those [`segment_deletable`] allows for the floor of the last
    /// [`remove_segments`](Self::remove_segments) call and the remaining
    /// holds. Before any such call, nothing is removed. A removal error is
    /// not reported here: the hold is released all the same, and the
    /// segments stay until the next `remove_segments` call. Blocking: it may
    /// remove files, so call it off an asynchronous runtime's worker threads.
    ///
    /// # Errors
    ///
    /// [`WalError::UnknownHold`] if `hold` is not placed.
    fn release_hold(&self, hold: HoldId) -> Result<(), WalError>;

    /// The positions of the holds currently placed, in any order.
    fn holds(&self) -> Vec<CommitPosition>;

    /// Removes, oldest first, every segment that [`segment_deletable`] allows
    /// for `floor` and the current holds, and returns how many were removed.
    /// The caller passes the [`retained_floor`] of the checkpoints published
    /// durably, so a segment is removed only after the checkpoint covering it
    /// is durable.
    ///
    /// The store remembers `floor` (in memory only), so that
    /// [`release_hold`](Self::release_hold) can remove the segments a
    /// released hold kept without waiting for the next call.
    ///
    /// # Errors
    ///
    /// [`WalError::Io`] if a removal fails; the segments removed before it
    /// stay removed and the log stays contiguous. [`WalError::Failed`].
    fn remove_segments(&self, floor: CommitPosition) -> Result<usize, WalError>;
}

/// Error of a [`LogStore`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalError {
    /// The log does not exist.
    NotFound,
    /// Another owner holds the log's lock.
    Locked,
    /// A file-system operation failed.
    Io {
        /// The operation.
        op: IoOp,
        /// The I/O error kind (for example `StorageFull`).
        kind: io::ErrorKind,
    },
    /// An earlier append or sync failed; the store must be reopened from
    /// disk.
    Failed,
    /// A stored record or segment header is invalid and is not the torn tail
    /// of the last segment.
    Corrupt {
        /// The `base` of the segment.
        segment: CommitPosition,
        /// The byte offset of the invalid record or header in the segment.
        offset: u64,
        /// Why it is invalid.
        kind: CorruptKind,
    },
    /// A segment was written with a format version this build cannot read.
    UnsupportedVersion {
        /// The base position of the segment, which names its file.
        segment: CommitPosition,
        /// The version found.
        found: u16,
    },
    /// A segment belongs to another graph than the log.
    GraphMismatch {
        /// The log's graph.
        expected: String,
        /// The graph recorded in the segment.
        found: String,
    },
    /// A record does not continue the log: its `before` is not the expected
    /// position.
    PositionMismatch {
        /// The position the log expected.
        expected: CommitPosition,
        /// The record's `before`.
        found: CommitPosition,
    },
    /// The requested position is outside the records the log holds.
    PositionUnavailable {
        /// The requested position.
        requested: CommitPosition,
        /// The first position that can be read from.
        first: CommitPosition,
        /// The last position that can be read up to.
        last: CommitPosition,
    },
    /// A record breaks its rules ([`LogRecord::validate`]).
    InvalidRecord(String),
    /// An encoded record is larger than the store's record bound.
    RecordTooLarge {
        /// The bound in bytes.
        limit: u64,
        /// The record's encoded size in bytes.
        found: u64,
    },
    /// The hold is not placed.
    UnknownHold,
}

impl WalError {
    /// Builds a [`WalError::Io`] from an I/O error.
    pub(crate) fn io(op: IoOp, error: &io::Error) -> Self {
        Self::Io {
            op,
            kind: error.kind(),
        }
    }
}

impl fmt::Display for WalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound => f.write_str("log not found"),
            Self::Locked => f.write_str("log is locked by another owner"),
            Self::Io { op, kind } => write!(f, "log {op} failed: {kind}"),
            Self::Failed => f.write_str("log failed after an earlier write or sync error"),
            Self::Corrupt {
                segment,
                offset,
                kind,
            } => write!(
                f,
                "corrupt log segment {segment} at offset {offset}: {kind}"
            ),
            Self::UnsupportedVersion { segment, found } => write!(
                f,
                "log segment {segment} has unsupported format version {found}; this release \
                 reads {}",
                crate::formats::Format::LogSegment.describe_readable()
            ),
            Self::GraphMismatch { expected, found } => {
                write!(
                    f,
                    "log segment belongs to graph {found:?}, expected {expected:?}"
                )
            }
            Self::PositionMismatch { expected, found } => {
                write!(
                    f,
                    "record starts at position {found}, log expects {expected}"
                )
            }
            Self::PositionUnavailable {
                requested,
                first,
                last,
            } => write!(
                f,
                "position {requested} is outside the log, which holds {first} to {last}"
            ),
            Self::InvalidRecord(reason) => write!(f, "invalid log record: {reason}"),
            Self::RecordTooLarge { limit, found } => {
                write!(
                    f,
                    "log record of {found} bytes exceeds the bound of {limit}"
                )
            }
            Self::UnknownHold => f.write_str("unknown truncation hold"),
        }
    }
}

impl std::error::Error for WalError {}

/// One key of an [`IdempotencyWindow`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct WindowEntry {
    /// The idempotency key.
    pub key: String,
    /// The digest of the request that used it.
    pub request_digest: Vec<u8>,
    /// The commit position of the record that carried it.
    pub position: CommitPosition,
    /// The outcomes of that record, returned to a retry.
    pub outcomes: Vec<u8>,
}

/// The result of [`IdempotencyWindow::lookup`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IdempotencyLookup<'a> {
    /// The key is not in the window: the request is new.
    Absent,
    /// The same key with the same request: return the original outcomes and
    /// apply nothing.
    Replay(&'a WindowEntry),
    /// The same key with a different request: an explicit conflict.
    Conflict(&'a WindowEntry),
}

/// The mutation idempotency window of one graph: the last
/// [`capacity`](Self::capacity) distinct keys, ordered by commit position
/// (ADR 0019, decision 6).
///
/// It is rebuilt by restoring a checkpoint (which carries the window at its
/// position) and [observing](Self::observe) every later record. Keys have no
/// time limit; when a new key would exceed the capacity, the oldest key is
/// evicted, and deduplication for it is no longer guaranteed.
///
/// Lookups and insertions take `O(log n)` time for `n` keys (worst case);
/// memory is `O(n)` plus the stored outcomes.
///
/// ```
/// use knotrel_storage::wal::{CommitPosition, IdempotencyLookup, IdempotencyWindow, WindowEntry};
/// let mut window = IdempotencyWindow::with_capacity(2);
/// for (n, key) in ["a", "b", "c"].into_iter().enumerate() {
///     window.insert(WindowEntry {
///         key: key.into(),
///         request_digest: vec![n as u8],
///         position: CommitPosition::new(n as u64 + 1),
///         outcomes: vec![],
///     })?;
/// }
/// assert_eq!(window.lookup("a", &[0]), IdempotencyLookup::Absent); // evicted
/// assert!(matches!(window.lookup("c", &[2]), IdempotencyLookup::Replay(_)));
/// assert!(matches!(window.lookup("c", &[9]), IdempotencyLookup::Conflict(_)));
/// # Ok::<(), knotrel_storage::wal::WalError>(())
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IdempotencyWindow {
    capacity: usize,
    /// Entries by commit position, oldest first.
    by_position: BTreeMap<CommitPosition, WindowEntry>,
    /// Commit position of each key.
    by_key: HashMap<String, CommitPosition>,
    /// Bytes of the entries' keys (twice: entry and map key), digests and
    /// outcomes, kept as entries enter and leave. A function of the
    /// entries alone, so the derived equality is unaffected.
    entry_bytes: u64,
}

impl Default for IdempotencyWindow {
    fn default() -> Self {
        Self::new()
    }
}

impl IdempotencyWindow {
    /// An empty window of [`IDEMPOTENCY_WINDOW_KEYS`] keys.
    #[must_use]
    pub fn new() -> Self {
        Self::with_capacity(IDEMPOTENCY_WINDOW_KEYS)
    }

    /// An empty window of `capacity` keys (at least 1).
    #[must_use]
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            by_position: BTreeMap::new(),
            by_key: HashMap::new(),
            entry_bytes: 0,
        }
    }

    /// The window's accounted bytes, for memory budgets: the stored keys,
    /// digests and outcomes, an upper estimate of the ordered map's nodes
    /// and the key map's table, counted like the engines' reports (lengths
    /// and allocator requests, not RSS). O(1).
    ///
    /// ```
    /// use knotrel_storage::wal::{CommitPosition, IdempotencyWindow, WindowEntry};
    /// let mut window = IdempotencyWindow::new();
    /// assert_eq!(window.allocated_bytes(), 0);
    /// window.insert(WindowEntry {
    ///     key: "k".into(),
    ///     request_digest: vec![0; 32],
    ///     position: CommitPosition::new(1),
    ///     outcomes: vec![0; 100],
    /// })?;
    /// assert!(window.allocated_bytes() > 100);
    /// # Ok::<(), knotrel_storage::wal::WalError>(())
    /// ```
    #[must_use]
    pub fn allocated_bytes(&self) -> u64 {
        btree_bytes(self.by_position.len())
            .saturating_add(table_bytes(self.by_key.capacity()))
            .saturating_add(self.entry_bytes)
    }

    /// An upper bound of the bytes that inserting one entry with a key of
    /// `key_bytes`, a digest of `digest_bytes` and outcomes of
    /// `outcome_bytes` can add to [`allocated_bytes`](Self::allocated_bytes),
    /// at its peak. The entry it may evict is not subtracted. O(1).
    #[must_use]
    pub fn insert_bound(&self, key_bytes: u64, digest_bytes: u64, outcome_bytes: u64) -> u64 {
        self.insert_bound_after(0, key_bytes, digest_bytes, outcome_bytes)
    }

    /// [`Self::insert_bound`] for an entry inserted after `pending` others
    /// that are not in the window yet, whose own bounds are counted already:
    /// a table that grows once for several of them is counted once. O(1).
    #[must_use]
    pub fn insert_bound_after(
        &self,
        pending: usize,
        key_bytes: u64,
        digest_bytes: u64,
        outcome_bytes: u64,
    ) -> u64 {
        let len = self.by_position.len() + pending;
        let nodes = btree_bytes(len + 1).saturating_sub(btree_bytes(len));
        let grown = |items: usize| {
            if items <= self.by_key.capacity() {
                0
            } else {
                // The new table, allocated while the old one is still counted.
                table_bytes(items.max(self.by_key.capacity().saturating_mul(2)))
            }
        };
        let counted = if pending == 0 { 0 } else { grown(len) };
        let table = grown(len + 1).saturating_sub(counted);
        nodes
            .saturating_add(table)
            .saturating_add(key_bytes.saturating_mul(2))
            .saturating_add(digest_bytes)
            .saturating_add(outcome_bytes)
    }

    /// The number of keys the window keeps.
    #[must_use]
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    /// The number of keys in the window.
    #[must_use]
    pub fn len(&self) -> usize {
        self.by_position.len()
    }

    /// Whether the window is empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.by_position.is_empty()
    }

    /// The entries, oldest first.
    pub fn iter(&self) -> impl Iterator<Item = &WindowEntry> {
        self.by_position.values()
    }

    /// The entry of `key`, if it is in the window.
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&WindowEntry> {
        self.by_key
            .get(key)
            .and_then(|position| self.by_position.get(position))
    }

    /// Classifies a request with `key` and `request_digest`.
    #[must_use]
    pub fn lookup(&self, key: &str, request_digest: &[u8]) -> IdempotencyLookup<'_> {
        match self.get(key) {
            None => IdempotencyLookup::Absent,
            Some(entry) if entry.request_digest == request_digest => {
                IdempotencyLookup::Replay(entry)
            }
            Some(entry) => IdempotencyLookup::Conflict(entry),
        }
    }

    /// Adds `entry` as the newest key, evicting the oldest key if the window
    /// is full.
    ///
    /// # Errors
    ///
    /// [`WalError::InvalidRecord`] if the key or digest breaks its bound, the
    /// key is already in the window, or `entry.position` is not greater than
    /// the newest entry's; the window is then unchanged.
    pub fn insert(&mut self, entry: WindowEntry) -> Result<(), WalError> {
        check_stamp(&entry.key, &entry.request_digest)?;
        if entry.outcomes.len() > MAX_OUTCOMES_BYTES {
            return Err(WalError::InvalidRecord(
                "outcomes exceed their bound".into(),
            ));
        }
        if self.by_key.contains_key(&entry.key) {
            return Err(WalError::InvalidRecord(
                "idempotency key already in the window".into(),
            ));
        }
        if self
            .by_position
            .last_key_value()
            .is_some_and(|(&newest, _)| entry.position <= newest)
        {
            return Err(WalError::InvalidRecord(
                "window entries must be in commit order".into(),
            ));
        }
        self.by_key.insert(entry.key.clone(), entry.position);
        self.entry_bytes = self.entry_bytes.saturating_add(entry_bytes(&entry));
        self.by_position.insert(entry.position, entry);
        // One insertion exceeds the capacity by at most one key.
        if self.by_position.len() > self.capacity
            && let Some((_, evicted)) = self.by_position.pop_first()
        {
            self.by_key.remove(&evicted.key);
            self.entry_bytes = self.entry_bytes.saturating_sub(entry_bytes(&evicted));
        }
        Ok(())
    }

    /// Adds the key of `record`, if it has one, at `record.after`. Used when
    /// committing and when replaying the log.
    ///
    /// # Errors
    ///
    /// As [`insert`](Self::insert).
    pub fn observe(&mut self, record: &LogRecord) -> Result<(), WalError> {
        match &record.idempotency {
            None => Ok(()),
            Some(stamp) => self.insert(WindowEntry {
                key: stamp.key.clone(),
                request_digest: stamp.request_digest.clone(),
                position: record.after,
                outcomes: record.outcomes.clone(),
            }),
        }
    }
}

/// The heap bytes an entry adds to an [`IdempotencyWindow`]: its key twice
/// (the entry and the key map), its digest and its outcomes.
fn entry_bytes(entry: &WindowEntry) -> u64 {
    (entry.key.len() as u64)
        .saturating_mul(2)
        .saturating_add(entry.request_digest.len() as u64)
        .saturating_add(entry.outcomes.len() as u64)
}

/// An upper estimate of the node bytes of a `BTreeMap<CommitPosition,
/// WindowEntry>` with `len` entries. A node holds at most 11 entries and
/// every node but the root at least 5, so there are at most `len / 5 + 1`
/// leaves; internal nodes, each with at least 6 children, add at most a
/// fifth more. Each node is counted as an internal one (entries, parent
/// link, lengths and 12 child pointers).
fn btree_bytes(len: usize) -> u64 {
    if len == 0 {
        return 0;
    }
    const NODE: u64 = (11 * (size_of::<CommitPosition>() + size_of::<WindowEntry>())
        + 13 * size_of::<usize>()
        + 8) as u64;
    let leaves = len as u64 / 5 + 1;
    (leaves + leaves.div_ceil(5)).saturating_mul(NODE)
}

/// Estimated bytes of the key map's table holding `items` entries: its
/// buckets (a power of two, at most 7/8 full from 8 buckets on, as in
/// hashbrown) times the entry size plus one control byte, and one 16-byte
/// control group. Zero for an unallocated table.
fn table_bytes(items: usize) -> u64 {
    let buckets = match items {
        0 => return 0,
        1..=3 => 4,
        4..=7 => 8,
        _ => items.saturating_mul(8).div_ceil(7).next_power_of_two(),
    } as u64;
    buckets
        .saturating_mul((size_of::<(String, CommitPosition)>() + 1) as u64)
        .saturating_add(16)
}

#[cfg(test)]
mod tests;
