//! Local filesystem log store.

use std::collections::BTreeMap;
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};

use super::segment::{
    FRAME_HEADER_LEN, Next, SegmentReader, body_len, encode_header, encode_record,
};
use super::{
    CommitPosition, EpochHistory, HoldId, LogRecord, LogStore, SegmentInfo, WalError, check_epoch,
    segment_deletable,
};
use crate::error::{CorruptKind, IoOp};
use crate::fsio::{
    Fs, RealFs, WriteFile, publish_atomically, remove_if_present, replace_atomically, try_lock,
};
use crate::image::MAX_TEXT_BYTES;

mod diverged;

pub use diverged::SetAside;

/// Default size at which a new segment is started: 64 MiB.
pub const DEFAULT_SEGMENT_BYTES: u64 = 64 * 1024 * 1024;
/// Default bound on the encoded body of one record: 64 MiB.
pub const DEFAULT_MAX_RECORD_BYTES: u32 = 64 * 1024 * 1024;

/// Name of the lock file in the log directory.
const LOCK_FILE: &str = "wal.lock";
/// Prefix of segment file names.
const SEGMENT_PREFIX: &str = "segment-";
/// Extension of segment file names.
const SEGMENT_SUFFIX: &str = ".knrw";
/// Extension appended to a segment name while its header is written.
const TEMP_SUFFIX: &str = ".tmp";
/// Digits of the zero-padded base position in a file name.
const POSITION_DIGITS: usize = 20;
/// Bytes of records between two marks of a segment ([`Segment::marks`]).
const MARK_EVERY: u64 = 64 * 1024;
/// Why a position inside a record is refused.
const RECORD_AT: &str = "no record ends at the position";

/// Options of a [`LocalLogStore`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalLogOptions {
    /// A new segment is started before an append once the active segment
    /// holds at least one record and this many bytes; default
    /// [`DEFAULT_SEGMENT_BYTES`]. A segment can exceed it by one record.
    pub segment_bytes: u64,
    /// Bound on the encoded body of one record, checked on append and before
    /// any allocation when reading; default [`DEFAULT_MAX_RECORD_BYTES`].
    /// Lowering it below a stored record makes that record unreadable
    /// ([`WalError::RecordTooLarge`]); it is never mistaken for a torn tail.
    pub max_record_bytes: u32,
}

impl Default for LocalLogOptions {
    fn default() -> Self {
        Self {
            segment_bytes: DEFAULT_SEGMENT_BYTES,
            max_record_bytes: DEFAULT_MAX_RECORD_BYTES,
        }
    }
}

/// What [`LocalLogStore::open`] found and repaired.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoveryReport {
    /// The `base` of the oldest segment.
    pub first: CommitPosition,
    /// The position after the last valid record: the durable position of the
    /// opened log.
    pub last: CommitPosition,
    /// Number of segments.
    pub segments: usize,
    /// Number of valid records.
    pub records: u64,
    /// Bytes removed from the end of the last segment (the torn tail); 0 if
    /// the log ended cleanly.
    pub truncated_bytes: u64,
}

/// One segment as the store tracks it.
#[derive(Debug, Clone)]
struct Segment {
    base: CommitPosition,
    /// After the last appended record.
    end: CommitPosition,
    records: u64,
    /// Bytes appended.
    size: u64,
    /// After the last synced record.
    durable_end: CommitPosition,
    /// Bytes synced.
    durable_size: u64,
    durable_records: u64,
    /// Whether the segment is of version 2, whose records carry epochs.
    epochs: bool,
    /// Where records end in the file, about one for every [`MARK_EVERY`]
    /// bytes, in order: a position and its offset. A read starts at the last
    /// one it can, so its cost does not depend on what the segment holds
    /// before: a replica reads after every few writes.
    marks: Vec<(CommitPosition, u64)>,
}

impl Segment {
    /// A durable segment with a header of `size` bytes and no record;
    /// `epochs` if it is of version 2.
    fn empty(base: CommitPosition, size: u64, epochs: bool) -> Self {
        Self {
            base,
            end: base,
            records: 0,
            size,
            durable_end: base,
            durable_size: size,
            durable_records: 0,
            epochs,
            marks: vec![(base, size)],
        }
    }

    /// Counts a record that ends at `end`, at offset `size` of the file.
    fn add(&mut self, end: CommitPosition, size: u64) {
        self.end = end;
        self.records += 1;
        self.size = size;
        if self
            .marks
            .last()
            .is_none_or(|&(_, at)| size - at >= MARK_EVERY)
        {
            self.marks.push((end, size));
        }
    }

    /// The offset from which a read of what is after `position` starts: that
    /// of the last mark at or before it, or of the first record.
    /// `O(log marks)`.
    fn offset_before(&self, position: CommitPosition) -> u64 {
        let after = self.marks.partition_point(|&(end, _)| end <= position);
        self.marks[after.saturating_sub(1)].1
    }

    fn durable_info(&self, active: bool) -> SegmentInfo {
        SegmentInfo {
            base: self.base,
            end: self.durable_end,
            records: self.durable_records,
            size_bytes: self.durable_size,
            active,
        }
    }

    fn mark_durable(&mut self) {
        self.durable_end = self.end;
        self.durable_size = self.size;
        self.durable_records = self.records;
    }
}

struct State {
    /// Never empty: the last segment is the active one.
    segments: Vec<Segment>,
    /// The epochs of the appended records.
    epochs: EpochHistory,
    /// The active segment, open for appending; `None` once the store failed
    /// (a store is returned only with its active segment open).
    active: Option<Box<dyn WriteFile>>,
    holds: BTreeMap<HoldId, CommitPosition>,
    next_hold: u64,
    /// The floor of the last [`LogStore::remove_segments`] call, reused when
    /// a hold is released; `None` until the first call.
    floor: Option<CommitPosition>,
}

impl State {
    fn last(&self) -> &Segment {
        // Never empty, by construction.
        &self.segments[self.segments.len() - 1]
    }

    fn last_mut(&mut self) -> &mut Segment {
        let index = self.segments.len() - 1;
        &mut self.segments[index]
    }

    fn first(&self) -> CommitPosition {
        self.segments[0].base
    }

    fn check_usable(&self) -> Result<(), WalError> {
        self.active.as_ref().map(|_| ()).ok_or(WalError::Failed)
    }

    /// The active segment's file, unless the store failed.
    fn active_file(&mut self) -> Result<&mut Box<dyn WriteFile>, WalError> {
        self.active.as_mut().ok_or(WalError::Failed)
    }

    /// Fails the store and returns `error`.
    fn fail(&mut self, error: WalError) -> WalError {
        self.active = None;
        error
    }
}

/// A [`LogStore`] in one local directory: `graphs/<graph_id>/wal/` in the
/// data directory.
///
/// Layout: `segment-<base>.knrw` (base position zero-padded to 20 digits),
/// `<name>.tmp` while a segment is created, `wal.lock`, and in a replica
/// `diverged-*.knrw` ([`set_aside_after`](Self::set_aside_after)). The segment byte
/// format is described in the [module documentation](super) of version
/// [`SEGMENT_FORMAT_VERSION`](super::SEGMENT_FORMAT_VERSION).
///
/// - **Lock.** [`create`](Self::create) and [`open`](Self::open) take an
///   exclusive advisory lock on `wal.lock`, held until the store is dropped,
///   with the same rules as [`LocalStore`](crate::LocalStore).
/// - **Segments are created atomically**: temporary file, header, sync,
///   rename, directory sync. A segment file therefore always has a complete
///   header, and a damaged header is corruption.
/// - **Append and sync.** [`append`](LogStore::append) writes the frame to
///   the active segment; [`sync`](LogStore::sync) flushes it to stable
///   storage (`F_FULLFSYNC` on Apple platforms). Before a new segment is
///   started, the active one is synced, so only the last segment can ever
///   hold unsynced bytes, and only its tail can be torn.
/// - **Recovery.** [`open`](Self::open) reads every segment and checks every
///   header and record (checksums, structure, contiguous positions, graph
///   ID). At the first invalid frame of the last segment (incomplete, or
///   whose checksum fails) it truncates the segment there: such a record was
///   never acknowledged. It is [`WalError::Corrupt`] instead if the damaged
///   frame is followed by a frame that verifies (a damaged record in the
///   middle of the log, detected when the damaged frame's length survived),
///   if a frame's checksum holds but its content is invalid, or if the
///   invalid frame is in another segment. The price of failing visibly: after
///   a power loss that persisted a later unsynced record but not an earlier
///   one, the log refuses to open although neither was acknowledged. The opened log is synced, so every record it
///   holds is durable before it becomes visible.
/// - **Removal.** Segments are removed oldest first, each followed by a
///   directory sync, so an interruption at any point leaves a contiguous
///   log.
/// - **Reading** ([`read_from`](LogStore::read_from)) happens outside the
///   store's lock, up to the durable size of each segment at the call. It
///   starts at most 64 KiB, or one record, before the position asked for: what
///   the log holds before is not read or checked again. Place a
///   [truncation hold](LogStore::place_hold) first if segments may be
///   removed meanwhile.
/// - **Durability assumptions**: as for [`LocalStore`](crate::LocalStore);
///   on Windows the directory entry is not flushed explicitly.
pub struct LocalLogStore {
    dir: PathBuf,
    graph_id: String,
    options: LocalLogOptions,
    fs: Box<dyn Fs>,
    /// Holds the advisory lock while the store is alive.
    _lock: File,
    state: Mutex<State>,
}

impl std::fmt::Debug for LocalLogStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalLogStore")
            .field("dir", &self.dir)
            .field("graph_id", &self.graph_id)
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

/// The file name of the segment with `base`.
fn segment_name(base: CommitPosition) -> String {
    format!(
        "{SEGMENT_PREFIX}{:0POSITION_DIGITS$}{SEGMENT_SUFFIX}",
        base.get()
    )
}

/// The base of a segment file name, or `None` for any other name.
fn parse_segment_name(name: &str) -> Option<CommitPosition> {
    let digits = name
        .strip_prefix(SEGMENT_PREFIX)?
        .strip_suffix(SEGMENT_SUFFIX)?;
    if digits.len() != POSITION_DIGITS || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok().map(CommitPosition::new)
}

/// Whether `name` is a temporary segment file.
fn is_temp_name(name: &str) -> bool {
    name.strip_suffix(TEMP_SUFFIX)
        .and_then(parse_segment_name)
        .is_some()
}

/// Checks a graph ID for the segment header.
fn check_graph_id(graph_id: &str) -> Result<(), WalError> {
    if graph_id.is_empty() || graph_id.len() > MAX_TEXT_BYTES {
        return Err(WalError::InvalidRecord(
            "graph ID must have 1 to MAX_TEXT_BYTES bytes".into(),
        ));
    }
    Ok(())
}

/// Takes the directory's lock.
fn lock(dir: &Path) -> Result<File, WalError> {
    match try_lock(&dir.join(LOCK_FILE)) {
        Ok(Some(file)) => Ok(file),
        Ok(None) => Err(WalError::Locked),
        Err(e) => Err(WalError::io(IoOp::Lock, &e)),
    }
}

/// What reading a log directory found ([`scan`]).
struct Scan {
    segments: Vec<Segment>,
    epochs: EpochHistory,
    report: RecoveryReport,
    /// The offset of the last segment's torn tail and the file's length.
    truncate_at: Option<(u64, u64)>,
}

/// Reads and verifies every segment in `dir`, in order, and passes each
/// valid record to `visit`, whose error ends the reading. Changes nothing.
fn scan(
    fs: &dyn Fs,
    dir: &Path,
    graph_id: &str,
    options: &LocalLogOptions,
    visit: &mut dyn FnMut(LogRecord) -> Result<(), WalError>,
) -> Result<Scan, WalError> {
    let names = fs.list(dir).map_err(|e| WalError::io(IoOp::List, &e))?;
    let mut bases = Vec::new();
    bases.extend(names.iter().filter_map(|name| parse_segment_name(name)));
    if bases.is_empty() {
        return Err(WalError::NotFound);
    }
    bases.sort_unstable();

    let mut segments: Vec<Segment> = Vec::with_capacity(bases.len());
    let mut epochs = EpochHistory::new(bases[0], 0);
    let mut report = RecoveryReport {
        first: bases[0],
        last: bases[0],
        segments: bases.len(),
        records: 0,
        truncated_bytes: 0,
    };
    let max_body = u64::from(options.max_record_bytes);
    let last_index = bases.len() - 1;
    let mut truncate_at = None;
    for (index, &name_base) in bases.iter().enumerate() {
        let path = dir.join(segment_name(name_base));
        let (reader, file_len) = fs.open(&path).map_err(|e| WalError::io(IoOp::Open, &e))?;
        let mut reader = SegmentReader::new(reader, file_len, name_base);
        let base = reader.header(graph_id)?;
        let corrupt = |offset, kind| WalError::Corrupt {
            segment: name_base,
            offset,
            kind,
        };
        if base != name_base {
            return Err(corrupt(0, CorruptKind::InvalidValue));
        }
        if let Some(previous) = segments.last()
            && previous.end != base
        {
            return Err(corrupt(0, CorruptKind::PositionGap));
        }
        let base_epoch = reader.base_epoch().unwrap_or(0);
        if index == 0 {
            epochs = EpochHistory::new(base, base_epoch);
        } else if base_epoch != epochs.last_epoch() {
            return Err(corrupt(0, CorruptKind::InvalidValue));
        }
        let mut segment = Segment::empty(base, reader.position(), reader.base_epoch().is_some());
        loop {
            match reader.next(max_body)? {
                Next::End => break,
                Next::Record { record, offset } => {
                    if record.before != segment.end {
                        return Err(corrupt(offset, CorruptKind::PositionGap));
                    }
                    if record.epoch < epochs.last_epoch() {
                        return Err(corrupt(offset, CorruptKind::InvalidValue));
                    }
                    epochs.record(record.before, record.epoch);
                    segment.add(record.after, reader.position());
                    visit(record)?;
                }
                Next::Torn { offset, kind } => {
                    if index != last_index {
                        return Err(corrupt(offset, kind));
                    }
                    // A damaged frame followed by a frame that verifies
                    // is in the middle of the log, not its torn tail.
                    if kind == CorruptKind::Checksum {
                        match reader.next(max_body) {
                            Ok(Next::Record { .. }) | Err(WalError::RecordTooLarge { .. }) => {
                                return Err(corrupt(offset, kind));
                            }
                            Ok(_) | Err(WalError::Corrupt { .. }) => {}
                            Err(other) => return Err(other),
                        }
                    }
                    truncate_at = Some((offset, file_len));
                    break;
                }
            }
        }
        segment.mark_durable();
        report.records += segment.records;
        segments.push(segment);
    }
    report.last = segments[last_index].end;
    Ok(Scan {
        segments,
        epochs,
        report,
        truncate_at,
    })
}

/// Verifies the log of graph `graph_id` in `dir` as
/// [`LocalLogStore::open`] does, without changing or locking it: the caller
/// makes sure that nothing writes it. In the report,
/// [`RecoveryReport::truncated_bytes`] is what an open would remove. Reads
/// every record: `O(log bytes)` time, memory for one record. New in 1.9.0,
/// Experimental.
///
/// # Errors
///
/// As [`LocalLogStore::open`], without the lock's.
pub fn verify_log(
    dir: impl AsRef<Path>,
    graph_id: &str,
    options: &LocalLogOptions,
) -> Result<RecoveryReport, WalError> {
    read_log(
        dir,
        graph_id,
        options,
        CommitPosition::ZERO,
        &mut |_| Ok(()),
    )
}

/// [`verify_log`], passing each record that starts at `from` or later to
/// `visit`, in order. New in 1.9.0, Experimental.
///
/// # Errors
///
/// As [`verify_log`], and any error `visit` returns, which stops the
/// reading. A corrupt segment may be found after records of earlier
/// segments were passed: verify the log first if that matters.
pub fn read_log(
    dir: impl AsRef<Path>,
    graph_id: &str,
    options: &LocalLogOptions,
    from: CommitPosition,
    visit: &mut dyn FnMut(LogRecord) -> Result<(), WalError>,
) -> Result<RecoveryReport, WalError> {
    check_graph_id(graph_id)?;
    let dir = dir.as_ref();
    if !dir.is_dir() {
        return Err(WalError::NotFound);
    }
    let mut scan = scan(&RealFs, dir, graph_id, options, &mut |record| {
        if record.before < from {
            return Ok(());
        }
        visit(record)
    })?;
    if let Some((offset, file_len)) = scan.truncate_at {
        scan.report.truncated_bytes = file_len - offset;
    }
    Ok(scan.report)
}

impl LocalLogStore {
    /// Creates the empty log of graph `graph_id` at position `base` in `dir`
    /// (creating the directory if needed), with its first segment durable,
    /// and takes its lock. ADR 0022: a durable graph's empty log exists
    /// before the catalog publication that creates the graph.
    ///
    /// ```
    /// use knotrel_storage::wal::{
    ///     CommitPosition, IdempotencyStamp, LocalLogOptions, LocalLogStore, LogRecord, LogStore,
    /// };
    /// # let dir = std::env::temp_dir().join(format!("knotrel-wal-doc-{}", std::process::id()));
    /// let log = LocalLogStore::create(&dir, "g_1", CommitPosition::ZERO, LocalLogOptions::default())?;
    /// log.append(&LogRecord {
    ///     before: CommitPosition::ZERO,
    ///     after: CommitPosition::new(1),
    ///     operations: b"canonical operations".to_vec(),
    ///     idempotency: Some(IdempotencyStamp { key: "k1".into(), request_digest: vec![7; 32] }),
    ///     outcomes: b"outcomes".to_vec(),
    ///     epoch: 0,
    /// })?;
    /// assert_eq!(log.sync()?, CommitPosition::new(1)); // now it may be acknowledged
    /// drop(log);
    ///
    /// let (log, report) = LocalLogStore::open(&dir, "g_1", LocalLogOptions::default())?;
    /// assert_eq!((report.records, report.truncated_bytes), (1, 0));
    /// let mut replayed = Vec::new();
    /// log.read_from(CommitPosition::ZERO, &mut |record| {
    ///     replayed.push(record);
    ///     Ok(())
    /// })?;
    /// assert_eq!(replayed[0].operations, b"canonical operations");
    /// # drop(log);
    /// # std::fs::remove_dir_all(&dir).ok();
    /// # Ok::<(), knotrel_storage::wal::WalError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// - [`WalError::Locked`] if another owner holds the lock;
    /// - [`WalError::Io`] with kind `AlreadyExists` and [`IoOp::Create`] if
    ///   the directory already holds a segment;
    /// - [`WalError::InvalidRecord`] if `graph_id` is empty or longer than
    ///   [`MAX_TEXT_BYTES`];
    /// - [`WalError::Io`] for any other file-system failure.
    pub fn create(
        dir: impl AsRef<Path>,
        graph_id: &str,
        base: CommitPosition,
        options: LocalLogOptions,
    ) -> Result<Self, WalError> {
        Self::create_with(dir.as_ref(), graph_id, base, options, Box::new(RealFs))
    }

    /// Opens the existing log of graph `graph_id` in `dir`, takes its lock,
    /// verifies every segment and truncates a torn tail (see the type
    /// documentation).
    ///
    /// # Errors
    ///
    /// - [`WalError::NotFound`] if `dir` does not exist or holds no segment;
    /// - [`WalError::Locked`];
    /// - [`WalError::GraphMismatch`] if a segment belongs to another graph;
    /// - [`WalError::UnsupportedVersion`] for an unknown segment version;
    /// - [`WalError::Corrupt`] for an invalid record that is not the torn
    ///   tail, a damaged header, or a gap between positions;
    /// - [`WalError::RecordTooLarge`] for a record over
    ///   [`LocalLogOptions::max_record_bytes`];
    /// - [`WalError::Io`] if reading, truncating or syncing fails.
    pub fn open(
        dir: impl AsRef<Path>,
        graph_id: &str,
        options: LocalLogOptions,
    ) -> Result<(Self, RecoveryReport), WalError> {
        Self::open_with(dir.as_ref(), graph_id, options, Box::new(RealFs))
    }

    /// [`create`](Self::create) with an injected file system.
    pub(crate) fn create_with(
        dir: &Path,
        graph_id: &str,
        base: CommitPosition,
        options: LocalLogOptions,
        fs: Box<dyn Fs>,
    ) -> Result<Self, WalError> {
        check_graph_id(graph_id)?;
        fs::create_dir_all(dir).map_err(|e| WalError::io(IoOp::CreateDir, &e))?;
        let lock = lock(dir)?;
        let names = fs.list(dir).map_err(|e| WalError::io(IoOp::List, &e))?;
        for name in &names {
            if parse_segment_name(name).is_some() {
                return Err(WalError::Io {
                    op: IoOp::Create,
                    kind: io::ErrorKind::AlreadyExists,
                });
            }
            if is_temp_name(name) {
                remove_if_present(fs.as_ref(), &dir.join(name))
                    .map_err(|e| WalError::io(IoOp::Remove, &e))?;
            }
        }
        let store = Self {
            dir: dir.to_path_buf(),
            graph_id: graph_id.to_owned(),
            options,
            fs,
            _lock: lock,
            state: Mutex::new(State {
                segments: Vec::new(),
                epochs: EpochHistory::new(base, 0),
                active: None,
                holds: BTreeMap::new(),
                next_hold: 0,
                floor: None,
            }),
        };
        let (segment, file) = store.new_segment(base, None)?;
        {
            let mut state = store.lock_state();
            state.segments.push(segment);
            state.active = Some(file);
        }
        Ok(store)
    }

    /// [`open`](Self::open) with an injected file system.
    pub(crate) fn open_with(
        dir: &Path,
        graph_id: &str,
        options: LocalLogOptions,
        fs: Box<dyn Fs>,
    ) -> Result<(Self, RecoveryReport), WalError> {
        check_graph_id(graph_id)?;
        if !dir.is_dir() {
            return Err(WalError::NotFound);
        }
        let lock = lock(dir)?;
        let names = fs.list(dir).map_err(|e| WalError::io(IoOp::List, &e))?;
        for name in names.iter().filter(|name| is_temp_name(name)) {
            remove_if_present(fs.as_ref(), &dir.join(name))
                .map_err(|e| WalError::io(IoOp::Remove, &e))?;
        }
        let Scan {
            segments,
            epochs,
            mut report,
            truncate_at,
        } = scan(fs.as_ref(), dir, graph_id, &options, &mut |_| Ok(()))?;
        let last_index = segments.len() - 1;

        let last_path = dir.join(segment_name(segments[last_index].base));
        let mut active = fs
            .open_append(&last_path)
            .map_err(|e| WalError::io(IoOp::Open, &e))?;
        if let Some((offset, file_len)) = &truncate_at {
            active
                .set_len(*offset)
                .map_err(|e| WalError::io(IoOp::Truncate, &e))?;
            report.truncated_bytes = file_len - offset;
        }
        // Whatever survived the crash becomes durable before it is visible.
        active.sync().map_err(|e| WalError::io(IoOp::Sync, &e))?;

        let store = Self {
            dir: dir.to_path_buf(),
            graph_id: graph_id.to_owned(),
            options,
            fs,
            _lock: lock,
            state: Mutex::new(State {
                segments,
                epochs,
                active: Some(active),
                holds: BTreeMap::new(),
                next_hold: 0,
                floor: None,
            }),
        };
        Ok((store, report))
    }

    /// The log directory.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The store options.
    #[must_use]
    pub fn options(&self) -> &LocalLogOptions {
        &self.options
    }

    /// The path of a segment's file, for example for a backup that copies
    /// segments (ADR 0021). Only the first [`SegmentInfo::size_bytes`] bytes
    /// are durable.
    #[must_use]
    pub fn segment_path(&self, segment: &SegmentInfo) -> PathBuf {
        self.dir.join(segment_name(segment.base))
    }

    /// Whether the store failed after an append or sync error.
    #[must_use]
    pub fn is_failed(&self) -> bool {
        self.lock_state().active.is_none()
    }

    /// Records that the graph's record at the log's base was written in
    /// `epoch`, which the log cannot know when it starts at a checkpoint
    /// copied from another node (ADR 0056 decision 6).
    ///
    /// # Errors
    ///
    /// - [`WalError::InvalidRecord`] if the log holds a record;
    /// - [`WalError::Io`] if the segment cannot be replaced; the store is
    ///   then failed;
    /// - [`WalError::Failed`] if the store already failed.
    pub fn set_base_epoch(&self, epoch: u64) -> Result<(), WalError> {
        let mut state = self.lock_state();
        state.check_usable()?;
        if state.first() != state.last().end {
            return Err(WalError::InvalidRecord(
                "the log already holds a record".into(),
            ));
        }
        if state.epochs.last_epoch() == epoch {
            return Ok(());
        }
        self.replace_empty(&mut state, (epoch > 0).then_some(epoch))
            .map_err(|error| state.fail(error))?;
        state.epochs = EpochHistory::new(state.first(), epoch);
        Ok(())
    }

    /// Replaces the active segment, which holds no record, by one whose
    /// header has `epoch`. A crash leaves one or the other.
    fn replace_empty(&self, state: &mut State, epoch: Option<u64>) -> Result<(), WalError> {
        let base = state.last().base;
        // Closed first: Windows does not replace an open file.
        state.active = None;
        let name = segment_name(base);
        let target = self.dir.join(&name);
        let temp = self.dir.join(format!("{name}{TEMP_SUFFIX}"));
        let header = encode_header(base, &self.graph_id, epoch);
        replace_atomically(self.fs.as_ref(), &self.dir, &temp, &target, &header)
            .map_err(|(op, e)| WalError::io(op, &e))?;
        let file = self
            .fs
            .open_append(&target)
            .map_err(|e| WalError::io(IoOp::Open, &e))?;
        *state.last_mut() = Segment::empty(base, header.len() as u64, epoch.is_some());
        state.active = Some(file);
        Ok(())
    }

    /// Creates the segment with `base` atomically, with `epoch` in its
    /// header if given, and opens it for appending.
    fn new_segment(
        &self,
        base: CommitPosition,
        epoch: Option<u64>,
    ) -> Result<(Segment, Box<dyn WriteFile>), WalError> {
        let name = segment_name(base);
        let target = self.dir.join(&name);
        let temp = self.dir.join(format!("{name}{TEMP_SUFFIX}"));
        let header = encode_header(base, &self.graph_id, epoch);
        publish_atomically(self.fs.as_ref(), &self.dir, &temp, &target, &header)
            .map_err(|(op, e)| WalError::io(op, &e))?;
        let file = self
            .fs
            .open_append(&target)
            .map_err(|e| WalError::io(IoOp::Open, &e))?;
        Ok((
            Segment::empty(base, header.len() as u64, epoch.is_some()),
            file,
        ))
    }

    /// Syncs the active segment. An error fails the store: a failed sync is
    /// never retried on the same file, because the kernel may have dropped
    /// the dirty pages (ADR 0019, decision 5).
    fn sync_active(&self, state: &mut State) -> Result<(), WalError> {
        if let Err(e) = state.active_file()?.sync() {
            return Err(state.fail(WalError::io(IoOp::Sync, &e)));
        }
        state.last_mut().mark_durable();
        Ok(())
    }

    /// Syncs the active segment and starts a new one at its end; `epochs` if
    /// its records carry epochs.
    fn roll(&self, state: &mut State, epochs: bool) -> Result<(), WalError> {
        self.sync_active(state)?;
        let epoch = epochs.then(|| state.epochs.last_epoch());
        if state.last().records == 0 {
            // The new segment would have the same base, and so the same name.
            return self.replace_empty(state, epoch);
        }
        let (segment, file) = self.new_segment(state.last().end, epoch)?;
        state.segments.push(segment);
        state.active = Some(file);
        Ok(())
    }

    /// Removes, oldest first, the segments that [`segment_deletable`] allows
    /// for the recorded floor and the current holds, and returns how many.
    ///
    /// The removable segments are a prefix of the log (the rule is monotone
    /// in a segment's end), and each removal is made durable by a directory
    /// sync before the next one, so a crash at any point leaves a contiguous
    /// log. `O(s)` file removals and directory syncs for `s` removed
    /// segments, plus `O(h)` to copy the `h` holds.
    fn remove_covered(&self, state: &mut State) -> Result<usize, WalError> {
        let holds: Vec<CommitPosition> = state.holds.values().copied().collect();
        let mut removed = 0;
        while state.segments.len() > 1 {
            let info = state.segments[0].durable_info(false);
            if !segment_deletable(&info, state.floor, &holds) {
                break;
            }
            let path = self.dir.join(segment_name(info.base));
            remove_if_present(self.fs.as_ref(), &path)
                .map_err(|e| WalError::io(IoOp::Remove, &e))?;
            state.segments.remove(0);
            let first = state.first();
            state.epochs.drop_before(first);
            removed += 1;
            self.fs
                .sync_dir(&self.dir)
                .map_err(|e| WalError::io(IoOp::SyncDir, &e))?;
        }
        Ok(removed)
    }

    fn lock_state(&self) -> MutexGuard<'_, State> {
        // Every mutation either completes or fails the store before it can
        // panic, so the state stays consistent.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl LogStore for LocalLogStore {
    fn graph_id(&self) -> &str {
        &self.graph_id
    }

    fn first_position(&self) -> CommitPosition {
        self.lock_state().first()
    }

    fn appended_position(&self) -> CommitPosition {
        self.lock_state().last().end
    }

    fn durable_position(&self) -> CommitPosition {
        self.lock_state().last().durable_end
    }

    fn epochs(&self) -> EpochHistory {
        self.lock_state().epochs.clone()
    }

    fn append(&self, record: &LogRecord) -> Result<CommitPosition, WalError> {
        let mut state = self.lock_state();
        state.check_usable()?;
        record.validate()?;
        let expected = state.last().end;
        if record.before != expected {
            return Err(WalError::PositionMismatch {
                expected,
                found: record.before,
            });
        }
        check_epoch(record, state.epochs.last_epoch())?;
        let body = body_len(record);
        if body > u64::from(self.options.max_record_bytes) {
            return Err(WalError::RecordTooLarge {
                limit: u64::from(self.options.max_record_bytes),
                found: body,
            });
        }
        let last = state.last();
        let full = last.records > 0 && last.size >= self.options.segment_bytes;
        // Records with an epoch need a segment of version 2.
        let first_epoch = record.epoch > 0 && !state.epochs.is_tagged();
        if (full || first_epoch)
            && let Err(error) = self.roll(&mut state, record.epoch > 0)
        {
            return Err(state.fail(error));
        }
        let frame = encode_record(record);
        if let Err(e) = state.active_file()?.write_all(&frame) {
            return Err(state.fail(WalError::io(IoOp::Write, &e)));
        }
        let segment = state.last_mut();
        segment.add(record.after, segment.size + FRAME_HEADER_LEN + body);
        state.epochs.record(record.before, record.epoch);
        Ok(record.after)
    }

    fn sync(&self) -> Result<CommitPosition, WalError> {
        let mut state = self.lock_state();
        self.sync_active(&mut state)?;
        Ok(state.last().durable_end)
    }

    fn segments_from(&self, position: CommitPosition) -> Result<Vec<SegmentInfo>, WalError> {
        let state = self.lock_state();
        state.check_usable()?;
        let last = state.segments.len() - 1;
        Ok(state
            .segments
            .iter()
            .enumerate()
            .filter(|(index, segment)| segment.durable_end > position || *index == last)
            .map(|(index, segment)| segment.durable_info(index == last))
            .collect())
    }

    fn read_from(
        &self,
        position: CommitPosition,
        visit: &mut dyn FnMut(LogRecord) -> Result<(), WalError>,
    ) -> Result<CommitPosition, WalError> {
        // Base, durable size, epochs, and where to start, of each segment.
        let segments: Vec<(CommitPosition, u64, bool, u64)> = {
            let state = self.lock_state();
            state.check_usable()?;
            let durable = state.last().durable_end;
            if position < state.first() || position > durable {
                return Err(WalError::PositionUnavailable {
                    requested: position,
                    first: state.first(),
                    last: durable,
                });
            }
            state
                .segments
                .iter()
                .filter(|segment| segment.durable_end > position)
                .map(|segment| {
                    let start = segment.offset_before(position);
                    (segment.base, segment.durable_size, segment.epochs, start)
                })
                .collect()
        };
        let max_body = u64::from(self.options.max_record_bytes);
        let mut last = position;
        for (base, size, epochs, start) in segments {
            let reader = self
                .fs
                .open_at(&self.dir.join(segment_name(base)), start)
                .map_err(|e| WalError::io(IoOp::Open, &e))?;
            let mut reader = SegmentReader::resume(reader, start, size, base, epochs);
            loop {
                match reader.next(max_body)? {
                    Next::End => break,
                    Next::Record { record, .. } => {
                        if record.after > position {
                            last = record.after;
                            visit(record)?;
                        }
                    }
                    // Durable bytes verified at open or written by this
                    // store: a damaged frame is corruption since.
                    Next::Torn { offset, kind } => {
                        return Err(WalError::Corrupt {
                            segment: base,
                            offset,
                            kind,
                        });
                    }
                }
            }
        }
        Ok(last)
    }

    fn place_hold(&self, position: CommitPosition) -> Result<HoldId, WalError> {
        let mut state = self.lock_state();
        state.check_usable()?;
        let appended = state.last().end;
        if position < state.first() || position > appended {
            return Err(WalError::PositionUnavailable {
                requested: position,
                first: state.first(),
                last: appended,
            });
        }
        let hold = HoldId::new(state.next_hold);
        state.next_hold += 1;
        state.holds.insert(hold, position);
        Ok(hold)
    }

    fn release_hold(&self, hold: HoldId) -> Result<(), WalError> {
        let mut state = self.lock_state();
        state.holds.remove(&hold).ok_or(WalError::UnknownHold)?;
        // The hold is released whatever happens next. A removal error is not
        // reported here: the segments stay, and the next `remove_segments`
        // call tries again and reports it.
        if state.check_usable().is_ok() {
            let _ = self.remove_covered(&mut state);
        }
        Ok(())
    }

    fn holds(&self) -> Vec<CommitPosition> {
        self.lock_state().holds.values().copied().collect()
    }

    fn remove_segments(&self, floor: CommitPosition) -> Result<usize, WalError> {
        let mut state = self.lock_state();
        state.check_usable()?;
        state.floor = Some(floor);
        self.remove_covered(&mut state)
    }
}

#[cfg(test)]
mod epoch_tests;
#[cfg(test)]
mod tests;
