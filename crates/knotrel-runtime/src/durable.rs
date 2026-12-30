//! The durable commit path of a `knotrel/wal` graph
//! ([ADR 0019](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0019-durable-writes.md),
//! [ADR 0049](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0049-reads-during-a-durable-commit.md)).
//!
//! A [`DurableLog`] lives inside the graph's state `S`, under the graph lock,
//! next to the engine. It owns the graph's log store, its checkpoint store and
//! its mutation [`IdempotencyWindow`].
//!
//! # Commit path
//!
//! A change becomes visible, and is answered, only after its record is durable
//! (ADR 0019, decision 3). There are two ways to do that.
//!
//! **Planned** (ADR 0049), for groups whose outcomes can be computed without
//! changing the engine. The writer with the graph's turn computes the outcomes
//! and builds the records under the shared lock, appends and syncs them with
//! [`LogAppender::persist`] and no graph lock, then under the exclusive lock
//! applies each batch and [adopts](DurableLog::adopt) its record. Readers run
//! during the sync and see the state before the group. See
//! [`GroupPlan`](crate::GroupPlan).
//!
//! **Locked**, for every other write. The writer, holding the exclusive graph
//! lock:
//!
//! 1. classifies the request's idempotency key with [`DurableLog::lookup`];
//! 2. applies the batch to the engine (validation, graph limits and memory
//!    accounting run here);
//! 3. if the batch changed the graph, [stages](DurableLog::stage) its record,
//!    which appends it to the log (not durable yet) and adds its key to the
//!    window;
//! 4. [syncs](DurableLog::sync) the log once for every staged record, still
//!    holding the lock, and only then releases the lock and responds.
//!
//! [`Job::write_group`](crate::Job::write_group) runs steps 1–3 for every write
//! queued on the graph and step 4 once for all of them (ADR 0019, decision 4,
//! group commit).
//!
//! Any error while appending or syncing, or a planned batch that cannot be
//! applied with the outcomes already in the log, fails the log for good ([`DurableLog::is_failed`])
//! and the graph must be failed before its lock is released (decision 5): the
//! in-memory state then holds batches whose durability is unknown, and it is
//! never served again. The sync is never retried; the graph comes back only
//! through [`recover`].
//!
//! # Checkpoints
//!
//! A checkpoint is an image of the graph at a commit position, with the
//! idempotency window at that position (decision 7, integration specification
//! section 2.3). [`DurableLog::begin_checkpoint`] captures the position and
//! the window under the graph's read lock, where the caller also copies the
//! engine; [`CheckpointTicket::publish`] then publishes the copy off-lock and
//! removes the log segments that the two newest published checkpoints cover
//! (section 2.4), respecting truncation holds. One checkpoint of a graph runs
//! at a time.
//!
//! # Recovery
//!
//! [`recover`] restores the newest usable checkpoint (falling back to the
//! older retained one), replays every later record of the log, checks that
//! each replayed record reaches the logged position with the logged outcomes,
//! and rebuilds the window. It never returns an uncertain state: a gap, a
//! corrupt record, a record whose replay differs, or a checkpoint the log does
//! not reach is an error.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use knotrel_storage::checkpoint::{CheckpointInfo, CheckpointState, CheckpointStore};
use knotrel_storage::wal::{
    CommitPosition, IdempotencyLookup, IdempotencyWindow, LogRecord, LogStore, WalError,
};
use knotrel_storage::{ImageCollector, ImageSource, LogicalImage, PublishReport, StoreError};

use crate::replicate::{CommitGate, Waiting};

/// Options of a [`DurableLog`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DurableOptions {
    /// Log bytes written since the newest published checkpoint after which
    /// [`DurableLog::checkpoint_due`] reports a checkpoint as due
    /// (`KNOTREL_WAL_CHECKPOINT_BYTES`); `0` disables automatic checkpoints.
    pub checkpoint_bytes: u64,
    /// Number of distinct keys of the idempotency window; the server uses
    /// [`knotrel_storage::wal::IDEMPOTENCY_WINDOW_KEYS`].
    pub window_keys: usize,
}

impl Default for DurableOptions {
    fn default() -> Self {
        Self {
            checkpoint_bytes: 64 * 1024 * 1024,
            window_keys: knotrel_storage::wal::IDEMPOTENCY_WINDOW_KEYS,
        }
    }
}

/// The log of a durable graph failed: an append, write or sync error, or a
/// record the log refused after its batch had been applied.
///
/// The outcome of every batch staged since the last successful sync is
/// unknown. The graph must be failed before its lock is released, and comes
/// back only through [`recover`] (ADR 0019, decision 5).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DurabilityError {
    cause: WalError,
    unconfirmed: bool,
}

impl DurabilityError {
    /// The log error that failed the graph.
    #[must_use]
    pub fn cause(&self) -> &WalError {
        &self.cause
    }

    /// The error of a graph that could not apply a durable group of writes as
    /// planned ([`GroupPlan::diverged`](crate::GroupPlan::diverged)): its
    /// memory is behind its log, so it must be failed and recovered.
    #[must_use]
    pub fn diverged() -> Self {
        Self {
            unconfirmed: false,
            cause: WalError::InvalidRecord(
                "a durable write could not be applied to the graph in memory as planned".into(),
            ),
        }
    }
}

impl DurabilityError {
    fn of(cause: WalError) -> Self {
        Self {
            cause,
            unconfirmed: false,
        }
    }

    /// The error of records that are synced here, but that this node stopped
    /// waiting for the graph's other nodes to confirm. The log is intact;
    /// whether the records are committed is for the next leader to decide.
    #[must_use]
    pub fn unconfirmed() -> Self {
        Self {
            cause: WalError::InvalidRecord("the other nodes did not confirm the records".into()),
            unconfirmed: true,
        }
    }

    /// Whether this is [`Self::unconfirmed`], not a failure of the log.
    #[must_use]
    pub fn is_unconfirmed(&self) -> bool {
        self.unconfirmed
    }
}

impl fmt::Display for DurabilityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.unconfirmed {
            return write!(f, "the commit is not confirmed: {}", self.cause);
        }
        write!(f, "the graph's log failed: {}", self.cause)
    }
}

impl std::error::Error for DurabilityError {}

/// What a durable graph's stores are, shared by its [`DurableLog`] and its
/// [`CheckpointTicket`]s.
struct Shared {
    graph_id: String,
    log: Arc<dyn LogStore>,
    checkpoints: Arc<dyn CheckpointStore + Send + Sync>,
    options: DurableOptions,
    /// Position of the newest checkpoint published durably (or the position
    /// recovery started from).
    checkpointed: AtomicU64,
    /// Set while a checkpoint is being taken.
    busy: AtomicBool,
}

/// The durable part of a `knotrel/wal` graph's state (ADR 0019). It lives
/// inside the graph's state `S`, under the graph lock, next to the engine,
/// and owns the graph's log store, its checkpoint store and its mutation
/// [`IdempotencyWindow`].
///
/// # Commit path
///
/// For each mutating request the writer, holding the exclusive graph lock:
///
/// 1. classifies the request's idempotency key with [`DurableLog::lookup`];
/// 2. applies the batch to the engine (validation, graph limits and memory
///    accounting run here);
/// 3. if the batch changed the graph, [stages](DurableLog::stage) its record,
///    which appends it to the log (not durable yet) and adds its key to the
///    window;
/// 4. [syncs](DurableLog::sync) the log once for every staged record, still
///    holding the lock, and only then releases the lock and responds.
///
/// Readers take the same lock, so a change becomes visible only after its
/// record is durable (decision 3). [`Job::write_group`](crate::Job::write_group)
/// runs steps 1–3 for every write queued on the graph and step 4 once for all
/// of them (decision 4, group commit).
///
/// Any error of steps 3 or 4 fails the log for good ([`DurableLog::is_failed`])
/// and the graph must be failed before its lock is released (decision 5): the
/// in-memory state then holds batches whose durability is unknown, and it is
/// never served again. The sync is never retried; the graph comes back only
/// through [`recover`].
///
///
/// Its position is the graph's `state_version` (integration specification,
/// section 2.2). Built only by [`recover`].
pub struct DurableLog {
    shared: Arc<Shared>,
    window: IdempotencyWindow,
    /// After the last staged record.
    position: CommitPosition,
    /// Whether records were staged since the last successful sync.
    unsynced: bool,
    failure: Option<DurabilityError>,
    /// Decides when synced records are committed; `None` without replication.
    gate: Option<Arc<dyn CommitGate>>,
    /// The epoch of the next record.
    epoch: u64,
}

impl fmt::Debug for DurableLog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DurableLog")
            .field("graph_id", &self.shared.graph_id)
            .field("position", &self.position)
            .field("window_keys", &self.window.len())
            .field("failed", &self.failure.is_some())
            .finish()
    }
}

impl DurableLog {
    /// The graph's identifier, as recorded in its log and checkpoints.
    #[must_use]
    pub fn graph_id(&self) -> &str {
        &self.shared.graph_id
    }

    /// The commit position after the last staged record. With the graph
    /// lock free and the log not failed, it is the durable position.
    #[must_use]
    pub fn position(&self) -> CommitPosition {
        self.position
    }

    /// The epoch that the next record must carry: that of the gate, or the
    /// newest in the log, which goes on carrying epochs after replication is
    /// turned off (ADR 0056 decision 6). 0 for a graph never replicated.
    #[must_use]
    pub fn record_epoch(&self) -> u64 {
        self.epoch
    }

    /// Commits through `gate` from now on, or on this node alone with `None`.
    /// Call it under the exclusive lock with no staged record.
    pub fn replicate_through(&mut self, gate: Option<Arc<dyn CommitGate>>) {
        if let Some(gate) = &gate {
            self.epoch = self.epoch.max(gate.epoch());
        }
        self.gate = gate;
    }

    /// Whether the log commits through a gate.
    #[must_use]
    pub fn is_replicated(&self) -> bool {
        self.gate.is_some()
    }

    /// Whether a new write could commit now.
    #[must_use]
    pub fn accepts_writes(&self) -> bool {
        self.gate.as_ref().is_none_or(|gate| gate.accepts_writes())
    }

    /// Waits until every synced record is committed ([`CommitGate`]). Returns
    /// at once without a gate.
    ///
    /// # Errors
    ///
    /// [`DurabilityError::unconfirmed`] if the wait ended without a commit.
    /// The log is failed from then on.
    pub fn replicate(&mut self, waiting: &mut Waiting<'_>) -> Result<(), DurabilityError> {
        self.check()?;
        let committed = self
            .gate
            .as_ref()
            .is_none_or(|gate| gate.commit(self.position, waiting));
        if committed {
            return Ok(());
        }
        let error = DurabilityError::unconfirmed();
        self.failure = Some(error.clone());
        Err(error)
    }

    /// The graph's log store, for backups (listing segments and placing
    /// truncation holds, ADR 0021).
    #[must_use]
    pub fn log(&self) -> &Arc<dyn LogStore> {
        &self.shared.log
    }

    /// The graph's checkpoint store, for backups: a backup copies its newest
    /// published checkpoint (ADR 0021).
    #[must_use]
    pub fn checkpoints(&self) -> &Arc<dyn CheckpointStore + Send + Sync> {
        &self.shared.checkpoints
    }

    /// The options the log was recovered with.
    #[must_use]
    pub fn options(&self) -> DurableOptions {
        self.shared.options
    }

    /// The mutation idempotency window.
    #[must_use]
    pub fn window(&self) -> &IdempotencyWindow {
        &self.window
    }

    /// Classifies a request carrying idempotency `key` and `request_digest`:
    /// absent (apply it), a replay of a committed request (answer its stored
    /// outcomes and apply nothing), or a conflict with a different request
    /// (`idempotency_key_reused`). Keys staged in the current critical
    /// section are already in the window.
    #[must_use]
    pub fn lookup(&self, key: &str, request_digest: &[u8]) -> IdempotencyLookup<'_> {
        self.window.lookup(key, request_digest)
    }

    /// Whether the log has failed; the graph must then be failed too.
    #[must_use]
    pub fn is_failed(&self) -> bool {
        self.failure.is_some()
    }

    /// The error that failed the log, if any.
    #[must_use]
    pub fn failure(&self) -> Option<&DurabilityError> {
        self.failure.as_ref()
    }

    /// Appends the record of a batch that has just been applied and changed
    /// the graph, and adds its idempotency key to the window. The record is
    /// not durable until [`Self::sync`] returns.
    ///
    /// `record.before` must be [`Self::position`]; the position becomes
    /// `record.after`.
    ///
    /// # Errors
    ///
    /// A [`DurabilityError`] for any refusal or failure of the log, including
    /// a record that breaks its rules: the batch is already applied, so the
    /// state no longer matches the log. The log is failed from then on and
    /// every later call returns the same error.
    pub fn stage(&mut self, record: LogRecord) -> Result<(), DurabilityError> {
        self.check()?;
        let result = (|| {
            if record.before != self.position {
                return Err(WalError::PositionMismatch {
                    expected: self.position,
                    found: record.before,
                });
            }
            self.shared.log.append(&record)?;
            Ok(())
        })();
        match result {
            Ok(()) => {
                self.unsynced = true;
                self.position = record.after;
                // The record is in the log; a window refusal (a key already
                // present, which `lookup` rules out) cannot unwind it.
                if let Err(error) = self.window.observe(&record) {
                    return Err(self.fail(error));
                }
                Ok(())
            }
            Err(error) => Err(self.fail(error)),
        }
    }

    /// Makes every staged record durable, once for all of them, and returns
    /// the durable position. Does nothing when nothing was staged.
    ///
    /// # Errors
    ///
    /// A [`DurabilityError`] if the sync fails; the log is failed from then
    /// on and the sync is never retried.
    pub fn sync(&mut self) -> Result<CommitPosition, DurabilityError> {
        self.check()?;
        if !self.unsynced {
            return Ok(self.position);
        }
        match self.shared.log.sync() {
            Ok(durable) if durable == self.position => {
                self.unsynced = false;
                Ok(durable)
            }
            Ok(durable) => Err(self.fail(WalError::PositionMismatch {
                expected: self.position,
                found: durable,
            })),
            Err(error) => Err(self.fail(error)),
        }
    }

    /// A handle that appends and syncs records with no graph lock, for writes
    /// that are planned but not applied yet ([ADR 0049]). Until every record
    /// is [adopted](Self::adopt), nothing else may write to the log: the
    /// caller has the graph's turn ([`Job::write_planned_fenced`]).
    ///
    /// [ADR 0049]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0049-reads-during-a-durable-commit.md
    /// [`Job::write_planned_fenced`]: crate::Job::write_planned_fenced
    #[must_use]
    pub fn appender(&self) -> LogAppender {
        LogAppender {
            gate: self.gate.clone(),
            shared: Arc::clone(&self.shared),
            position: self.position,
        }
    }

    /// Records that the batch of `record`, already durable through a
    /// [`LogAppender`], has just been applied: moves the position and adds its
    /// key to the window.
    ///
    /// # Errors
    ///
    /// A [`DurabilityError`] if the record does not start at
    /// [`Self::position`] or its key is already in the window. The log is
    /// failed from then on.
    pub fn adopt(&mut self, record: &LogRecord) -> Result<(), DurabilityError> {
        self.check()?;
        if record.before != self.position {
            return Err(self.fail(WalError::PositionMismatch {
                expected: self.position,
                found: record.before,
            }));
        }
        self.position = record.after;
        self.window
            .observe(record)
            .map_err(|error| self.fail(error))
    }

    /// Log bytes written after the newest published checkpoint: the sizes of
    /// the segments holding a record after it (so it can exceed the records'
    /// own size by up to one segment).
    #[must_use]
    pub fn bytes_since_checkpoint(&self) -> u64 {
        let checkpointed = CommitPosition::new(self.shared.checkpointed.load(Ordering::Acquire));
        if self.position <= checkpointed {
            return 0;
        }
        self.shared
            .log
            .segments_from(checkpointed)
            .map(|segments| segments.iter().map(|segment| segment.size_bytes).sum())
            .unwrap_or(0)
    }

    /// Whether an automatic checkpoint is due: automatic checkpoints are on,
    /// the log grew by at least [`DurableOptions::checkpoint_bytes`] since
    /// the newest published checkpoint, and no checkpoint is in progress.
    #[must_use]
    pub fn checkpoint_due(&self) -> bool {
        let threshold = self.shared.options.checkpoint_bytes;
        threshold > 0
            && self.failure.is_none()
            && !self.shared.busy.load(Ordering::Acquire)
            && self.bytes_since_checkpoint() >= threshold
    }

    /// Starts a checkpoint at the current position: call it under the graph's
    /// read lock (or the write lock, between batches), and copy the engine
    /// under the same lock. Returns `None` if a checkpoint of this graph is
    /// already in progress or the log has failed.
    ///
    /// Every visible change is already durable, so the copy contains nothing
    /// that is missing from the log (section 2.3).
    #[must_use]
    pub fn begin_checkpoint(&self) -> Option<CheckpointTicket> {
        if self.failure.is_some() || self.unsynced {
            return None;
        }
        self.shared
            .busy
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()?;
        Some(CheckpointTicket {
            shared: Arc::clone(&self.shared),
            state: CheckpointState {
                position: self.position,
                window: self.window.clone(),
            },
        })
    }

    fn check(&self) -> Result<(), DurabilityError> {
        match &self.failure {
            Some(error) => Err(error.clone()),
            None => Ok(()),
        }
    }

    fn fail(&mut self, cause: WalError) -> DurabilityError {
        let error = DurabilityError::of(cause);
        self.failure = Some(error.clone());
        error
    }
}

/// Appends and syncs records before their batches are applied; see
/// [`DurableLog::appender`].
pub struct LogAppender {
    shared: Arc<Shared>,
    gate: Option<Arc<dyn CommitGate>>,
    /// After the last appended record.
    position: CommitPosition,
}

impl fmt::Debug for LogAppender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LogAppender")
            .field("graph_id", &self.shared.graph_id)
            .field("position", &self.position)
            .finish()
    }
}

impl LogAppender {
    /// Appends `records` in order, then syncs once. Does nothing without
    /// records.
    ///
    /// # Errors
    ///
    /// A [`DurabilityError`] for any refusal or failure of the log. Whether
    /// the records are durable is then unknown, and the graph must be failed.
    pub fn persist(&mut self, records: &[LogRecord]) -> Result<(), DurabilityError> {
        if records.is_empty() {
            return Ok(());
        }
        let failed = DurabilityError::of;
        for record in records {
            if record.before != self.position {
                return Err(failed(WalError::PositionMismatch {
                    expected: self.position,
                    found: record.before,
                }));
            }
            self.shared.log.append(record).map_err(failed)?;
            self.position = record.after;
        }
        match self.shared.log.sync().map_err(failed)? {
            durable if durable == self.position => Ok(()),
            durable => Err(failed(WalError::PositionMismatch {
                expected: self.position,
                found: durable,
            })),
        }
    }
}

impl LogAppender {
    /// Whether [`Self::replicate`] waits for other nodes.
    #[must_use]
    pub fn is_replicated(&self) -> bool {
        self.gate.is_some()
    }

    /// Waits until every appended record is committed; see
    /// [`DurableLog::replicate`].
    ///
    /// # Errors
    ///
    /// [`DurabilityError::unconfirmed`] if the wait ended without a commit;
    /// the graph must be failed.
    pub fn replicate(&self, waiting: &mut Waiting<'_>) -> Result<(), DurabilityError> {
        match &self.gate {
            Some(gate) if !gate.commit(self.position, waiting) => {
                Err(DurabilityError::unconfirmed())
            }
            _ => Ok(()),
        }
    }
}

/// A checkpoint in progress, from [`DurableLog::begin_checkpoint`]. While it
/// exists no other checkpoint of the graph starts; dropping it ends the
/// checkpoint, published or not.
pub struct CheckpointTicket {
    shared: Arc<Shared>,
    state: CheckpointState,
}

impl fmt::Debug for CheckpointTicket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CheckpointTicket")
            .field("graph_id", &self.shared.graph_id)
            .field("position", &self.state.position)
            .finish()
    }
}

impl Drop for CheckpointTicket {
    fn drop(&mut self) {
        self.shared.busy.store(false, Ordering::Release);
    }
}

/// A published checkpoint, from [`CheckpointTicket::publish`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct CheckpointReport {
    /// The store's report of the publication.
    pub published: PublishReport,
    /// The commit position the checkpoint covers.
    pub position: CommitPosition,
    /// Keys of the idempotency window it carries.
    pub window_keys: usize,
    /// Log segments removed after the publication.
    pub removed_segments: usize,
    /// Why segment removal failed, if it did. The checkpoint is published
    /// all the same; the segments are removed after a later checkpoint.
    pub retention_error: Option<String>,
}

/// Why a checkpoint was not published. The graph and its earlier checkpoints
/// are unchanged.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CheckpointError {
    /// The image does not describe this graph at the ticket's position.
    Mismatch(String),
    /// The checkpoint store failed.
    Store(StoreError),
}

impl fmt::Display for CheckpointError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Mismatch(reason) => write!(f, "checkpoint image mismatch: {reason}"),
            Self::Store(error) => write!(f, "checkpoint publication failed: {error}"),
        }
    }
}

impl std::error::Error for CheckpointError {}

impl CheckpointTicket {
    /// The commit position the checkpoint covers.
    #[must_use]
    pub fn position(&self) -> CommitPosition {
        self.state.position
    }

    /// The graph's identifier, which the image must carry.
    #[must_use]
    pub fn graph_id(&self) -> &str {
        &self.shared.graph_id
    }

    /// Publishes `image`, the copy of the engine taken with this ticket,
    /// durably (temporary file, sync, rename, directory sync), then removes
    /// the log segments at or below the retained floor that no truncation
    /// hold covers (sections 2.3 and 2.4). Blocking: call it off-lock, on a
    /// worker thread.
    ///
    /// # Errors
    ///
    /// [`CheckpointError::Mismatch`] if the image names another graph;
    /// [`CheckpointError::Store`] if the publication fails. Segment removal
    /// errors do not fail the checkpoint ([`CheckpointReport::retention_error`]).
    pub fn publish(self, image: &LogicalImage) -> Result<CheckpointReport, CheckpointError> {
        let identity = &image.header().identity;
        if identity.graph_id != self.shared.graph_id {
            return Err(CheckpointError::Mismatch(format!(
                "image of graph {:?}, expected {:?}",
                identity.graph_id, self.shared.graph_id
            )));
        }
        self.publish_source(&mut image.source())
    }

    /// [`Self::publish`] from any image source.
    ///
    /// # Errors
    ///
    /// As [`Self::publish`], except that the graph identifier is checked only
    /// by the store when the checkpoint is restored.
    pub fn publish_source(
        self,
        source: &mut dyn ImageSource,
    ) -> Result<CheckpointReport, CheckpointError> {
        let shared = &self.shared;
        let published = shared
            .checkpoints
            .publish_checkpoint(&self.state, source)
            .map_err(CheckpointError::Store)?;
        shared
            .checkpointed
            .fetch_max(self.state.position.get(), Ordering::AcqRel);
        let (removed_segments, retention_error) = match shared.checkpoints.retained_floor() {
            Ok(Some(floor)) => match shared.log.remove_segments(floor) {
                Ok(removed) => (removed, None),
                Err(error) => (0, Some(error.to_string())),
            },
            Ok(None) => (0, None),
            Err(error) => (0, Some(error.to_string())),
        };
        Ok(CheckpointReport {
            published,
            position: self.state.position,
            window_keys: self.state.window.len(),
            removed_segments,
            retention_error,
        })
    }
}

/// Why [`recover`] refused to open a graph. The graph must not be served.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RecoveryError {
    /// The log could not be read: a corrupt record that is not the torn
    /// tail, an I/O error, or a failed store.
    Log(WalError),
    /// The checkpoints could not be listed.
    Checkpoints(StoreError),
    /// The records after the starting point are no longer in the log (the
    /// segments are gone), or the newest checkpoint is ahead of the log.
    Gap {
        /// The position replay must start from.
        needed: CommitPosition,
        /// The oldest position the log can replay from.
        first: CommitPosition,
        /// The log's durable position.
        durable: CommitPosition,
    },
    /// No checkpoint could be restored and the log does not start at the
    /// graph's creation; the reason of the last restore failure.
    Restore(String),
    /// Replaying the record ending at `position` failed or gave a different
    /// result than the one logged.
    Replay {
        /// The logged position after the record.
        position: CommitPosition,
        /// What differed.
        reason: String,
    },
}

impl fmt::Display for RecoveryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Log(error) => write!(f, "cannot read the log: {error}"),
            Self::Checkpoints(error) => write!(f, "cannot list the checkpoints: {error}"),
            Self::Gap {
                needed,
                first,
                durable,
            } => write!(
                f,
                "the log cannot replay from position {needed}: it holds positions {first} to {durable}"
            ),
            Self::Restore(reason) => write!(f, "no checkpoint could be restored: {reason}"),
            Self::Replay { position, reason } => {
                write!(
                    f,
                    "replay of the record ending at {position} failed: {reason}"
                )
            }
        }
    }
}

impl std::error::Error for RecoveryError {}

/// What [`recover`] did.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct RecoveryReport {
    /// The position of the checkpoint restored, `None` if replay started
    /// from the empty graph.
    pub checkpoint: Option<CommitPosition>,
    /// Newer checkpoints that could not be restored, with the reason; the
    /// older retained one was used instead.
    pub skipped_checkpoints: Vec<(CommitPosition, String)>,
    /// Number of records replayed.
    pub replayed: u64,
    /// The recovered position: the end of the log, except after
    /// [`recover_committed`].
    pub position: CommitPosition,
}

/// A recovered durable graph: its state, its [`DurableLog`] and a report.
#[derive(Debug)]
#[non_exhaustive]
pub struct Recovered<S> {
    /// The graph's state at [`RecoveryReport::position`].
    pub state: S,
    /// The commit path, ready for the next record.
    pub log: DurableLog,
    /// What recovery did.
    pub report: RecoveryReport,
}

/// The stores and options of a durable graph to [`recover`].
#[derive(Clone)]
pub struct DurableStores {
    /// The graph's identifier, as recorded in its files.
    pub graph_id: String,
    /// The graph's opened log (its torn tail already truncated by the open).
    pub log: Arc<dyn LogStore>,
    /// The graph's checkpoint store, keeping
    /// [`knotrel_storage::wal::RETAINED_CHECKPOINTS`] checkpoints.
    pub checkpoints: Arc<dyn CheckpointStore + Send + Sync>,
    /// The options of the commit path.
    pub options: DurableOptions,
}

impl fmt::Debug for DurableStores {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DurableStores")
            .field("graph_id", &self.graph_id)
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

/// Rebuilds a durable graph from its newest usable checkpoint and the later
/// log records (ADR 0019 decision 7, integration specification sections 2.2
/// to 2.4). Blocking: call it on a worker thread, before the graph serves.
///
/// - `build` makes the state at a position from a restored checkpoint image,
///   or the empty graph (`None`, position zero) when replay starts at the
///   graph's creation. An error falls back to the older retained
///   checkpoint, then to the empty graph if the log still starts at zero.
/// - `replay` applies one logged record to the state, compares the outcomes
///   with the logged ones and returns the position after it: the runtime
///   checks it equals `record.after`. An error or a different position fails
///   recovery.
///
/// Cost: one full read of each checkpoint tried, plus `O(records)` replay;
/// the restored image is held in memory while `build` runs.
///
/// # Errors
///
/// A [`RecoveryError`]; the graph must then not be served (it is reported
/// as failed), and its files are left as they are.
pub fn recover<S>(
    stores: DurableStores,
    build: impl FnMut(Option<&LogicalImage>, CommitPosition) -> Result<S, String>,
    replay: impl FnMut(&mut S, &LogRecord) -> Result<CommitPosition, String>,
) -> Result<Recovered<S>, RecoveryError> {
    recover_until(stores, None, build, replay)
}

/// [`recover`] for a replica's copy (ADR 0056), whose log may end with records
/// that are not known to be committed: replays those up to `known`, or up to
/// the newest checkpoint if that is later, since a checkpoint holds committed
/// records only.
///
/// The [`DurableLog`] is then at a position before the end of its log. It
/// follows the log with [`DurableLog::adopt`] and takes checkpoints at its own
/// position. It refuses to write until it has reached the end.
///
/// # Errors
///
/// Those of [`recover`].
pub fn recover_committed<S>(
    stores: DurableStores,
    known: CommitPosition,
    build: impl FnMut(Option<&LogicalImage>, CommitPosition) -> Result<S, String>,
    replay: impl FnMut(&mut S, &LogRecord) -> Result<CommitPosition, String>,
) -> Result<Recovered<S>, RecoveryError> {
    recover_until(stores, Some(known), build, replay)
}

fn recover_until<S>(
    stores: DurableStores,
    known: Option<CommitPosition>,
    mut build: impl FnMut(Option<&LogicalImage>, CommitPosition) -> Result<S, String>,
    mut replay: impl FnMut(&mut S, &LogRecord) -> Result<CommitPosition, String>,
) -> Result<Recovered<S>, RecoveryError> {
    let log = &stores.log;
    let first = log.first_position();
    let durable = log.durable_position();
    let mut infos: Vec<CheckpointInfo> = stores
        .checkpoints
        .checkpoints()
        .map_err(RecoveryError::Checkpoints)?;
    infos.sort_by_key(|info| std::cmp::Reverse(info.position));
    let newest = infos.first().map_or(CommitPosition::ZERO, |i| i.position);
    let until = known.map_or(durable, |known| known.max(newest).min(durable));
    let mut skipped = Vec::new();
    let mut start: Option<(S, IdempotencyWindow, CommitPosition, bool)> = None;
    for info in &infos {
        if info.position > durable {
            // A checkpoint copies only durable state: a log that does not
            // reach it has lost acknowledged records.
            return Err(RecoveryError::Gap {
                needed: info.position,
                first,
                durable,
            });
        }
        if info.position < first {
            skipped.push((info.position, "its records are no longer in the log".into()));
            continue;
        }
        let mut collector = ImageCollector::new();
        let restored = stores
            .checkpoints
            .restore_checkpoint(info, &stores.graph_id, &mut collector)
            .map_err(|error| error.to_string())
            .and_then(|window| {
                let image = collector.into_image().map_err(|error| error.to_string())?;
                let state = build(Some(&image), info.position)?;
                Ok((state, window))
            });
        match restored {
            Ok((state, window)) => {
                start = Some((state, window, info.position, true));
                break;
            }
            Err(reason) => skipped.push((info.position, reason)),
        }
    }
    let (mut state, mut window, mut position, from_checkpoint) = match start {
        Some(start) => start,
        None if first == CommitPosition::ZERO => {
            let state = build(None, CommitPosition::ZERO).map_err(RecoveryError::Restore)?;
            (
                state,
                IdempotencyWindow::with_capacity(stores.options.window_keys),
                CommitPosition::ZERO,
                false,
            )
        }
        None => {
            return Err(match skipped.last() {
                Some((_, reason)) => RecoveryError::Restore(reason.clone()),
                None => RecoveryError::Gap {
                    needed: CommitPosition::ZERO,
                    first,
                    durable,
                },
            });
        }
    };
    let checkpoint = from_checkpoint.then_some(position);
    // A restored window keeps the capacity it was written with; apply ours.
    if window.capacity() != stores.options.window_keys {
        let mut resized = IdempotencyWindow::with_capacity(stores.options.window_keys);
        for entry in window.iter() {
            resized.insert(entry.clone()).map_err(RecoveryError::Log)?;
        }
        window = resized;
    }
    let mut replayed = 0u64;
    let mut failure: Option<RecoveryError> = None;
    let mut stopped = false;
    let read = log.read_from(position, &mut |record| {
        if record.after > until {
            stopped = true;
            return Err(WalError::InvalidRecord("end of the replay".into()));
        }
        let reached = match replay(&mut state, &record) {
            Ok(reached) => reached,
            Err(reason) => {
                failure = Some(RecoveryError::Replay {
                    position: record.after,
                    reason,
                });
                return Err(WalError::InvalidRecord("replay failed".into()));
            }
        };
        if record.before != position || reached != record.after {
            failure = Some(RecoveryError::Replay {
                position: record.after,
                reason: format!(
                    "the record goes from {} to {}, replay went from {position} to {reached}",
                    record.before, record.after
                ),
            });
            return Err(WalError::InvalidRecord("replay diverged".into()));
        }
        window.observe(&record)?;
        position = record.after;
        replayed += 1;
        Ok(())
    });
    if let Some(failure) = failure {
        return Err(failure);
    }
    if !stopped && (read.map_err(RecoveryError::Log)? != durable || position != durable) {
        return Err(RecoveryError::Gap {
            needed: position,
            first,
            durable,
        });
    }
    Ok(Recovered {
        state,
        log: opened_log(stores, window, checkpoint, position),
        report: RecoveryReport {
            checkpoint,
            skipped_checkpoints: skipped,
            replayed,
            position,
        },
    })
}

/// The commit path of a graph at `position`, all of it durable, whose newest
/// checkpoint is at `checkpoint`.
fn opened_log(
    stores: DurableStores,
    window: IdempotencyWindow,
    checkpoint: Option<CommitPosition>,
    position: CommitPosition,
) -> DurableLog {
    let epoch = stores.log.epochs().last_epoch();
    DurableLog {
        gate: None,
        epoch,
        shared: Arc::new(Shared {
            graph_id: stores.graph_id,
            log: stores.log,
            checkpoints: stores.checkpoints,
            options: stores.options,
            checkpointed: AtomicU64::new(checkpoint.unwrap_or(CommitPosition::ZERO).get()),
            busy: AtomicBool::new(false),
        }),
        window,
        position,
        unsynced: false,
        failure: None,
    }
}

/// Opens the commit path of a graph whose files hold one checkpoint of
/// `node_count` nodes and `edge_count` edges, with no idempotency key, and an
/// empty log that starts at its position, when the caller already has the
/// state built from the same content. Unlike [`recover`], it does not restore
/// the checkpoint. Blocking.
///
/// The checkpoint is read once and verified: checksums, structure, graph
/// identifier and counts.
///
/// # Errors
///
/// A [`RecoveryError`] if the files are not that; the graph must then not be
/// served from them.
pub fn open_checkpointed(
    stores: DurableStores,
    node_count: u64,
    edge_count: u64,
) -> Result<(DurableLog, RecoveryReport), RecoveryError> {
    let (first, durable) = (stores.log.first_position(), stores.log.durable_position());
    let infos = stores
        .checkpoints
        .checkpoints()
        .map_err(RecoveryError::Checkpoints)?;
    let [info] = &infos[..] else {
        return Err(RecoveryError::Restore(format!(
            "expected one usable checkpoint, found {}",
            infos.len()
        )));
    };
    let position = info.position;
    if first != position || durable != position {
        return Err(RecoveryError::Gap {
            needed: position,
            first,
            durable,
        });
    }
    let header = &info.snapshot.header;
    if header.identity.graph_id != stores.graph_id
        || (header.node_count, header.edge_count) != (node_count, edge_count)
        || info.window_keys != 0
    {
        return Err(RecoveryError::Restore(
            "the checkpoint does not hold the expected graph".into(),
        ));
    }
    let window = IdempotencyWindow::with_capacity(stores.options.window_keys);
    let report = RecoveryReport {
        checkpoint: Some(position),
        skipped_checkpoints: Vec::new(),
        replayed: 0,
        position,
    };
    let log = opened_log(stores, window, Some(position), position);
    Ok((log, report))
}
