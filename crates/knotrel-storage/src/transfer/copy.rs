//! The destination side of a transfer: the migration copy.

use std::fmt;
use std::fs;
use std::io::{self, Read};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::error::TransferError;
use super::mark::{
    CopyMark, CopyState, MARK_TEMP_FILE, MIGRATION_MARK_FILE, publish_mark, read_mark_with,
};
use super::source::RecordChunk;
use crate::checkpoint::{CheckpointStore, decode_checkpoint};
use crate::error::{CorruptKind, IoOp, StoreError};
use crate::format::{ImageLimits, decode};
use crate::fsio::{Fs, RealFs};
use crate::image::ImageCollector;
use crate::local::{LocalStore, LocalStoreOptions};
use crate::store::{SnapshotId, SnapshotStore};
use crate::wal::segment::{Next, SegmentReader};
use crate::wal::{
    CommitPosition, LocalLogOptions, LocalLogStore, LogStore, RETAINED_CHECKPOINTS, WalError,
};

/// The directory of a copy's log, in the copy's directory.
pub const WAL_DIR: &str = "wal";
/// The directory of a copy's checkpoints, in the copy's directory.
pub const SNAPSHOTS_DIR: &str = "snapshots";

/// Makes the file system of each store of a copy (several stores share one
/// fault plan in tests).
type FsFactory = Arc<dyn Fn() -> Box<dyn Fs> + Send + Sync>;

/// Options of a [`MigrationCopy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CopyOptions {
    /// Options of the copy's log; use the destination's own log options, so
    /// the copy is the log the graph keeps once claimed.
    pub log: LocalLogOptions,
    /// Limits checked when the received checkpoint is decoded, before
    /// anything is allocated for its nodes and edges.
    pub limits: ImageLimits,
}

/// What a published (or verified) migration copy holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyReport {
    /// The graph.
    pub graph_id: String,
    /// The position of the copied checkpoint, C.
    pub checkpoint_position: CommitPosition,
    /// The final position P: the copy holds every record from C to P.
    pub final_position: CommitPosition,
    /// Number of records after C, up to P.
    pub records: u64,
    /// Number of keys in the checkpoint's idempotency window; the window at
    /// P is that window plus the keys of the records, which recovery rebuilds.
    pub window_keys: usize,
}

/// A migration copy being received on the destination (ADR 0028 decision
/// 2): a checkpoint and the log records after it, under a migration mark.
///
/// Steps: [`create`](Self::create), [`receive_checkpoint`](Self::receive_checkpoint)
/// once, [`receive_records`](Self::receive_records) for every chunk, then
/// [`publish`](Self::publish) at the final position P. The copy holds the
/// locks of its checkpoint store and log while it is open; drop it before
/// [`claim_migration_copy`], [`verify_migration_copy`] or
/// [`delete_migration_copy`].
///
/// The copy of a graph without a log (a `source_managed` graph) receives one
/// snapshot image instead: [`create`](Self::create),
/// [`receive_image`](Self::receive_image), then
/// [`publish_image`](Self::publish_image) at P.
///
/// After any error the caller either retries the step where the error says
/// so ([`TransferError::Overlap`]), or gives the copy up and deletes it
/// ([`delete`](Self::delete)).
pub struct MigrationCopy {
    dir: PathBuf,
    mark: CopyMark,
    options: CopyOptions,
    fs: Box<dyn Fs>,
    new_fs: FsFactory,
    checkpoints: LocalStore,
    /// The log, created with the checkpoint.
    log: Option<LocalLogStore>,
    /// The copied checkpoint's position and window size.
    checkpoint: Option<(CommitPosition, usize)>,
    /// The received image's identifier in the checkpoint store.
    image: Option<SnapshotId>,
}

impl fmt::Debug for MigrationCopy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MigrationCopy")
            .field("dir", &self.dir)
            .field("mark", &self.mark)
            .field("received", &self.received_position())
            .finish_non_exhaustive()
    }
}

impl MigrationCopy {
    /// Creates the migration copy of graph `graph_id` in the new directory
    /// `dir` (its parent is created if needed). The first file written is
    /// the migration mark, in the [`CopyState::Receiving`] state, published
    /// durably; then the checkpoint store is created in [`SNAPSHOTS_DIR`].
    ///
    /// # Errors
    ///
    /// - [`TransferError::InvalidId`] for an empty or too long identifier;
    /// - [`TransferError::AlreadyExists`] if `dir` exists: a copy never
    ///   writes over anything;
    /// - [`TransferError::Io`] or [`TransferError::Store`] if a file cannot
    ///   be written; the new directory is then removed (best effort).
    pub fn create(
        dir: impl AsRef<Path>,
        graph_id: &str,
        migration_id: &str,
        options: CopyOptions,
    ) -> Result<Self, TransferError> {
        Self::create_with(
            dir.as_ref(),
            graph_id,
            migration_id,
            options,
            Arc::new(|| Box::new(RealFs)),
        )
    }

    /// [`create`](Self::create) over injected file systems.
    pub(crate) fn create_with(
        dir: &Path,
        graph_id: &str,
        migration_id: &str,
        options: CopyOptions,
        new_fs: FsFactory,
    ) -> Result<Self, TransferError> {
        let mark = CopyMark {
            graph_id: graph_id.to_owned(),
            migration_id: migration_id.to_owned(),
            state: CopyState::Receiving,
        };
        mark.validate()?;
        // A directory without a parent is the root, which always exists.
        fs::create_dir_all(dir.parent().unwrap_or(dir))
            .and_then(|()| fs::create_dir(dir))
            .map_err(|e| match e.kind() {
                io::ErrorKind::AlreadyExists => TransferError::AlreadyExists,
                _ => TransferError::io(IoOp::CreateDir, &e),
            })?;
        let created = (|| {
            let fs = new_fs();
            publish_mark(fs.as_ref(), dir, &mark)?;
            let checkpoints = LocalStore::open_with(
                &dir.join(SNAPSHOTS_DIR),
                checkpoint_options(&options),
                new_fs(),
            )?;
            Ok((fs, checkpoints))
        })();
        match created {
            Ok((fs, checkpoints)) => Ok(Self {
                dir: dir.to_path_buf(),
                mark,
                options,
                fs,
                new_fs,
                checkpoints,
                log: None,
                checkpoint: None,
                image: None,
            }),
            Err(error) => {
                // The directory is new and ours; a leftover is removed by
                // delete_migration_copy.
                let _ = fs::remove_dir_all(dir);
                Err(error)
            }
        }
    }

    /// The copy's directory.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The copy's current mark.
    #[must_use]
    pub fn mark(&self) -> &CopyMark {
        &self.mark
    }

    /// The position of the received checkpoint, C, once received.
    #[must_use]
    pub fn checkpoint_position(&self) -> Option<CommitPosition> {
        self.checkpoint.map(|(position, _)| position)
    }

    /// The position after the last record received: the next chunk must
    /// start there. `None` until the checkpoint is received.
    #[must_use]
    pub fn received_position(&self) -> Option<CommitPosition> {
        self.log.as_ref().map(LogStore::appended_position)
    }

    /// Verifies the checkpoint of `len` bytes read from `reader` (written by
    /// [`TransferSource::write_checkpoint`](super::TransferSource::write_checkpoint)),
    /// publishes it in the copy's checkpoint store, and creates the copy's
    /// log at its position C. Returns C.
    ///
    /// The checkpoint is verified completely (checksums, structure, limits,
    /// window) before anything is published; it is held in memory once
    /// while it is published again.
    ///
    /// # Errors
    ///
    /// - [`TransferError::InvalidState`] if a checkpoint was already
    ///   received;
    /// - [`TransferError::Store`] if it is invalid
    ///   ([`StoreError::Corrupt`], [`StoreError::NotACheckpoint`],
    ///   [`StoreError::LimitExceeded`]...) or cannot be published;
    /// - [`TransferError::GraphMismatch`] if it belongs to another graph;
    /// - [`TransferError::Log`] if the log cannot be created.
    pub fn receive_checkpoint<R: Read>(
        &mut self,
        reader: R,
        len: u64,
    ) -> Result<CommitPosition, TransferError> {
        if self.checkpoint.is_some() || self.log.is_some() || self.image.is_some() {
            return Err(TransferError::InvalidState(
                "the checkpoint was already received",
            ));
        }
        let (position, window_keys) = store_checkpoint(
            &self.checkpoints,
            &self.mark.graph_id,
            &self.options.limits,
            reader,
            len,
        )?;
        let log = LocalLogStore::create_with(
            &self.dir.join(WAL_DIR),
            &self.mark.graph_id,
            position,
            self.options.log,
            (self.new_fs)(),
        )?;
        self.log = Some(log);
        self.checkpoint = Some((position, window_keys));
        Ok(position)
    }

    /// Verifies the record chunk of `len` bytes read from `reader` (written
    /// by [`TransferSource::write_records`](super::TransferSource::write_records))
    /// and appends its records to the copy's log. The records are made
    /// durable by [`publish`](Self::publish).
    ///
    /// Every frame's checksum and every position is checked as it is read.
    /// The records before a damaged frame stay appended: they verified, and
    /// [`received_position`](Self::received_position) says where the next
    /// chunk starts.
    ///
    /// # Errors
    ///
    /// - [`TransferError::InvalidState`] before the checkpoint or after the
    ///   publication;
    /// - [`TransferError::Gap`] if the chunk starts after the copy's end,
    ///   and [`TransferError::Overlap`] if it starts before it; nothing is
    ///   appended;
    /// - [`TransferError::GraphMismatch`] if the chunk names another graph;
    /// - [`TransferError::Log`] with [`WalError::Corrupt`] if the header or
    ///   a frame is damaged, truncated, or does not continue the positions,
    ///   [`WalError::RecordTooLarge`] for a record over the log's bound, or
    ///   any error of the copy's log.
    pub fn receive_records<R: Read>(
        &mut self,
        reader: R,
        len: u64,
    ) -> Result<RecordChunk, TransferError> {
        if self.is_published() {
            return Err(TransferError::InvalidState("the copy is already published"));
        }
        let Some(log) = &self.log else {
            return Err(TransferError::InvalidState(
                "records cannot be received before the checkpoint",
            ));
        };
        append_chunk(log, &self.options.log, reader, len)
    }

    /// Publishes the copy at the final position P (ADR 0028 decision 3):
    ///
    /// 1. checks that the copy ends exactly at `final_position`;
    /// 2. syncs the log;
    /// 3. reads the checkpoint list and every record from C to P back from
    ///    disk, verifying their checksums and positions;
    /// 4. publishes the mark in the [`CopyState::Published`] state,
    ///    atomically and durably.
    ///
    /// Only after the last step is the copy published; until then a crash
    /// leaves a [`CopyState::Receiving`] copy, which is deleted.
    ///
    /// # Cost
    ///
    /// One read of the records after C and of the checkpoints' files (the
    /// checkpoint list verifies each of them).
    ///
    /// # Errors
    ///
    /// - [`TransferError::InvalidState`] before the checkpoint, or if the
    ///   copy is already published;
    /// - [`TransferError::FinalPosition`] if the copy does not end at P;
    ///   nothing is synced or published, and more records can still be
    ///   received;
    /// - [`TransferError::Log`] or [`TransferError::Store`] if the sync or
    ///   the verification fails;
    /// - [`TransferError::Io`] if the mark cannot be published. The copy
    ///   stays [`CopyState::Receiving`] (or, if only the final directory sync
    ///   failed, may be found published after a crash: the records are
    ///   durable either way).
    pub fn publish(&mut self, final_position: CommitPosition) -> Result<CopyReport, TransferError> {
        if self.is_published() {
            return Err(TransferError::InvalidState("the copy is already published"));
        }
        let (Some(log), Some((checkpoint, _))) = (&self.log, self.checkpoint) else {
            return Err(TransferError::InvalidState(
                "the copy cannot be published before the checkpoint",
            ));
        };
        let reached = log.appended_position();
        if reached != final_position {
            return Err(TransferError::FinalPosition {
                expected: final_position,
                reached,
            });
        }
        log.sync()?;
        let report = verify_stores(
            &self.mark.graph_id,
            &self.checkpoints,
            log,
            checkpoint,
            final_position,
        )?;
        let published = CopyMark {
            state: CopyState::Published {
                checkpoint,
                final_position,
            },
            ..self.mark.clone()
        };
        publish_mark(self.fs.as_ref(), &self.dir, &published)?;
        self.mark = published;
        Ok(report)
    }

    /// Closes the copy and deletes it with [`delete_migration_copy`], after
    /// an abort.
    ///
    /// # Errors
    ///
    /// As [`delete_migration_copy`].
    pub fn delete(self) -> Result<(), TransferError> {
        let dir = self.dir.clone();
        drop(self);
        delete_migration_copy(dir).map(drop)
    }

    /// Verifies the snapshot image of `len` bytes read from `reader` (in the
    /// image format of [`encode`](crate::encode)) and publishes it, durably,
    /// in the copy's checkpoint store: the copy of a graph without a log, a
    /// `source_managed` graph (ADR 0028 decision 3). Returns the image's
    /// identifier in that store.
    ///
    /// The image is verified completely (checksums, structure, limits,
    /// graph) before it is published; it is held in memory once while it is
    /// published again.
    ///
    /// # Errors
    ///
    /// - [`TransferError::InvalidState`] if a checkpoint or an image was
    ///   already received;
    /// - [`TransferError::Store`] if it is invalid ([`StoreError::Corrupt`],
    ///   [`StoreError::LimitExceeded`]...) or cannot be published;
    /// - [`TransferError::GraphMismatch`] if it belongs to another graph.
    pub fn receive_image<R: Read>(
        &mut self,
        reader: R,
        len: u64,
    ) -> Result<SnapshotId, TransferError> {
        if self.checkpoint.is_some() || self.image.is_some() {
            return Err(TransferError::InvalidState(
                "the copy already holds a graph",
            ));
        }
        let mut collector = ImageCollector::new();
        let header = decode(reader, len, &self.options.limits, &mut collector)?;
        if header.identity.graph_id != self.mark.graph_id {
            return Err(TransferError::GraphMismatch {
                expected: self.mark.graph_id.clone(),
                found: header.identity.graph_id,
            });
        }
        let image = collector.into_image()?;
        let id = self.checkpoints.publish(&mut image.source())?.snapshot.id;
        self.image = Some(id);
        Ok(id)
    }

    /// Publishes the mark of a copy holding a received image in the
    /// [`CopyState::Image`] state with P, durably: from then on the copy is
    /// complete, and the caller resolves the move.
    ///
    /// # Errors
    ///
    /// - [`TransferError::InvalidState`] before the image, or if the copy is
    ///   already published;
    /// - [`TransferError::Io`] if the mark cannot be published; the copy
    ///   stays [`CopyState::Receiving`] (or, if only the final directory sync
    ///   failed, may be found published after a crash: the image is durable
    ///   either way).
    pub fn publish_image(&mut self, position: u64) -> Result<(), TransferError> {
        if self.is_published() {
            return Err(TransferError::InvalidState("the copy is already published"));
        }
        if self.image.is_none() {
            return Err(TransferError::InvalidState(
                "the copy cannot be published before the image",
            ));
        }
        let published = CopyMark {
            state: CopyState::Image { position },
            ..self.mark.clone()
        };
        publish_mark(self.fs.as_ref(), &self.dir, &published)?;
        self.mark = published;
        Ok(())
    }

    fn is_published(&self) -> bool {
        !matches!(self.mark.state, CopyState::Receiving)
    }
}

/// Verifies the checkpoint of `len` bytes read from `reader`, which must
/// belong to graph `graph_id`, and publishes it in `checkpoints`. Returns its
/// position and the number of keys in its idempotency window.
pub(super) fn store_checkpoint<R: Read>(
    checkpoints: &LocalStore,
    graph_id: &str,
    limits: &ImageLimits,
    reader: R,
    len: u64,
) -> Result<(CommitPosition, usize), TransferError> {
    let mut collector = ImageCollector::new();
    let (header, state) = decode_checkpoint(reader, len, limits, &mut collector)?;
    let state = state.ok_or(StoreError::NotACheckpoint)?;
    if header.identity.graph_id != graph_id {
        return Err(TransferError::GraphMismatch {
            expected: graph_id.to_owned(),
            found: header.identity.graph_id,
        });
    }
    let image = collector.into_image()?;
    checkpoints.publish_checkpoint(&state, &mut image.source())?;
    Ok((state.position, state.window.len()))
}

/// Verifies the record chunk of `len` bytes read from `reader` and appends
/// its records to `log`, without a sync; see
/// [`MigrationCopy::receive_records`].
pub(super) fn append_chunk<R: Read>(
    log: &LocalLogStore,
    options: &LocalLogOptions,
    reader: R,
    len: u64,
) -> Result<RecordChunk, TransferError> {
    let expected = log.appended_position();
    let mut reader = SegmentReader::new(reader, len, expected);
    let base = reader.header(log.graph_id()).map_err(|error| match error {
        WalError::GraphMismatch { expected, found } => {
            TransferError::GraphMismatch { expected, found }
        }
        other => TransferError::Log(other),
    })?;
    if base > expected {
        return Err(TransferError::Gap {
            requested: expected,
            available: base,
        });
    }
    if base < expected {
        return Err(TransferError::Overlap {
            expected,
            found: base,
        });
    }
    let corrupt = |offset, kind| {
        TransferError::Log(WalError::Corrupt {
            segment: base,
            offset,
            kind,
        })
    };
    if let Some(epoch) = reader.base_epoch() {
        // An empty log starts at the checkpoint and learns its epoch here.
        if expected == log.first_position() {
            log.set_base_epoch(epoch)?;
        } else if epoch != log.epochs().last_epoch() {
            return Err(corrupt(0, CorruptKind::InvalidValue));
        }
    }
    let max_body = u64::from(options.max_record_bytes);
    let mut chunk = RecordChunk {
        from: base,
        to: base,
        records: 0,
        bytes: len,
    };
    loop {
        match reader.next(max_body)? {
            Next::End => return Ok(chunk),
            Next::Record { record, offset } => {
                if record.before != chunk.to {
                    return Err(corrupt(offset, CorruptKind::PositionGap));
                }
                log.append(&record)?;
                chunk.to = record.after;
                chunk.records += 1;
            }
            // In a chunk of known length, an incomplete frame is
            // truncation in transit, never a torn tail.
            Next::Torn { offset, kind } => return Err(corrupt(offset, kind)),
        }
    }
}

/// The options of a copy's checkpoint store: the retention of a durable
/// graph, so the claimed copy keeps the same rule.
pub(super) fn checkpoint_options(options: &CopyOptions) -> LocalStoreOptions {
    LocalStoreOptions {
        keep: NonZeroUsize::new(RETAINED_CHECKPOINTS).unwrap_or(NonZeroUsize::MIN),
        limits: options.limits,
    }
}

/// Checks that `checkpoints` hold a checkpoint at C and that `log` holds
/// every record from C to P durably, reading the records back: the log
/// verifies every checksum and position it reads ([`LogStore::read_from`]).
///
/// `O(records after C + checkpoint files)` time, constant memory beyond one
/// record.
fn verify_stores(
    graph_id: &str,
    checkpoints: &dyn CheckpointStore,
    log: &dyn LogStore,
    checkpoint: CommitPosition,
    final_position: CommitPosition,
) -> Result<CopyReport, TransferError> {
    let window_keys = checkpoints
        .checkpoints()?
        .into_iter()
        .find(|info| info.position == checkpoint)
        .map(|info| info.window_keys)
        .ok_or(TransferError::Store(StoreError::NotFound))?;
    // The log returns its records contiguously, each with its checksum
    // verified, up to its durable position.
    let mut records = 0u64;
    let end = log.read_from(checkpoint, &mut |_| {
        records += 1;
        Ok(())
    })?;
    if end != final_position {
        return Err(TransferError::FinalPosition {
            expected: final_position,
            reached: end,
        });
    }
    Ok(CopyReport {
        graph_id: graph_id.to_owned(),
        checkpoint_position: checkpoint,
        final_position,
        records,
        window_keys,
    })
}

/// The published mark of copy `dir`, checked against `graph_id`.
fn published_mark(
    fs: &dyn Fs,
    dir: &Path,
    graph_id: &str,
) -> Result<(CopyMark, CommitPosition, CommitPosition), TransferError> {
    let mark = read_mark_with(fs, dir)?.ok_or(TransferError::NotAMigrationCopy)?;
    if mark.graph_id != graph_id {
        return Err(TransferError::GraphMismatch {
            expected: graph_id.to_owned(),
            found: mark.graph_id,
        });
    }
    match mark.state {
        CopyState::Published {
            checkpoint,
            final_position,
        } => Ok((mark, checkpoint, final_position)),
        CopyState::Receiving => Err(TransferError::InvalidState("the copy is not published")),
        CopyState::Image { .. } => Err(TransferError::InvalidState(
            "the copy holds an image, not a log",
        )),
    }
}

/// Verifies the published migration copy of graph `graph_id` in `dir`
/// again, for example after the destination restarted: opens its log
/// (which checks every record and truncates nothing that was synced) and its
/// checkpoint store, and checks, as [`MigrationCopy::publish`] did, that the
/// checkpoint at C and every record from C to P are there.
///
/// The copy must not be open: this takes its stores' locks.
///
/// # Errors
///
/// - [`TransferError::NotAMigrationCopy`] without a mark;
/// - [`TransferError::GraphMismatch`] if the mark names another graph;
/// - [`TransferError::InvalidState`] if the copy is not published;
/// - [`TransferError::FinalPosition`], [`TransferError::Log`] or
///   [`TransferError::Store`] if the stores do not hold what the mark says;
/// - the mark errors of [`read_copy_mark`](super::read_copy_mark).
pub fn verify_migration_copy(
    dir: impl AsRef<Path>,
    graph_id: &str,
    options: CopyOptions,
) -> Result<CopyReport, TransferError> {
    let dir = dir.as_ref();
    let (_, checkpoint, final_position) = published_mark(&RealFs, dir, graph_id)?;
    let checkpoints = LocalStore::open(dir.join(SNAPSHOTS_DIR), checkpoint_options(&options))?;
    let (log, _) = LocalLogStore::open(dir.join(WAL_DIR), graph_id, options.log)?;
    verify_stores(graph_id, &checkpoints, &log, checkpoint, final_position)
}

/// Claims the published migration copy of graph `graph_id` in `dir`, once
/// the destination owns the graph: verifies it as
/// [`verify_migration_copy`] does, then removes its migration mark durably.
/// From then on `dir` holds an ordinary durable graph ([`WAL_DIR`] and
/// [`SNAPSHOTS_DIR`]), and recovery restores the checkpoint at C and
/// replays the records up to P. Returns what the copy holds.
///
/// Claiming an already claimed directory is refused: it has no mark.
///
/// # Errors
///
/// Those of [`verify_migration_copy`]; nothing is changed then.
/// [`TransferError::Io`] if the mark cannot be removed or the directory
/// cannot be synced: the copy then stays marked (or, after a failed
/// directory sync, may be found marked after a crash, and is claimed again).
pub fn claim_migration_copy(
    dir: impl AsRef<Path>,
    graph_id: &str,
    options: CopyOptions,
) -> Result<CopyReport, TransferError> {
    claim_with(&RealFs, dir.as_ref(), graph_id, options)
}

/// [`claim_migration_copy`] over an injected file system for the mark.
pub(crate) fn claim_with(
    fs: &dyn Fs,
    dir: &Path,
    graph_id: &str,
    options: CopyOptions,
) -> Result<CopyReport, TransferError> {
    let report = verify_migration_copy(dir, graph_id, options)?;
    fs.remove(&dir.join(MIGRATION_MARK_FILE))
        .map_err(|e| TransferError::io(IoOp::Remove, &e))?;
    fs.sync_dir(dir)
        .map_err(|e| TransferError::io(IoOp::SyncDir, &e))?;
    Ok(report)
}

/// Deletes the migration copy in `dir`, after an abort or a failed copy, and
/// returns whether there was anything to delete.
///
/// The graph files go first and the mark last, so an interrupted deletion
/// leaves a directory that is still marked, and is deleted again. A
/// directory with a damaged mark is deleted too: a damaged mark still marks
/// a copy. A directory without a mark is deleted only if it holds nothing
/// but the mark's temporary file (a copy whose creation was interrupted);
/// any other unmarked directory may be a graph, and is refused.
///
/// The copy must not be open in this process.
///
/// ```
/// use knotrel_storage::transfer::{CopyOptions, MigrationCopy, delete_migration_copy};
/// # let root = std::env::temp_dir().join(format!("knotrel-delete-doc-{}", std::process::id()));
/// drop(MigrationCopy::create(&root, "g_1", "move-1", CopyOptions::default())?);
/// assert!(delete_migration_copy(&root)?);
/// assert!(!root.exists());
/// assert!(!delete_migration_copy(&root)?);
/// # Ok::<(), knotrel_storage::transfer::TransferError>(())
/// ```
///
/// # Errors
///
/// - [`TransferError::NotAMigrationCopy`] for an unmarked directory that
///   holds other files; nothing is removed;
/// - [`TransferError::Io`] if the mark cannot be read or a file cannot be
///   removed; what was removed before stays removed, and the mark stays.
pub fn delete_migration_copy(dir: impl AsRef<Path>) -> Result<bool, TransferError> {
    delete_with(&RealFs, dir.as_ref())
}

/// [`delete_migration_copy`] reading the directory and its mark through
/// `fs`.
pub(crate) fn delete_with(fs: &dyn Fs, dir: &Path) -> Result<bool, TransferError> {
    let names = match fs.list(dir) {
        Ok(names) => names,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(TransferError::io(IoOp::List, &e)),
    };
    let marked = match read_mark_with(fs, dir) {
        Ok(mark) => mark.is_some(),
        Err(TransferError::CorruptMark(_) | TransferError::UnsupportedMarkVersion { .. }) => true,
        Err(error) => return Err(error),
    };
    delete_marked(fs, dir, &names, marked, MIGRATION_MARK_FILE, MARK_TEMP_FILE)
}

/// Deletes the copy in `dir`, which holds the files `names`, the mark last.
/// A directory without a mark (`marked`) is refused if it holds anything but
/// the mark's temporary file.
pub(super) fn delete_marked(
    fs: &dyn Fs,
    dir: &Path,
    names: &[String],
    marked: bool,
    mark: &str,
    temp: &str,
) -> Result<bool, TransferError> {
    if !marked && names.iter().any(|name| name != temp) {
        return Err(TransferError::NotAMigrationCopy);
    }
    let remove = |path: &Path| -> Result<(), TransferError> {
        let removed = if path.is_dir() {
            fs::remove_dir_all(path)
        } else {
            fs::remove_file(path)
        };
        removed.map_err(|e| TransferError::io(IoOp::Remove, &e))
    };
    for name in names.iter().filter(|name| *name != mark) {
        remove(&dir.join(name))?;
    }
    if marked {
        remove(&dir.join(mark))?;
    }
    fs::remove_dir(dir).map_err(|e| TransferError::io(IoOp::Remove, &e))?;
    // Best effort: the deletion is complete either way, and a copy that
    // reappears after a crash is still marked or empty.
    let _ = fs.sync_dir(dir.parent().unwrap_or(dir));
    Ok(true)
}
