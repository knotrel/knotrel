//! Taking a backup: copying a checkpoint (or snapshot) and the log records
//! after it into a new backup set.

use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::backup::error::BackupError;
use crate::backup::manifest::{
    BackupFile, BackupGraphRecord, BackupKind, BackupManifest, CHECKPOINT_FILE, FileDigester,
    FileRole, SEGMENTS_DIR, SourceReference,
};
use crate::backup::set::{create_backup_dir_with, publish_manifest_with};
use crate::checkpoint::{CHECKPOINT_FORMAT_VERSION, CheckpointState, CheckpointStore};
use crate::error::{IoOp, StoreError};
use crate::fsio::{Fs, RealFs, WriteFile};
use crate::image::{ImageCollector, LogicalImage};
use crate::store::SnapshotStore;
use crate::wal::segment::{encode_header, encode_record};
use crate::wal::{CommitPosition, HoldId, LogRecord, LogStore, SEGMENT_FORMAT_VERSION, WalError};

/// How many times a backup looks for the newest checkpoint or snapshot
/// again when retention removed the one it found before it could be read.
const PIN_ATTEMPTS: usize = 3;
/// Write buffer of a backup file.
const WRITE_BUFFER: usize = 64 * 1024;

/// What to back up and how to label it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupRequest {
    /// The new backup's ID, also its directory name
    /// ([`check_backup_id`](crate::backup::check_backup_id)).
    pub backup_id: String,
    /// Version of the Knotrel release taking the backup, recorded in the
    /// manifest (for example `1.4.0`).
    pub writer_version: String,
    /// The graph's catalog record. For a durable backup its `GraphId` must
    /// be the log's, and its authority and persistence `knotrel` and `wal`;
    /// for a snapshot backup `external` and `snapshot`.
    pub record: BackupGraphRecord,
}

/// What a completed backup holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackupReport {
    /// The backup set's directory.
    pub dir: PathBuf,
    /// Its published manifest. `end_position` is E, the position the backup
    /// restores to; `completed_at_ms` is the time to report as the last
    /// backup (ADR 0021, decision 8).
    pub manifest: BackupManifest,
    /// Bytes written, the manifest and `SHA256SUMS` excluded.
    pub bytes_written: u64,
    /// Log records copied: those after the checkpoint up to E.
    pub records: u64,
}

/// Takes a backup of a durable graph into `root/<backup_id>/`
/// (ADR 0021, decisions 1 and 2).
///
/// The steps are:
///
/// 1. Find the newest published checkpoint, at position C, and place a
///    truncation hold at C on the log, so no segment holding a record after
///    C can be removed while the backup runs. If retention removed the
///    checkpoint before it could be read, start again with the newest one.
/// 2. Read E, the durable position. Writers keep committing after E; the
///    backup copies nothing after it.
/// 3. Write the checkpoint (with its idempotency window) and the records
///    after C up to E into the set, split where the log's own segments end,
///    syncing every file.
/// 4. Publish the manifest last, then release the hold.
///
/// Restoring the result rebuilds exactly the graph at E, whatever was
/// written after E during the copy. Writers are never blocked: the log is
/// read through [`LogStore::read_from`], and the checkpoint through
/// [`CheckpointStore::restore_checkpoint`], both of which verify what they
/// read.
///
/// # Cost
///
/// The checkpoint is restored into memory and encoded again, so the backup
/// holds one copy of the graph image in memory while it runs; the log
/// records are streamed. Time is `O(checkpoint size + bytes of the records
/// after C)`.
///
/// # Failure
///
/// On any error the hold is released and the incomplete set's directory is
/// removed (best effort): a failed backup never affects the graph and is
/// never a backup.
///
/// # Errors
///
/// - [`BackupError::InvalidManifest`] if the record does not belong to the
///   log's graph or is not a durable graph's, and
///   [`BackupError::InvalidBackupId`] or [`BackupError::AlreadyExists`] for
///   the ID; nothing is written;
/// - [`BackupError::NothingToBackUp`] without a published checkpoint;
/// - [`BackupError::Store`] or [`BackupError::Log`] if the checkpoint or the
///   log cannot be read, the hold cannot be placed, or the log does not hold
///   every record up to E;
/// - [`BackupError::Io`] if writing the set fails.
pub fn take_durable_backup(
    root: &Path,
    request: &BackupRequest,
    checkpoints: &dyn CheckpointStore,
    log: &dyn LogStore,
) -> Result<BackupReport, BackupError> {
    take_durable_backup_with(&RealFs, root, request, checkpoints, log)
}

/// [`take_durable_backup`] over an injectable file system.
pub(crate) fn take_durable_backup_with(
    fs: &dyn Fs,
    root: &Path,
    request: &BackupRequest,
    checkpoints: &dyn CheckpointStore,
    log: &dyn LogStore,
) -> Result<BackupReport, BackupError> {
    check_record(&request.record, BackupKind::Durable)?;
    if request.record.graph_id != log.graph_id() {
        return Err(BackupError::InvalidManifest(
            "the record belongs to another graph than the log".into(),
        ));
    }
    let dir = create_backup_dir_with(fs, root, &request.backup_id)?;
    let result = copy_durable(fs, &dir, request, checkpoints, log);
    finish_or_remove(fs, dir, result)
}

/// Takes a backup of an `external/snapshot` graph into
/// `root/<backup_id>/`: its newest published snapshot, which records the
/// source identity, epoch and position the feeder resumes after (ADR 0021,
/// decision 1). There is no segment, and the checkpoint and end positions
/// are the snapshot's revision.
///
/// The snapshot is restored into memory and encoded again (snapshot format
/// version 1), so the backup holds one copy of the graph image in memory
/// while it runs.
///
/// # Errors
///
/// - [`BackupError::InvalidManifest`] if the record is not an
///   `external/snapshot` graph's, or does not match the snapshot's graph, or
///   the snapshot's revision does not fit a commit position;
///   [`BackupError::InvalidBackupId`] or [`BackupError::AlreadyExists`] for
///   the ID;
/// - [`BackupError::NothingToBackUp`] without a published snapshot;
/// - [`BackupError::Store`] if the snapshot cannot be read;
/// - [`BackupError::Io`] if writing the set fails.
pub fn take_snapshot_backup(
    root: &Path,
    request: &BackupRequest,
    snapshots: &dyn SnapshotStore,
) -> Result<BackupReport, BackupError> {
    take_snapshot_backup_with(&RealFs, root, request, snapshots)
}

/// [`take_snapshot_backup`] over an injectable file system.
pub(crate) fn take_snapshot_backup_with(
    fs: &dyn Fs,
    root: &Path,
    request: &BackupRequest,
    snapshots: &dyn SnapshotStore,
) -> Result<BackupReport, BackupError> {
    check_record(&request.record, BackupKind::ExternalSnapshot)?;
    let dir = create_backup_dir_with(fs, root, &request.backup_id)?;
    let result = copy_snapshot(fs, &dir, request, snapshots);
    finish_or_remove(fs, dir, result)
}

/// Checks the record's tokens before anything is written.
fn check_record(record: &BackupGraphRecord, kind: BackupKind) -> Result<(), BackupError> {
    if (record.authority.as_str(), record.persistence.as_str()) != kind.tokens() {
        return Err(BackupError::InvalidManifest(
            "authority and persistence do not match the backup kind".into(),
        ));
    }
    Ok(())
}

/// Returns the report, or removes the incomplete set and returns the error.
fn finish_or_remove(
    fs: &dyn Fs,
    dir: PathBuf,
    result: Result<(BackupManifest, u64, u64), BackupError>,
) -> Result<BackupReport, BackupError> {
    match result {
        Ok((manifest, bytes_written, records)) => Ok(BackupReport {
            dir,
            manifest,
            bytes_written,
            records,
        }),
        Err(error) => {
            // Best effort: a leftover directory has no manifest and is never
            // taken for a backup.
            let _ = fs.remove_tree(&dir);
            Err(error)
        }
    }
}

/// Releases a truncation hold when dropped.
struct HoldGuard<'a> {
    log: &'a dyn LogStore,
    hold: HoldId,
}

impl Drop for HoldGuard<'_> {
    fn drop(&mut self) {
        // The hold was placed by this backup; releasing it cannot fail
        // otherwise, and a hold never outlives the store anyway.
        let _ = self.log.release_hold(self.hold);
    }
}

/// The checkpoint a backup copies, pinned by a hold.
struct Pinned<'a> {
    _guard: HoldGuard<'a>,
    state: CheckpointState,
    image: LogicalImage,
}

/// Finds the newest checkpoint, holds the log at its position and reads it.
fn pin_checkpoint<'a>(
    checkpoints: &dyn CheckpointStore,
    log: &'a dyn LogStore,
) -> Result<Pinned<'a>, BackupError> {
    for _ in 0..PIN_ATTEMPTS {
        let Some(info) = checkpoints.checkpoints()?.into_iter().next() else {
            return Err(BackupError::NothingToBackUp);
        };
        let guard = HoldGuard {
            log,
            hold: log.place_hold(info.position)?,
        };
        let mut collector = ImageCollector::new();
        match checkpoints.restore_checkpoint(&info, log.graph_id(), &mut collector) {
            // Retention removed it after newer checkpoints: look again.
            Err(StoreError::NotFound) => continue,
            Err(error) => return Err(error.into()),
            Ok(window) => {
                return Ok(Pinned {
                    _guard: guard,
                    state: CheckpointState {
                        position: info.position,
                        window,
                    },
                    image: collector.into_image()?,
                });
            }
        }
    }
    Err(BackupError::Store(StoreError::NotFound))
}

/// Copies the checkpoint and the records up to E; returns the published
/// manifest, the bytes written and the number of records.
fn copy_durable(
    fs: &dyn Fs,
    dir: &Path,
    request: &BackupRequest,
    checkpoints: &dyn CheckpointStore,
    log: &dyn LogStore,
) -> Result<(BackupManifest, u64, u64), BackupError> {
    let pinned = pin_checkpoint(checkpoints, log)?;
    let checkpoint_position = pinned.state.position;
    let end_position = log.durable_position();
    if end_position < checkpoint_position {
        // The checkpoint covers only durable records, so this means the log
        // lost records it had synced.
        return Err(BackupError::Log(WalError::PositionUnavailable {
            requested: checkpoint_position,
            first: log.first_position(),
            last: end_position,
        }));
    }

    let mut files = Vec::new();
    let mut out = OutFile::create(fs, &dir.join(CHECKPOINT_FILE))?;
    crate::checkpoint::encode_checkpoint(&pinned.state, &mut pinned.image.source(), &mut out)
        .map_err(|error| out.store_error(error))?;
    files.push(out.finish(
        FileRole::Checkpoint,
        CHECKPOINT_FILE,
        CHECKPOINT_FORMAT_VERSION,
    )?);
    drop(pinned.image);

    let records = if end_position > checkpoint_position {
        copy_records(fs, dir, log, checkpoint_position, end_position, &mut files)?
    } else {
        0
    };
    fs.sync_dir(&dir.join(SEGMENTS_DIR))
        .map_err(|e| BackupError::io(IoOp::SyncDir, &e))?;

    let manifest = BackupManifest {
        backup_id: request.backup_id.clone(),
        completed_at_ms: now_ms(),
        writer_version: request.writer_version.clone(),
        kind: BackupKind::Durable,
        record: request.record.clone(),
        checkpoint_position: checkpoint_position.get(),
        end_position: end_position.get(),
        source: None,
        files,
    };
    let bytes = manifest.files.iter().map(|f| f.length).sum();
    publish_manifest_with(fs, dir, &manifest)?;
    Ok((manifest, bytes, records))
}

/// Copies the records after `from` up to `to` into segment copies, one per
/// log segment they come from. Returns the number of records copied.
fn copy_records(
    fs: &dyn Fs,
    dir: &Path,
    log: &dyn LogStore,
    from: CommitPosition,
    to: CommitPosition,
    files: &mut Vec<BackupFile>,
) -> Result<u64, BackupError> {
    // Where the log's segments end: each copy ends at the same position, so
    // the set mirrors the log and no copy grows past a segment's size.
    let ends: Vec<CommitPosition> = log
        .segments_from(from)?
        .iter()
        .map(|segment| segment.end)
        .collect();
    let mut open: Option<(CommitPosition, String, OutFile)> = None;
    let mut records = 0_u64;
    let mut failure: Option<BackupError> = None;
    let mut last = from;
    let mut visit = |mut record: LogRecord| -> Result<(), WalError> {
        // Epochs order the copies of one replicated graph; a backup restores
        // to a log of its own, which has none.
        record.epoch = 0;
        if record.after > to {
            // Committed after E while the backup ran: not part of it.
            return Ok(());
        }
        let step = (|| {
            if open.is_none() {
                let path = BackupManifest::segment_path(record.before.get());
                let mut file = OutFile::create(fs, &dir.join(&path))?;
                file.put(&encode_header(record.before, log.graph_id(), None))?;
                open = Some((record.before, path, file));
            }
            let (base, path, file) = open.as_mut().expect("opened above");
            file.put(&encode_record(&record))?;
            records += 1;
            last = record.after;
            if record.after == to || ends.binary_search(&record.after).is_ok() {
                let role = FileRole::Segment {
                    base: base.get(),
                    end: record.after.get(),
                };
                let path = std::mem::take(path);
                let (_, _, file) = open.take().expect("open");
                files.push(file.finish(role, &path, SEGMENT_FORMAT_VERSION)?);
            }
            Ok(())
        })();
        step.map_err(|error: BackupError| {
            failure = Some(error);
            // Stops the reading; the real error is in `failure`.
            WalError::Io {
                op: IoOp::Write,
                kind: io::ErrorKind::Other,
            }
        })
    };
    let read = log.read_from(from, &mut visit);
    if let Some(error) = failure {
        return Err(error);
    }
    read?;
    if last != to {
        return Err(BackupError::Log(WalError::PositionUnavailable {
            requested: to,
            first: log.first_position(),
            last,
        }));
    }
    Ok(records)
}

/// Copies the newest snapshot; returns the published manifest, the bytes
/// written and zero records.
fn copy_snapshot(
    fs: &dyn Fs,
    dir: &Path,
    request: &BackupRequest,
    snapshots: &dyn SnapshotStore,
) -> Result<(BackupManifest, u64, u64), BackupError> {
    let mut found = None;
    for _ in 0..PIN_ATTEMPTS {
        let Some(latest) = snapshots.latest()? else {
            return Err(BackupError::NothingToBackUp);
        };
        let mut collector = ImageCollector::new();
        match snapshots.restore(latest.id, &mut collector) {
            // Retention removed it after a newer publication: look again.
            Err(StoreError::NotFound) => continue,
            Err(error) => return Err(error.into()),
            Ok(info) => {
                found = Some((info, collector.into_image()?));
                break;
            }
        }
    }
    let Some((info, image)) = found else {
        return Err(BackupError::Store(StoreError::NotFound));
    };
    let header = &info.header;
    if header.identity.graph_id != request.record.graph_id
        || header.identity.tenant_id != request.record.tenant_id
    {
        return Err(BackupError::InvalidManifest(
            "the record belongs to another graph than the snapshot".into(),
        ));
    }
    let position: u64 = header.progress.revision.parse().map_err(|_| {
        BackupError::InvalidManifest(
            "the snapshot's revision does not fit a commit position".into(),
        )
    })?;

    let mut out = OutFile::create(fs, &dir.join(CHECKPOINT_FILE))?;
    crate::format::encode(&mut image.source(), &mut out).map_err(|error| out.store_error(error))?;
    let files = vec![out.finish(FileRole::Checkpoint, CHECKPOINT_FILE, crate::FORMAT_VERSION)?];

    let manifest = BackupManifest {
        backup_id: request.backup_id.clone(),
        completed_at_ms: now_ms(),
        writer_version: request.writer_version.clone(),
        kind: BackupKind::ExternalSnapshot,
        record: request.record.clone(),
        checkpoint_position: position,
        end_position: position,
        source: Some(SourceReference {
            snapshot_sequence: info.id.get(),
            source_id: header.progress.source_id.clone(),
            source_epoch: header.progress.source_epoch.clone(),
            source_position: header.progress.source_position.clone(),
        }),
        files,
    };
    let bytes = manifest.files[0].length;
    publish_manifest_with(fs, dir, &manifest)?;
    Ok((manifest, bytes, 0))
}

/// The current wall-clock time in milliseconds since the Unix epoch, 0 if
/// the clock is before it.
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// A backup file being written: buffered, digested and counted, and synced
/// by [`finish`](Self::finish). The first I/O error is kept so that an
/// encoder that reports only an [`IoOp`] still yields the real error.
struct OutFile {
    writer: BufWriter<Box<dyn WriteFile>>,
    digest: FileDigester,
    length: u64,
    error: Option<io::Error>,
}

impl OutFile {
    fn create(fs: &dyn Fs, path: &Path) -> Result<Self, BackupError> {
        let file = fs
            .create_new(path)
            .map_err(|e| BackupError::io(IoOp::Create, &e))?;
        Ok(Self {
            writer: BufWriter::with_capacity(WRITE_BUFFER, file),
            digest: FileDigester::new(),
            length: 0,
            error: None,
        })
    }

    /// Writes all of `bytes`.
    fn put(&mut self, bytes: &[u8]) -> Result<(), BackupError> {
        self.write_all(bytes)
            .map_err(|e| BackupError::io(IoOp::Write, &e))
    }

    /// The error of an encoder writing to this file: the kept I/O error of
    /// a failed write for an [`StoreError::Io`], the store error otherwise.
    fn store_error(&mut self, error: StoreError) -> BackupError {
        let StoreError::Io { op, .. } = error else {
            return error.into();
        };
        // An encoder reports an I/O error only after a write or flush of
        // this file failed, which kept it.
        let kept = self.error.take();
        BackupError::io(op, &kept.unwrap_or_else(|| io::ErrorKind::Other.into()))
    }

    /// Keeps `error` for [`store_error`](Self::store_error) and returns a copy
    /// of it.
    fn keep(&mut self, error: io::Error) -> io::Error {
        let copy = io::Error::new(error.kind(), error.to_string());
        self.error = Some(error);
        copy
    }

    /// Flushes and syncs the file, and returns its manifest entry.
    fn finish(
        mut self,
        role: FileRole,
        path: &str,
        format_version: u16,
    ) -> Result<BackupFile, BackupError> {
        self.writer
            .flush()
            .map_err(|e| BackupError::io(IoOp::Write, &e))?;
        let (mut file, _) = self.writer.into_parts();
        file.sync().map_err(|e| BackupError::io(IoOp::Sync, &e))?;
        Ok(BackupFile {
            role,
            path: path.to_owned(),
            format_version,
            length: self.length,
            sha256: self.digest.finish(),
        })
    }
}

impl Write for OutFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self.writer.write(buf) {
            Ok(n) => {
                self.digest.update(&buf[..n]);
                self.length += n as u64;
                Ok(n)
            }
            Err(error) => Err(self.keep(error)),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        self.writer.flush().map_err(|error| self.keep(error))
    }
}
