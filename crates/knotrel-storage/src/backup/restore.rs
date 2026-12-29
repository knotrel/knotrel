//! Materializing a verified backup set as a graph's files: the storage half
//! of a restore (ADR 0021, decisions 4 to 6).
//!
//! A restore never writes into a backup set and never edits a graph's files
//! in place: it writes a complete set of graph files into stores the caller
//! has just created, under the target identity, and the caller publishes
//! them (a catalog publication for a restore into a new identity, a
//! directory swap or a snapshot publication for a replace).

use std::path::Path;

use crate::backup::error::BackupError;
use crate::backup::manifest::{BackupKind, BackupManifest};
use crate::backup::read::{read_backup_with, verify_backup_with};
use crate::checkpoint::{CheckpointState, CheckpointStore};
use crate::format::ImageLimits;
use crate::fsio::{Fs, RealFs};
use crate::image::{GraphIdentity, ImageCollector, LogicalImage};
use crate::store::SnapshotStore;
use crate::wal::{CommitPosition, IdempotencyWindow, LogRecord, LogStore, WindowEntry};

/// The identity, and for a durable backup the position shift, under which a
/// backup is materialized.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestoreTarget<'a> {
    /// The graph identifier written into every file. The new `GraphId` of
    /// a restore into a new identity, or the backup's own one.
    pub graph_id: &'a str,
    /// The owning tenant, `None` for the local default tenant. A backup is
    /// restored only by its own tenant (ADR 0021, decision 5): the caller
    /// passes the manifest's tenant.
    pub tenant_id: Option<&'a str>,
    /// Durable backups: added to every commit position (checkpoint, records,
    /// idempotency window). `0` for a restore into a new identity; for a
    /// replace, enough to put every position after the replaced graph's
    /// current one (ADR 0021, decision 6). Positions are contiguous counters
    /// of changes, so a shift changes no content and no outcome.
    pub position_shift: u64,
    /// `external/snapshot` backups: the generation written into the
    /// snapshot's progress, or `None` to keep the backup's. The server
    /// passes `None` for a restore and for a replace: the recorded
    /// generation is information only, and a restored graph's live
    /// generation is set when its state is built.
    pub generation: Option<u64>,
}

/// What a materialization wrote.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RestoreReport {
    /// The backup set's manifest.
    pub manifest: BackupManifest,
    /// The position of the checkpoint written, shifted; for a snapshot
    /// backup, the snapshot's revision.
    pub checkpoint_position: u64,
    /// The position the restored graph reaches once its log is replayed,
    /// shifted: the backup's end position E plus the shift.
    pub end_position: u64,
    /// Number of log records written (to be replayed by recovery).
    pub records: u64,
    /// Bytes read from the backup set, the manifest excluded, over the
    /// verification and the copy (ADR 0021, decision 8).
    pub bytes_read: u64,
}

/// Verifies durable backup set `dir` completely, then writes it as the files
/// of graph `target.graph_id`: the checkpoint, relabeled and shifted, into
/// `checkpoints`, and the records C+1..E, shifted, into `log`.
///
/// `log` must be a new, empty log of that graph whose base is the shifted
/// checkpoint position ([`checkpoint_base`]); it is synced before this
/// returns. Recovery of the result ([`recover`] in `knotrel-runtime`)
/// restores the checkpoint, replays the records and checks every logged
/// outcome, and reaches the shifted E with the idempotency window recorded
/// at E.
///
/// [`recover`]: https://docs.rs/knotrel-runtime/latest/knotrel_runtime/fn.recover.html
///
/// # Cost
///
/// The set is read twice: a full verification before anything is written
/// (ADR 0021, decision 4), then the copy. The checkpoint image is held in
/// memory once; records are streamed. Time `O(set size)`.
///
/// # Errors
///
/// - every error of [`verify_backup`](super::verify_backup): nothing is written then;
/// - [`BackupError::InvalidManifest`] if the set is not a durable backup, or
///   a shifted position overflows; nothing is written;
/// - [`BackupError::Store`] if the checkpoint cannot be relabeled or
///   published;
/// - [`BackupError::Log`] if `log` refuses a record or cannot be synced.
///
/// After any error the caller discards `checkpoints` and `log` with their
/// directories: they hold a partial restore.
pub fn materialize_durable_backup(
    dir: &Path,
    limits: &ImageLimits,
    target: &RestoreTarget<'_>,
    checkpoints: &dyn CheckpointStore,
    log: &dyn LogStore,
) -> Result<RestoreReport, BackupError> {
    materialize_durable_with(&RealFs, dir, limits, target, checkpoints, log)
}

/// [`materialize_durable_backup`] over an injectable file system.
pub(crate) fn materialize_durable_with(
    fs: &dyn Fs,
    dir: &Path,
    limits: &ImageLimits,
    target: &RestoreTarget<'_>,
    checkpoints: &dyn CheckpointStore,
    log: &dyn LogStore,
) -> Result<RestoreReport, BackupError> {
    let verified = verify_backup_with(fs, dir, limits)?;
    let manifest = &verified.manifest;
    if manifest.kind != BackupKind::Durable {
        return Err(BackupError::InvalidManifest(
            "not the backup of a durable graph".into(),
        ));
    }
    let shift = target.position_shift;
    let shifted = |position: u64| position.checked_add(shift).ok_or_else(overflow);
    let checkpoint_position = shifted(manifest.checkpoint_position)?;
    let end_position = shifted(manifest.end_position)?;
    if log.appended_position().get() != checkpoint_position {
        return Err(BackupError::InvalidManifest(
            "the target log does not start at the shifted checkpoint position".into(),
        ));
    }
    let window = verified
        .window
        .as_ref()
        .expect("a verified durable backup has a window");
    let window = shift_window(window, shift)?;

    let mut collector = ImageCollector::new();
    let read = read_backup_with(fs, dir, limits, &mut collector, &mut |record: LogRecord| {
        let record = LogRecord {
            before: CommitPosition::new(shifted(record.before.get())?),
            after: CommitPosition::new(shifted(record.after.get())?),
            ..record
        };
        log.append(&record).map(drop).map_err(BackupError::Log)
    })?;
    log.sync().map_err(BackupError::Log)?;
    let image = collector.into_image().map_err(BackupError::Store)?;
    let mut progress = image.header().progress.clone();
    progress.revision = checkpoint_position.to_string();
    let image = relabel(image, target, progress)?;
    checkpoints
        .publish_checkpoint(
            &CheckpointState {
                position: CommitPosition::new(checkpoint_position),
                window,
            },
            &mut image.source(),
        )
        .map_err(BackupError::Store)?;
    Ok(RestoreReport {
        checkpoint_position,
        end_position,
        records: read.records,
        bytes_read: verified.bytes_read + read.bytes_read,
        manifest: read.manifest,
    })
}

/// Verifies `external/snapshot` backup set `dir` completely, then publishes
/// its snapshot, relabeled for `target`, into `snapshots`. The restored
/// graph resumes from the snapshot's source position and becomes ready only
/// after the feeder's barrier (ADR 0016, decision 5).
///
/// # Errors
///
/// - every error of [`verify_backup`](super::verify_backup): nothing is written then;
/// - [`BackupError::InvalidManifest`] if the set is not an
///   `external/snapshot` backup;
/// - [`BackupError::Store`] if the snapshot cannot be relabeled or
///   published. A failed publication leaves `snapshots` as it was.
pub fn materialize_snapshot_backup(
    dir: &Path,
    limits: &ImageLimits,
    target: &RestoreTarget<'_>,
    snapshots: &dyn SnapshotStore,
) -> Result<RestoreReport, BackupError> {
    materialize_snapshot_with(&RealFs, dir, limits, target, snapshots)
}

/// [`materialize_snapshot_backup`] over an injectable file system.
pub(crate) fn materialize_snapshot_with(
    fs: &dyn Fs,
    dir: &Path,
    limits: &ImageLimits,
    target: &RestoreTarget<'_>,
    snapshots: &dyn SnapshotStore,
) -> Result<RestoreReport, BackupError> {
    let verified = verify_backup_with(fs, dir, limits)?;
    if verified.manifest.kind != BackupKind::ExternalSnapshot {
        return Err(BackupError::InvalidManifest(
            "not the backup of an external/snapshot graph".into(),
        ));
    }
    let mut collector = ImageCollector::new();
    let read = read_backup_with(fs, dir, limits, &mut collector, &mut |_| Ok(()))?;
    let image = collector.into_image().map_err(BackupError::Store)?;
    let mut progress = image.header().progress.clone();
    progress.generation = target.generation.unwrap_or(progress.generation);
    let image = relabel(image, target, progress)?;
    snapshots
        .publish(&mut image.source())
        .map_err(BackupError::Store)?;
    Ok(RestoreReport {
        checkpoint_position: read.manifest.checkpoint_position,
        end_position: read.manifest.end_position,
        records: 0,
        bytes_read: verified.bytes_read + read.bytes_read,
        manifest: read.manifest,
    })
}

/// The base of the new log to pass to [`materialize_durable_backup`]: the
/// manifest's checkpoint position plus `shift`, or `None` if it overflows.
#[must_use]
pub fn checkpoint_base(manifest: &BackupManifest, shift: u64) -> Option<CommitPosition> {
    manifest
        .checkpoint_position
        .checked_add(shift)
        .map(CommitPosition::new)
}

/// The image under the target identity: store key and graph ID set to the
/// target graph, the tenant to the target tenant, the metadata kept.
pub(super) fn relabel(
    image: LogicalImage,
    target: &RestoreTarget<'_>,
    progress: crate::image::SourceProgress,
) -> Result<LogicalImage, BackupError> {
    let identity = GraphIdentity {
        store_key: target.graph_id.as_bytes().to_vec(),
        tenant_id: target.tenant_id.map(str::to_owned),
        graph_id: target.graph_id.to_owned(),
        metadata: image.header().identity.metadata.clone(),
    };
    image
        .relabel(identity, progress)
        .map_err(BackupError::Store)
}

/// The error of a commit position that overflows once shifted.
fn overflow() -> BackupError {
    BackupError::InvalidManifest("a shifted commit position overflows".into())
}

/// `window` with every entry's position shifted by `shift`. `O(entries)`.
pub(super) fn shift_window(
    window: &IdempotencyWindow,
    shift: u64,
) -> Result<IdempotencyWindow, BackupError> {
    let mut shifted = IdempotencyWindow::with_capacity(window.capacity());
    for entry in window.iter() {
        let position = entry
            .position
            .get()
            .checked_add(shift)
            .ok_or_else(overflow)?;
        shifted
            .insert(WindowEntry {
                position: CommitPosition::new(position),
                ..entry.clone()
            })
            .map_err(BackupError::Log)?;
    }
    Ok(shifted)
}
