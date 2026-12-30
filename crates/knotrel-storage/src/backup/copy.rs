//! Copying a graph's files into those of a new graph, without a backup set
//! in between: the storage half of releasing a quarantined copy (ADR 0053,
//! decision 9). The source is only read.

use std::path::Path;

use crate::backup::error::BackupError;
use crate::backup::restore::{RestoreTarget, relabel, shift_window};
use crate::checkpoint::{CheckpointState, CheckpointStore};
use crate::error::StoreError;
use crate::image::ImageCollector;
use crate::store::SnapshotStore;
use crate::wal::{CommitPosition, LocalLogOptions, LocalLogStore, LogStore, WalError, read_log};

/// What a copied graph holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyReport {
    /// Snapshot graphs: the generation of the snapshot; `0` for a durable
    /// graph.
    pub generation: u64,
    /// The last commit position of a durable graph, or the state version of
    /// a snapshot, as in the source.
    pub position: u64,
    /// Number of log records copied, to be replayed by recovery.
    pub records: u64,
    /// Bytes at the end of the source log that are not valid records and
    /// were left out: a write interrupted by a crash, or damage there.
    /// Always `0` for a snapshot.
    pub truncated_bytes: u64,
}

/// Copies durable graph `source_id`, whose log is in `source_log` and whose
/// checkpoints are `source_checkpoints`, as graph `target.graph_id`: the
/// newest usable checkpoint, relabeled, into `checkpoints`, and the records
/// after it into a new log in `log_dir`, synced before this returns. A log
/// that starts at position zero needs no checkpoint.
///
/// The whole source is verified before anything is written, and it is never
/// changed: a torn tail of its log is left out of the copy, as recovery
/// would leave it out, and stays in the source. The caller makes sure that
/// nothing writes the source. New in 1.9.0, Experimental.
///
/// # Cost
///
/// The log is read twice and the checkpoint image is held in memory once;
/// records are streamed. Time `O(bytes of the log and the checkpoint)`.
///
/// # Errors
///
/// - [`BackupError::Log`] if the source log does not verify, does not reach
///   its newest checkpoint, or starts after position zero with no usable
///   checkpoint ([`WalError::PositionUnavailable`]); nothing is written then;
/// - [`BackupError::Store`] if a checkpoint cannot be read or published;
/// - [`BackupError::InvalidManifest`] if a shifted position overflows.
///
/// After any error the caller discards `checkpoints` and `log_dir`.
pub fn copy_durable_graph(
    source_id: &str,
    source_log: &Path,
    source_checkpoints: &dyn CheckpointStore,
    target: &RestoreTarget<'_>,
    log_dir: &Path,
    options: LocalLogOptions,
    checkpoints: &dyn CheckpointStore,
) -> Result<CopyReport, BackupError> {
    let mut nothing = |_| Ok(());
    let start = CommitPosition::ZERO;
    let verified =
        read_log(source_log, source_id, &options, start, &mut nothing).map_err(BackupError::Log)?;
    let unavailable = |requested| {
        BackupError::Log(WalError::PositionUnavailable {
            requested,
            first: verified.first,
            last: verified.last,
        })
    };
    let mut found = None;
    for info in source_checkpoints.checkpoints()? {
        if info.position > verified.last {
            // Acknowledged records are missing from the log.
            return Err(unavailable(info.position));
        }
        if info.position < verified.first {
            break;
        }
        let mut collector = ImageCollector::new();
        match source_checkpoints.restore_checkpoint(&info, source_id, &mut collector) {
            Ok(window) => {
                found = Some((info.position, window, collector.into_image()?));
                break;
            }
            Err(StoreError::Io { op, kind }) => return Err(StoreError::Io { op, kind }.into()),
            // Recovery passes over a checkpoint it cannot use.
            Err(_) => {}
        }
    }
    let from = found.as_ref().map_or(start, |(position, ..)| *position);
    if found.is_none() && verified.first != start {
        return Err(unavailable(start));
    }
    let shifted = |position: CommitPosition| {
        let shifted = position.get().checked_add(target.position_shift);
        shifted.map(CommitPosition::new).ok_or_else(|| {
            BackupError::InvalidManifest("a shifted commit position overflows".into())
        })
    };
    // Every later position is at most the last one.
    shifted(verified.last)?;
    let moved = |position: CommitPosition| {
        CommitPosition::new(position.get().saturating_add(target.position_shift))
    };

    let log = LocalLogStore::create(log_dir, target.graph_id, moved(from), options)
        .map_err(BackupError::Log)?;
    let mut records = 0;
    let copied = read_log(source_log, source_id, &options, from, &mut |mut record| {
        record.before = moved(record.before);
        record.after = moved(record.after);
        // The new graph's log has no epochs (as in a backup).
        record.epoch = 0;
        records += 1;
        log.append(&record).map(drop)
    })
    .map_err(BackupError::Log)?;
    if copied.last != verified.last {
        return Err(unavailable(copied.last));
    }
    log.sync().map_err(BackupError::Log)?;
    if let Some((position, window, image)) = found {
        let mut progress = image.header().progress.clone();
        progress.revision = moved(position).to_string();
        let image = relabel(image, target, progress)?;
        let state = CheckpointState {
            position: moved(position),
            window: shift_window(&window, target.position_shift)?,
        };
        checkpoints.publish_checkpoint(&state, &mut image.source())?;
    }
    Ok(CopyReport {
        generation: 0,
        position: verified.last.get(),
        records,
        truncated_bytes: verified.truncated_bytes,
    })
}

/// Copies the newest snapshot that verifies in `source`, of graph
/// `source_id`, into `snapshots` as graph `target.graph_id`. New in 1.9.0,
/// Experimental.
///
/// # Errors
///
/// - [`BackupError::NothingToBackUp`] if no snapshot verifies, and
///   [`BackupError::Store`] with [`StoreError::GraphMismatch`] if the newest
///   one is of another graph; nothing is written then;
/// - [`BackupError::InvalidManifest`] if the snapshot's state version is not
///   a number;
/// - [`BackupError::Store`] if it cannot be read or published.
pub fn copy_snapshot_graph(
    source_id: &str,
    source: &dyn SnapshotStore,
    target: &RestoreTarget<'_>,
    snapshots: &dyn SnapshotStore,
) -> Result<CopyReport, BackupError> {
    let newest = source.latest()?.ok_or(BackupError::NothingToBackUp)?;
    let found = &newest.header.identity.graph_id;
    if found != source_id {
        return Err(StoreError::GraphMismatch {
            expected: source_id.to_owned(),
            found: found.clone(),
        }
        .into());
    }
    let mut collector = ImageCollector::new();
    source.restore(newest.id, &mut collector)?;
    let image = collector.into_image()?;
    let mut progress = image.header().progress.clone();
    let position = progress.revision.parse().map_err(|_| {
        BackupError::InvalidManifest("the snapshot's state version is not a number".into())
    })?;
    let generation = progress.generation;
    progress.generation = target.generation.unwrap_or(generation);
    let image = relabel(image, target, progress)?;
    snapshots.publish(&mut image.source())?;
    Ok(CopyReport {
        generation,
        position,
        records: 0,
        truncated_bytes: 0,
    })
}

#[cfg(test)]
#[path = "copy_tests.rs"]
mod tests;
