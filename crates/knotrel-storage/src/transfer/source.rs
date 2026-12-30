//! The source side of a transfer: the pinned checkpoint and the record
//! stream.

use std::fmt;
use std::io::Write;
use std::sync::Arc;

use super::error::TransferError;
use crate::checkpoint::{CheckpointInfo, CheckpointState, CheckpointStore, encode_checkpoint};
use crate::error::{IoOp, StoreError};
use crate::image::{ImageCollector, LogicalImage};
use crate::wal::segment::{encode_header, encode_record};
use crate::wal::{CommitPosition, HoldId, LogStore, WalError};

/// How many times [`TransferSource::open`] looks for the newest checkpoint
/// again when retention removed the one it found before it could be read.
const PIN_ATTEMPTS: usize = 3;

/// What one [`TransferSource::write_records`] call wrote.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordChunk {
    /// The position before the chunk's first record, recorded in its header.
    pub from: CommitPosition,
    /// The position after its last record; `from` if it holds none.
    pub to: CommitPosition,
    /// Number of records written.
    pub records: u64,
    /// Bytes written, the header included.
    pub bytes: u64,
}

/// The source of a durable graph's transfer: its newest checkpoint, pinned
/// by a truncation hold, and the log records after it (ADR 0028 decision 2).
///
/// The source only reads: writers keep committing while it runs, and every
/// record it writes was durable when it was read. Dropping it releases the
/// hold.
///
/// # Memory
///
/// The checkpoint store has no raw byte access, so [`open`](Self::open)
/// restores the checkpoint image into memory, and keeps it until
/// [`write_checkpoint`](Self::write_checkpoint) has written it once. Records
/// are streamed.
pub struct TransferSource {
    graph_id: String,
    checkpoints: Arc<dyn CheckpointStore + Send + Sync>,
    log: Arc<dyn LogStore>,
    checkpoint: CheckpointInfo,
    /// The pinned checkpoint, until it is written once.
    image: Option<(CheckpointState, LogicalImage)>,
    /// The hold and its position.
    hold: (HoldId, CommitPosition),
}

impl fmt::Debug for TransferSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransferSource")
            .field("graph_id", &self.graph_id)
            .field("checkpoint", &self.checkpoint.position)
            .field("hold", &self.hold)
            .finish_non_exhaustive()
    }
}

impl TransferSource {
    /// Pins the newest published checkpoint of graph `graph_id`, at position
    /// C: places a truncation hold at C on `log`, then restores the
    /// checkpoint into memory. If retention removed the checkpoint before it
    /// could be read, it starts again with the newest one, up to three
    /// times.
    ///
    /// # Errors
    ///
    /// - [`TransferError::GraphMismatch`] if `log` belongs to another graph;
    /// - [`TransferError::NoCheckpoint`] without a published checkpoint;
    /// - [`TransferError::Store`] if the checkpoint cannot be listed or read
    ///   ([`StoreError::NotFound`] if it kept disappearing);
    /// - [`TransferError::Log`] if the hold cannot be placed, or the log is
    ///   not durable up to C.
    pub fn open(
        graph_id: &str,
        checkpoints: Arc<dyn CheckpointStore + Send + Sync>,
        log: Arc<dyn LogStore>,
    ) -> Result<Self, TransferError> {
        if log.graph_id() != graph_id {
            return Err(TransferError::GraphMismatch {
                expected: graph_id.to_owned(),
                found: log.graph_id().to_owned(),
            });
        }
        for _ in 0..PIN_ATTEMPTS {
            let Some(info) = checkpoints.checkpoints()?.into_iter().next() else {
                return Err(TransferError::NoCheckpoint);
            };
            let durable = log.durable_position();
            if info.position > durable {
                // A checkpoint copies only durable state.
                return Err(TransferError::Log(WalError::PositionUnavailable {
                    requested: info.position,
                    first: log.first_position(),
                    last: durable,
                }));
            }
            let hold = log.place_hold(info.position)?;
            let mut collector = ImageCollector::new();
            let restored = checkpoints
                .restore_checkpoint(&info, graph_id, &mut collector)
                .and_then(|window| Ok((window, collector.into_image()?)));
            match restored {
                Ok((window, image)) => {
                    let state = CheckpointState {
                        position: info.position,
                        window,
                    };
                    return Ok(Self {
                        graph_id: graph_id.to_owned(),
                        checkpoints,
                        log,
                        hold: (hold, info.position),
                        checkpoint: info,
                        image: Some((state, image)),
                    });
                }
                Err(error) => {
                    // The hold was placed just above; it is ours to release.
                    let _ = log.release_hold(hold);
                    if error != StoreError::NotFound {
                        return Err(error.into());
                    }
                }
            }
        }
        Err(TransferError::Store(StoreError::NotFound))
    }

    /// The graph being transferred.
    #[must_use]
    pub fn graph_id(&self) -> &str {
        &self.graph_id
    }

    /// The pinned checkpoint: its position C, size and header.
    #[must_use]
    pub fn checkpoint(&self) -> &CheckpointInfo {
        &self.checkpoint
    }

    /// The position of the hold: every record after it stays in the log
    /// while the source lives. C until [`advance_hold`](Self::advance_hold)
    /// moves it.
    #[must_use]
    pub fn held_from(&self) -> CommitPosition {
        self.hold.1
    }

    /// The source log's durable position: the records [`write_records`]
    /// can write end there.
    ///
    /// [`write_records`]: Self::write_records
    #[must_use]
    pub fn durable_position(&self) -> CommitPosition {
        self.log.durable_position()
    }

    /// Writes the pinned checkpoint, with its idempotency window, to
    /// `writer` in the checkpoint file format, and returns the number of
    /// bytes written. Deterministic: the bytes are those the checkpoint
    /// store encodes.
    ///
    /// The first call writes the image held in memory and frees it; a later
    /// call (to resend the checkpoint) restores it from the store again.
    ///
    /// # Errors
    ///
    /// [`TransferError::Store`] if the encoder fails, the writer fails
    /// ([`StoreError::Io`] with [`IoOp::Write`]), or a later call finds the
    /// checkpoint removed by retention ([`StoreError::NotFound`]): the move
    /// then starts again with a new source.
    pub fn write_checkpoint<W: Write>(&mut self, writer: W) -> Result<u64, TransferError> {
        let (state, image) = match self.image.take() {
            Some(pinned) => pinned,
            None => {
                let mut collector = ImageCollector::new();
                let window = self.checkpoints.restore_checkpoint(
                    &self.checkpoint,
                    &self.graph_id,
                    &mut collector,
                )?;
                let state = CheckpointState {
                    position: self.checkpoint.position,
                    window,
                };
                (state, collector.into_image()?)
            }
        };
        Ok(encode_checkpoint(&state, &mut image.source(), writer)?)
    }

    /// Writes the durable records after `after` to `writer` as one record
    /// chunk (a log segment whose header names the graph and `after`), and
    /// returns what it wrote.
    ///
    /// The chunk stops before the first record past `up_to`, if given, and
    /// after the first record that brings it to `max_bytes` or more: a chunk
    /// holds at least one record whenever one is available, so the stream
    /// always makes progress. A chunk without records (only the header) means
    /// the destination is up to date with the durable position.
    ///
    /// # Errors
    ///
    /// - [`TransferError::Gap`] if `after` is below the hold: those records
    ///   are not protected and may already be gone;
    /// - [`TransferError::InvalidState`] if `up_to` is below `after`;
    /// - [`TransferError::Log`] if a record cannot be read
    ///   ([`WalError::PositionUnavailable`] when `after` is past the durable
    ///   position);
    /// - [`TransferError::Io`] if `writer` fails. What was written before the
    ///   error is an incomplete chunk, which the destination rejects.
    pub fn write_records<W: Write>(
        &self,
        after: CommitPosition,
        up_to: Option<CommitPosition>,
        max_bytes: u64,
        writer: W,
    ) -> Result<RecordChunk, TransferError> {
        let held = self.held_from();
        if after < held {
            return Err(TransferError::Gap {
                requested: after,
                available: held.max(self.log.first_position()),
            });
        }
        write_record_chunk(self.log.as_ref(), after, up_to, max_bytes, writer)
    }

    /// Moves the hold forward to `to`, once the destination has stored every
    /// record up to it, so the log may reclaim the segments before it. The
    /// new hold is placed before the old one is released, so no record after
    /// `to` is unprotected at any moment.
    ///
    /// # Errors
    ///
    /// [`TransferError::InvalidState`] if `to` is below the current hold;
    /// [`TransferError::Log`] if the new hold cannot be placed (for example
    /// `to` past the appended position); the old hold then stays.
    pub fn advance_hold(&mut self, to: CommitPosition) -> Result<(), TransferError> {
        if to < self.held_from() {
            return Err(TransferError::InvalidState("a hold only moves forward"));
        }
        let new = self.log.place_hold(to)?;
        let (old, _) = std::mem::replace(&mut self.hold, (new, to));
        // Placed by this source; releasing it cannot fail otherwise.
        let _ = self.log.release_hold(old);
        Ok(())
    }
}

impl Drop for TransferSource {
    fn drop(&mut self) {
        // Placed by this source; a hold never outlives its store anyway.
        let _ = self.log.release_hold(self.hold.0);
    }
}

/// [`TransferSource::write_records`] from `log` itself, for a caller that
/// keeps its own truncation holds, such as the leader of a replicated graph.
///
/// # Errors
///
/// Those of [`TransferSource::write_records`]; [`TransferError::Gap`] if
/// `after` is before the log's first position.
pub fn write_record_chunk<W: Write>(
    log: &dyn LogStore,
    after: CommitPosition,
    up_to: Option<CommitPosition>,
    max_bytes: u64,
    mut writer: W,
) -> Result<RecordChunk, TransferError> {
    let first = log.first_position();
    if after < first {
        return Err(TransferError::Gap {
            requested: after,
            available: first,
        });
    }
    if up_to.is_some_and(|up_to| up_to < after) {
        return Err(TransferError::InvalidState(
            "the chunk would end before it starts",
        ));
    }
    let epochs = log.epochs();
    let tagged = epochs.is_tagged();
    let header = encode_header(
        after,
        log.graph_id(),
        tagged.then(|| epochs.epoch_at(after)),
    );
    writer
        .write_all(&header)
        .map_err(|e| TransferError::io(IoOp::Write, &e))?;
    let mut chunk = RecordChunk {
        from: after,
        to: after,
        records: 0,
        bytes: header.len() as u64,
    };
    let mut write_error = None;
    let mut stopped = false;
    let read = log.read_from(after, &mut |record| {
        if up_to.is_some_and(|up_to| record.after > up_to)
            || (chunk.records > 0 && chunk.bytes >= max_bytes)
            // The log's first epoch came after the header was written:
            // the next chunk has it.
            || (record.epoch > 0 && !tagged)
        {
            stopped = true;
            return Err(WalError::InvalidRecord("end of the chunk".into()));
        }
        let frame = encode_record(&record);
        if let Err(error) = writer.write_all(&frame) {
            write_error = Some(TransferError::io(IoOp::Write, &error));
            return Err(WalError::InvalidRecord("the chunk writer failed".into()));
        }
        chunk.to = record.after;
        chunk.records += 1;
        chunk.bytes += frame.len() as u64;
        Ok(())
    });
    if let Some(error) = write_error {
        return Err(error);
    }
    match read {
        Ok(_) => {}
        Err(_) if stopped => {}
        Err(error) => return Err(error.into()),
    }
    writer
        .flush()
        .map_err(|e| TransferError::io(IoOp::Write, &e))?;
    Ok(chunk)
}
