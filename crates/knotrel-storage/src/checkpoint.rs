//! Durable checkpoint publication.
//!
//! **Experimental, planned for Knotrel 1.4.0.** A checkpoint is a snapshot of
//! a durable graph at a commit position that also carries the idempotency
//! window at that position (integration specification, section 2.3;
//! [ADR 0019](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0019-durable-writes.md),
//! decision 7).
//!
//! - **Contents.** The image header carries the `GraphId`
//!   ([`GraphIdentity::graph_id`](crate::GraphIdentity::graph_id)); the
//!   [`CheckpointState`] adds the commit position and the window. They are
//!   stored in snapshot format version [`CHECKPOINT_FORMAT_VERSION`]; plain
//!   snapshots keep format version 1, which 1.3 wrote and every later reader
//!   still reads.
//! - **Publication.** A checkpoint counts only once it is published durably:
//!   temporary file, sync, rename, directory sync. An unpublished or invalid
//!   checkpoint is ignored.
//! - **Taking it.** The runtime copies the graph under the read lock; every
//!   visible change is already durable, so the copy holds nothing that is
//!   missing from the log.
//! - **Retention.** The [`RETAINED_CHECKPOINTS`](crate::wal::RETAINED_CHECKPOINTS)
//!   newest published checkpoints are kept, and
//!   [`CheckpointStore::retained_floor`] gives the floor that
//!   [`LogStore::remove_segments`](crate::wal::LogStore::remove_segments)
//!   needs.
//! - **Recovery.** Restore the newest checkpoint that verifies, falling back
//!   to the older retained one, then replay every later record.

use std::io::{Read, Write};

use crate::error::StoreError;
use crate::format::{ImageLimits, decode_with, encode_with};
use crate::image::{ImageHeader, ImageSink, ImageSource};
use crate::store::{PublishReport, SnapshotInfo};
use crate::wal::{CommitPosition, IdempotencyWindow, retained_floor};

/// The snapshot format version of a checkpoint. Version 1 is the plain
/// snapshot of 1.3 ([`FORMAT_VERSION`](crate::FORMAT_VERSION)).
pub const CHECKPOINT_FORMAT_VERSION: u16 = 2;

/// Encodes the image from `source` with `state` as a checkpoint (format
/// version [`CHECKPOINT_FORMAT_VERSION`]) into `writer`, and returns the
/// number of bytes written. Deterministic like [`encode`](crate::encode):
/// the same image and state always give the same bytes.
///
/// # Errors
///
/// As [`encode`](crate::encode), plus [`StoreError::InvalidImage`] if a
/// window entry is after `state.position`.
pub fn encode_checkpoint<W: Write>(
    state: &CheckpointState,
    source: &mut dyn ImageSource,
    writer: W,
) -> Result<u64, StoreError> {
    encode_with(source, Some(state), writer)
}

/// Decodes a snapshot or checkpoint of `file_len` bytes into `sink`, and
/// returns its header and, for a checkpoint, its [`CheckpointState`]. Reads
/// format versions 1 (plain snapshots, as written by 1.3) and
/// [`CHECKPOINT_FORMAT_VERSION`].
///
/// The checkpoint section is validated (bounds checked before allocation,
/// entries in commit order, distinct keys, no entry after the checkpoint
/// position) before [`ImageSink::begin`], and [`ImageSink::finish`] is called
/// only after the file checksum verified.
///
/// ```
/// use knotrel_storage::checkpoint::{CheckpointState, decode_checkpoint, encode_checkpoint};
/// use knotrel_storage::wal::{CommitPosition, IdempotencyWindow, WindowEntry};
/// use knotrel_storage::{
///     GraphConfig, GraphIdentity, ImageCollector, ImageLimits, LogicalImage, NodeRecord,
///     SourceProgress,
/// };
///
/// let identity = GraphIdentity { graph_id: "g_1".into(), ..GraphIdentity::default() };
/// let config = GraphConfig {
///     engine: "compact-bfs".into(),
///     authority: "knotrel".into(),
///     persistence: "wal".into(),
///     ..GraphConfig::default()
/// };
/// let nodes = [NodeRecord { id: 1, active: true }];
/// let image = LogicalImage::new(identity, config, SourceProgress::default(), nodes, None)?;
/// let mut window = IdempotencyWindow::new();
/// window.insert(WindowEntry {
///     key: "k".into(),
///     request_digest: vec![1; 32],
///     position: CommitPosition::new(7),
///     outcomes: b"ok".to_vec(),
/// })?;
/// let state = CheckpointState { position: CommitPosition::new(9), window };
/// let mut bytes = Vec::new();
/// encode_checkpoint(&state, &mut image.source(), &mut bytes)?;
///
/// let mut collector = ImageCollector::new();
/// let (header, restored) =
///     decode_checkpoint(&bytes[..], bytes.len() as u64, &ImageLimits::default(), &mut collector)?;
/// assert_eq!(header.identity.graph_id, "g_1");
/// assert_eq!(restored, Some(state));
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// # Errors
///
/// As [`decode`](crate::decode).
pub fn decode_checkpoint<R: Read>(
    reader: R,
    file_len: u64,
    limits: &ImageLimits,
    sink: &mut dyn ImageSink,
) -> Result<(ImageHeader, Option<CheckpointState>), StoreError> {
    decode_with(reader, file_len, limits, sink, &mut |_, _| Ok(()))
}

/// What a checkpoint adds to a snapshot.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CheckpointState {
    /// The commit position the checkpoint covers: the image is the graph
    /// after the record at this position.
    pub position: CommitPosition,
    /// The idempotency window at that position.
    pub window: IdempotencyWindow,
}

/// A published checkpoint that verifies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointInfo {
    /// The snapshot: ID, size and header, whose identity carries the
    /// `GraphId`.
    pub snapshot: SnapshotInfo,
    /// The commit position it covers.
    pub position: CommitPosition,
    /// Number of keys in its idempotency window.
    pub window_keys: usize,
}

/// A place that publishes a durable graph's checkpoints.
///
/// One store holds the checkpoints of one graph (`graphs/<graph_id>/snapshots/`
/// in the data directory). Implementations publish atomically and durably,
/// never let a failed publication change the checkpoints published before it,
/// and apply retention only after the new checkpoint is durable.
pub trait CheckpointStore {
    /// Encodes the image from `source` with `state` as a new checkpoint,
    /// publishes it atomically and durably, then keeps the
    /// [`RETAINED_CHECKPOINTS`](crate::wal::RETAINED_CHECKPOINTS) newest
    /// checkpoints that verify.
    ///
    /// # Errors
    ///
    /// Any [`StoreError`] of the encoder or the storage; the checkpoints
    /// published before stay unchanged and the new one is not visible.
    fn publish_checkpoint(
        &self,
        state: &CheckpointState,
        source: &mut dyn ImageSource,
    ) -> Result<PublishReport, StoreError>;

    /// The published checkpoints that verify (checksums, structure and the
    /// checkpoint section), newest first. Plain snapshots and invalid files
    /// are skipped.
    ///
    /// # Errors
    ///
    /// [`StoreError::Io`] if the store cannot be read;
    /// [`StoreError::UnsupportedVersion`] if a file has a format version this
    /// build does not read: such a file is never skipped, so recovery stops
    /// and says why instead of falling back (ADR 0021, decision 7).
    fn checkpoints(&self) -> Result<Vec<CheckpointInfo>, StoreError>;

    /// Restores checkpoint `info` into `sink` and returns its idempotency
    /// window. [`ImageSink::finish`] is called only if every check passes,
    /// including that the checkpoint belongs to `expected_graph_id`.
    ///
    /// # Errors
    ///
    /// [`StoreError::NotFound`]; [`StoreError::GraphMismatch`] if the
    /// checkpoint belongs to another graph; [`StoreError::NotACheckpoint`]
    /// for a plain snapshot; any decoding, limit, sink or I/O error. The sink
    /// must then be discarded.
    fn restore_checkpoint(
        &self,
        info: &CheckpointInfo,
        expected_graph_id: &str,
        sink: &mut dyn ImageSink,
    ) -> Result<IdempotencyWindow, StoreError>;

    /// The retention floor of the published checkpoints
    /// ([`retained_floor`]): the position up to which log segments may be
    /// removed, or `None` while fewer than two checkpoints verify.
    ///
    /// # Errors
    ///
    /// As [`checkpoints`](Self::checkpoints).
    fn retained_floor(&self) -> Result<Option<CommitPosition>, StoreError> {
        let positions: Vec<CommitPosition> = self
            .checkpoints()?
            .iter()
            .map(|checkpoint| checkpoint.position)
            .collect();
        Ok(retained_floor(&positions))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::image::ImageHeader;
    use crate::store::SnapshotId;

    /// A store that only lists checkpoints, to test the provided method.
    struct Listed(Vec<u64>);

    impl CheckpointStore for Listed {
        fn publish_checkpoint(
            &self,
            _state: &CheckpointState,
            _source: &mut dyn ImageSource,
        ) -> Result<PublishReport, StoreError> {
            Err(StoreError::Cancelled)
        }

        fn checkpoints(&self) -> Result<Vec<CheckpointInfo>, StoreError> {
            Ok(self
                .0
                .iter()
                .map(|&position| CheckpointInfo {
                    snapshot: SnapshotInfo {
                        id: SnapshotId::new(position),
                        size_bytes: 0,
                        header: ImageHeader::default(),
                    },
                    position: CommitPosition::new(position),
                    window_keys: 0,
                })
                .collect())
        }

        fn restore_checkpoint(
            &self,
            _info: &CheckpointInfo,
            _expected_graph_id: &str,
            _sink: &mut dyn ImageSink,
        ) -> Result<IdempotencyWindow, StoreError> {
            Err(StoreError::NotACheckpoint)
        }
    }

    #[test]
    fn the_retained_floor_is_the_older_of_the_two_newest() {
        assert_eq!(Listed(vec![]).retained_floor(), Ok(None));
        assert_eq!(Listed(vec![7]).retained_floor(), Ok(None));
        assert_eq!(
            Listed(vec![9, 7, 3]).retained_floor(),
            Ok(Some(CommitPosition::new(7)))
        );
        let store = Listed(vec![]);
        let state = CheckpointState::default();
        assert_eq!(state.position, CommitPosition::ZERO);
        let mut collector = crate::ImageCollector::new();
        let config = crate::GraphConfig {
            engine: "compact-bfs".into(),
            authority: "knotrel".into(),
            persistence: "wal".into(),
            ..crate::GraphConfig::default()
        };
        let image = crate::LogicalImage::new(
            crate::GraphIdentity::default(),
            config,
            crate::SourceProgress::default(),
            None,
            None,
        )
        .unwrap();
        assert!(
            store
                .publish_checkpoint(&state, &mut image.source())
                .is_err()
        );
        assert!(store.checkpoints().unwrap().is_empty());
        let info = Listed(vec![1]).checkpoints().unwrap().remove(0);
        assert!(
            store
                .restore_checkpoint(&info, "g", &mut collector)
                .is_err()
        );
    }
}
