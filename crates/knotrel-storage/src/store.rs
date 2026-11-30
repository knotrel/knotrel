//! The store interface.

use std::fmt;
use std::num::NonZeroUsize;

use crate::error::StoreError;
use crate::image::{ImageHeader, ImageSink, ImageSource};

/// Identifies one snapshot within a store. A publication gets a larger ID
/// than every snapshot in the store and every earlier publication of the same
/// open store; IDs may have gaps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SnapshotId(u64);

impl SnapshotId {
    /// The ID with the given sequence number.
    #[must_use]
    pub const fn new(sequence: u64) -> Self {
        Self(sequence)
    }

    /// The sequence number.
    #[must_use]
    pub const fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Display for SnapshotId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

/// A verified snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotInfo {
    /// The snapshot's ID.
    pub id: SnapshotId,
    /// Its size in bytes.
    pub size_bytes: u64,
    /// Its header: identity, configuration, source progress and counts.
    pub header: ImageHeader,
}

/// The outcome of a successful publication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishReport {
    /// The snapshot just published, durably.
    pub snapshot: SnapshotInfo,
    /// Number of older snapshots removed by retention after the publication.
    pub pruned: usize,
    /// The error that stopped retention, if any. The publication itself
    /// succeeded; the next publication or [`SnapshotStore::prune`] retries,
    /// and until then the store may use more disk than its budget.
    pub prune_error: Option<StoreError>,
}

/// A place that keeps a graph's snapshots.
///
/// One store holds the snapshots of one graph. Implementations must make
/// [`publish`](Self::publish) atomic (a reader sees either the complete new
/// snapshot or none of it) and must never let a failed publication change the
/// snapshots published before it.
pub trait SnapshotStore {
    /// Encodes the image from `source` as a new snapshot and publishes it
    /// atomically and durably, then applies the store's retention.
    ///
    /// # Errors
    ///
    /// Any [`StoreError`] of the encoder or the storage; the snapshots
    /// published before stay unchanged and the new one is not visible.
    fn publish(&self, source: &mut dyn ImageSource) -> Result<PublishReport, StoreError>;

    /// The newest snapshot whose contents verify (checksums and structure),
    /// skipping newer corrupt ones, or `None` if there is none.
    ///
    /// # Errors
    ///
    /// [`StoreError::Io`] if the store cannot be read; a corrupt snapshot is
    /// skipped, not reported.
    fn latest(&self) -> Result<Option<SnapshotInfo>, StoreError>;

    /// Restores snapshot `id` into `sink`, verifying it while streaming;
    /// [`ImageSink::finish`] is called only if every check passes.
    ///
    /// # Errors
    ///
    /// [`StoreError::NotFound`], or any decoding, limit, sink or I/O error;
    /// the sink must then be discarded.
    fn restore(&self, id: SnapshotId, sink: &mut dyn ImageSink)
    -> Result<SnapshotInfo, StoreError>;

    /// Keeps the newest `keep` snapshots that verify and removes older ones
    /// (corrupt ones included); corrupt snapshots newer than the oldest kept
    /// one stay until a later prune passes them. Returns the number removed.
    ///
    /// # Errors
    ///
    /// [`StoreError::Io`] if listing, reading or removing fails; an I/O error
    /// is never treated as corruption.
    fn prune(&self, keep: NonZeroUsize) -> Result<usize, StoreError>;

    /// Removes every snapshot, and any leftover temporary file, of this store.
    ///
    /// # Errors
    ///
    /// [`StoreError::Io`] if listing or removing fails.
    fn delete_all(&self) -> Result<(), StoreError>;
}
