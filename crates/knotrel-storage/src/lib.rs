//! Engine-neutral graph snapshots, and durable storage contracts, for Knotrel.
//!
//! **Experimental, first published with Knotrel 1.3.** The whole public
//! API of this crate is classified Experimental: it may change in a minor
//! release ([stability](https://github.com/knotrel/knotrel/blob/main/docs/stability.md)).
//!
//! A snapshot is a *logical image* of one graph at one coherent point
//! ([ADR 0016](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0016-authority-snapshots-and-restore.md)):
//! every node with its active flag (isolated nodes included), every canonical
//! edge with its enabled flag, the graph's identity and configuration, and its
//! progress (generation, revision, source identity, epoch, applied position
//! and delivery sequence). It never contains engine internals, so it can be
//! restored on any engine. It also does not contain the feeder session, the
//! deduplication window or readiness: a restored graph is never ready by
//! itself, and making it ready after the feeder's barrier is the runtime's
//! job.
//!
//! The crate is synchronous, has no dependencies and does not depend on
//! `knotrel-core`: node IDs are plain `u64` (the same values as
//! `knotrel_core::NodeId`), and engine, authority and persistence are stored as
//! tokens that the runtime maps to its own types.
//!
//! # Pieces
//!
//! - [`ImageSource`] produces an image for publication; [`ImageSink`] receives
//!   a restored one. [`LogicalImage`] and [`ImageCollector`] are in-memory
//!   implementations.
//! - [`encode`] and [`decode`] implement the deterministic byte format with
//!   CRC-32C checksums and bounded validation before allocation.
//! - [`SnapshotStore`] is the store interface; [`LocalStore`] keeps snapshots
//!   in a local directory with atomic publication, a lock and retention.
//!
//! # Durable storage (new in 1.4)
//!
//! The contracts shared by the durable storage packages
//! ([ADR 0019](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0019-durable-writes.md),
//! [ADR 0022](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0022-persistent-catalog-and-idempotent-creation.md)
//! and the [integration specification](https://github.com/knotrel/knotrel/blob/main/docs/design/v1.4-durable-storage-integration.md)).
//! `knotrel-runtime` and `knotrel-server` use them from 1.4.
//!
//! - [`wal`]: the write-ahead log of a durable graph. [`wal::LogStore`]
//!   appends and syncs records at contiguous [`wal::CommitPosition`]s, lists
//!   segments from a position, places and releases truncation holds, and
//!   removes segments by the retention rule [`wal::segment_deletable`].
//!   [`wal::IdempotencyWindow`] keeps the last 10 000 mutation keys.
//!   [`wal::LocalLogStore`] keeps the log in segment files with CRC-32C
//!   framing, truncates a torn tail and reports any other invalid record as
//!   corruption.
//! - [`checkpoint`]: durable checkpoint publication.
//!   [`checkpoint::CheckpointStore`] publishes a snapshot with its commit
//!   position and idempotency window ([`checkpoint::CheckpointState`]) in a
//!   new format version, and gives the retention floor of the log;
//!   [`LocalStore`] implements it, and still reads 1.3 snapshots.
//! - [`catalog`]: the persistent catalog of graphs. [`catalog::Catalog`]
//!   holds the graph entries and the creation idempotency entries, with the
//!   24-hour, 256-keys-per-tenant rule; [`catalog::CatalogStore`] publishes it
//!   atomically, and [`catalog::LocalCatalogStore`] keeps it in the data
//!   directory.
//!
//! - [`backup`]: backup sets of one graph at one commit position
//!   ([ADR 0021](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0021-backup-restore-and-format-upgrade.md)).
//!   [`backup::BackupManifest`] lists the checkpoint and segment copies with
//!   their SHA-256 digests and is published last;
//!   [`backup::verify_backup_set`] checks every file against it.
//!
//! # Moving a durable graph (new in 1.5)
//!
//! - [`transfer`]: the storage side of moving a durable graph to another
//!   node ([ADR 0028](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md)).
//!   [`transfer::TransferSource`] pins the newest checkpoint with a
//!   truncation hold and writes it, then the log records after a position;
//!   [`transfer::MigrationCopy`] receives them on the destination under a
//!   migration mark, detects a gap in the stream, and publishes the copy at
//!   the final position once every record verifies. A migration copy is
//!   never adopted as a graph until it is claimed.
//!
//! The log and the catalog also have in-memory implementations with fault
//! injection ([`wal::MemoryLogStore`], [`catalog::MemoryCatalogStore`]).
//!
//! # Storage format upgrade (new in 1.5)
//!
//! [`upgrade::prepare_data_dir`] runs before a data directory's catalog is
//! opened. It refuses a directory that needs a newer format version unless
//! the operator opts in, and then rewrites it crash-safely
//! ([ADR 0021](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0021-backup-restore-and-format-upgrade.md),
//! decision 7). No format of this release needs an upgrade yet.
//!
//! # Guarantees and limits
//!
//! - One logical image always encodes to the same bytes, whatever order its
//!   records were produced in when built through [`LogicalImage`].
//! - Truncated or corrupted snapshots are detected (checksums and structural
//!   checks) and never complete a restore. Checksums detect accidental
//!   corruption, **not tampering**; snapshots are neither authenticated nor
//!   encrypted.
//! - A failed or interrupted publication leaves the snapshots published before
//!   it untouched; retention runs only after the new snapshot is durable.
//!
//! # Example
//!
//! ```
//! use knotrel_storage::{
//!     EdgeRecord, GraphConfig, GraphIdentity, ImageCollector, LocalStore, LocalStoreOptions,
//!     LogicalImage, NodeRecord, SnapshotStore, SourceProgress,
//! };
//!
//! # let dir = std::env::temp_dir().join(format!("knotrel-storage-crate-doc-{}", std::process::id()));
//! let config = GraphConfig {
//!     engine: "compact-bfs".into(),
//!     authority: "external".into(),
//!     persistence: "snapshot".into(),
//!     ..GraphConfig::default()
//! };
//! let progress = SourceProgress {
//!     generation: 3,
//!     revision: "42".into(),
//!     source_id: Some("orders-db".into()),
//!     source_epoch: Some("e1".into()),
//!     source_position: Some("0/16B3740".into()),
//!     delivery_sequence: 42,
//! };
//! let nodes = [1, 2, 3].map(|id| NodeRecord { id, active: true }); // 3 is isolated
//! let edges = EdgeRecord::new(2, 1, true);
//! let image = LogicalImage::new(GraphIdentity::default(), config, progress, nodes, edges)?;
//!
//! let store = LocalStore::open(&dir, LocalStoreOptions::default())?;
//! let published = store.publish(&mut image.source())?;
//!
//! let latest = store.latest()?.expect("a valid snapshot");
//! assert_eq!(latest.id, published.snapshot.id);
//! let mut collector = ImageCollector::new();
//! store.restore(latest.id, &mut collector)?;
//! assert_eq!(collector.into_image()?, image);
//! # drop(store);
//! # std::fs::remove_dir_all(&dir).ok();
//! # Ok::<(), knotrel_storage::StoreError>(())
//! ```

pub mod backup;
mod bounded;
pub mod catalog;
pub mod checkpoint;
mod crc;
mod error;
mod format;
pub mod formats;
mod fsio;
#[cfg(any(test, feature = "test-support"))]
mod hanging;
mod id_set;
mod image;
mod local;
mod store;
#[cfg(test)]
mod testfs;
pub mod transfer;
pub mod upgrade;
pub mod wal;

pub use error::{CorruptKind, ImageError, IoOp, Limit, StoreError};
pub use format::{FORMAT_VERSION, ImageLimits, decode, encode};
#[cfg(feature = "test-support")]
#[doc(hidden)]
pub use hanging::HangingFs;
pub use image::{
    EdgeRecord, GraphConfig, GraphIdentity, ImageCollector, ImageHeader, ImageSink, ImageSource,
    LogicalImage, MAX_METADATA_ENTRIES, MAX_METADATA_KEY_BYTES, MAX_TEXT_BYTES, MAX_TOKEN_BYTES,
    NodeRecord, SourceProgress,
};
pub use local::{DEFAULT_KEEP, LocalStore, LocalStoreOptions};
pub use store::{PublishReport, SnapshotId, SnapshotInfo, SnapshotStore};

/// The SHA-256 digest (FIPS 180-4) of `bytes`.
///
/// The digest function of request digests in idempotency entries: the
/// catalog's creation entries and the log's mutation keys compare these
/// bytes. It detects a changed request, not tampering; nothing here is
/// authenticated. `O(n)` time, constant memory.
///
/// ```
/// let digest = knotrel_storage::sha256(b"abc");
/// assert_eq!(digest[..4], [0xba, 0x78, 0x16, 0xbf]);
/// ```
#[must_use]
pub fn sha256(bytes: &[u8]) -> [u8; 32] {
    backup::digest(bytes)
}
