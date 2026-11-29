//! Engine-neutral graph snapshots for Knotrel.
//!
//! **Experimental, unreleased (planned for Knotrel 1.3).** The whole public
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

mod crc;
mod error;
mod format;
mod image;
mod local;
mod store;

pub use error::{CorruptKind, ImageError, IoOp, Limit, StoreError};
pub use format::{FORMAT_VERSION, ImageLimits, decode, encode};
pub use image::{
    EdgeRecord, GraphConfig, GraphIdentity, ImageCollector, ImageHeader, ImageSink, ImageSource,
    LogicalImage, MAX_METADATA_ENTRIES, MAX_METADATA_KEY_BYTES, MAX_TEXT_BYTES, MAX_TOKEN_BYTES,
    NodeRecord, SourceProgress,
};
pub use local::{DEFAULT_KEEP, LocalStore, LocalStoreOptions};
pub use store::{PublishReport, SnapshotId, SnapshotInfo, SnapshotStore};
