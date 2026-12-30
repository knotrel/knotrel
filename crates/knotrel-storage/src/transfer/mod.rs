//! The storage side of moving a durable graph to another node.
//!
//! **Experimental, planned for Knotrel 1.5.0.** Decision:
//! [ADR 0028](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md)
//! decisions 2 and 3 (copy while the source serves, then reach the final
//! position P), and
//! [ADR 0031](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0031-owner-loss-and-catalog-cleanup.md)
//! decision 2 (a migration copy is never adopted). The work is tracked on
//! [#161](https://github.com/knotrel/knotrel/issues/161).
//!
//! This module moves bytes between stores. It has no network code and knows
//! nothing about the control plane: the caller carries the bytes, decides
//! P, and commits or aborts the move.
//!
//! # Source side
//!
//! [`TransferSource::open`] finds the newest published checkpoint of a
//! durable graph, at position C, and places a truncation hold at C, so the
//! log keeps every record after C while the move runs.
//! [`TransferSource::write_checkpoint`] writes that checkpoint, with its
//! idempotency window, in the checkpoint file format
//! ([`checkpoint::encode_checkpoint`](crate::checkpoint::encode_checkpoint)).
//! [`TransferSource::write_records`] then writes the durable records after a
//! given position as a **record chunk**, which is a log segment in format
//! version [`SEGMENT_FORMAT_VERSION`](crate::wal::SEGMENT_FORMAT_VERSION):
//! the segment header names the graph and the position before the first
//! record, and every record is framed with its CRC-32C checksum.
//! [`TransferSource::advance_hold`] moves the hold forward once the
//! destination has stored the records before a position.
//!
//! The hold lives in memory only, like every truncation hold
//! ([`LogStore::place_hold`](crate::wal::LogStore::place_hold)): it ends when
//! the source is dropped or its process stops, and a source restart during
//! the copy aborts the move (ADR 0028 decision 2).
//!
//! # Destination side
//!
//! [`MigrationCopy::create`] makes a new directory whose first file is the
//! **migration mark** ([`MIGRATION_MARK_FILE`]). While the mark exists, the
//! directory is a migration copy: it is never adopted as a graph
//! ([`read_copy_mark`] tells adoption so), and it can be deleted with
//! [`delete_migration_copy`]. The copy keeps the layout of a durable graph:
//! a checkpoint store in [`SNAPSHOTS_DIR`] and a log in [`WAL_DIR`].
//!
//! 1. [`MigrationCopy::receive_checkpoint`] verifies the checkpoint
//!    (checksums, structure, graph) and publishes it, then creates the log at
//!    the checkpoint's position.
//! 2. [`MigrationCopy::receive_records`] verifies each record chunk and
//!    appends its records. A chunk that does not start where the copy ends
//!    is a **gap** ([`TransferError::Gap`]): the caller deletes the copy and
//!    copies again from a newer checkpoint.
//! 3. [`MigrationCopy::publish`] checks that the copy reached exactly P,
//!    syncs the log, reads the records back to verify their checksums and
//!    positions, and only then publishes the mark again in the
//!    [`CopyState::Published`] state, durably.
//!
//! A graph without a log (a `source_managed` graph) moves as one snapshot
//! image, taken by the source at the cutover:
//! [`MigrationCopy::receive_image`] verifies and publishes it in the copy's
//! checkpoint store, and [`MigrationCopy::publish_image`] publishes the mark
//! in the [`CopyState::Image`] state with P, the source's identifier of
//! that snapshot.
//!
//! [`claim_migration_copy`] removes the mark of a published copy once the
//! destination owns the graph: from then on the directory is the graph's,
//! and recovery opens it like any durable graph. [`verify_migration_copy`]
//! checks a published copy again, for example after a restart.
//!
//! # A replica's copy
//!
//! [`ReplicaCopy`] (new in 1.9.0) receives the same bytes, but it never ends:
//! it follows the graph's leader for as long as the graph is replicated
//! ([ADR 0056](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0056-replicated-commits-and-the-turn.md)).
//! It has a mark of its own, [`REPLICA_MARK_FILE`].
//!
//! # Crashes
//!
//! - Before the mark is published, the directory holds at most a temporary
//!   file: it is not a graph and not a copy, and
//!   [`delete_migration_copy`] removes it.
//! - Between the mark and the publication, the mark says
//!   [`CopyState::Receiving`]: the copy is incomplete and is deleted.
//! - After the publication, the mark says [`CopyState::Published`] with P,
//!   and every record up to P is durable in the copy (or
//!   [`CopyState::Image`] with P, and the image is durable); the caller
//!   resolves the move (commit and claim, or abort and delete).
//!
//! # Integrity, not authentication
//!
//! Checksums detect accidental corruption in transit or on disk. They do not
//! detect tampering: authenticating the source is the transport's job
//! ([ADR 0029](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0029-migration-transport-trust-boundary.md)).
//!
//! # Example
//!
//! ```
//! use std::sync::Arc;
//!
//! use knotrel_storage::checkpoint::{CheckpointState, CheckpointStore};
//! use knotrel_storage::transfer::{CopyOptions, CopyState, MigrationCopy, TransferSource};
//! use knotrel_storage::wal::{CommitPosition, IdempotencyWindow, LogRecord, LogStore, MemoryLogStore};
//! use knotrel_storage::{
//!     GraphConfig, GraphIdentity, LocalStore, LocalStoreOptions, LogicalImage, SourceProgress,
//! };
//!
//! # let root = std::env::temp_dir().join(format!("knotrel-transfer-doc-{}", std::process::id()));
//! # std::fs::create_dir_all(&root)?;
//! let p = CommitPosition::new;
//! // The source: a durable graph with a checkpoint at 0 and two records.
//! let log = Arc::new(MemoryLogStore::new("g_1", p(0), 16));
//! let checkpoints = Arc::new(LocalStore::open(root.join("source"), LocalStoreOptions::default())?);
//! let identity = GraphIdentity { graph_id: "g_1".into(), ..GraphIdentity::default() };
//! let config = GraphConfig {
//!     engine: "compact-bfs".into(),
//!     authority: "knotrel".into(),
//!     persistence: "wal".into(),
//!     ..GraphConfig::default()
//! };
//! let image = LogicalImage::new(identity, config, SourceProgress::default(), None, None)?;
//! let state = CheckpointState { position: p(0), window: IdempotencyWindow::new() };
//! checkpoints.publish_checkpoint(&state, &mut image.source())?;
//! for n in 0..2 {
//!     log.append(&LogRecord {
//!         before: p(n),
//!         after: p(n + 1),
//!         operations: vec![n as u8],
//!         idempotency: None,
//!         outcomes: vec![],
//!         epoch: 0,
//!     })?;
//! }
//! log.sync()?;
//!
//! // Copy the checkpoint, then the records, then publish the copy at P = 2.
//! let mut source = TransferSource::open("g_1", checkpoints.clone(), log.clone())?;
//! let mut checkpoint = Vec::new();
//! source.write_checkpoint(&mut checkpoint)?;
//! let mut copy = MigrationCopy::create(root.join("copy"), "g_1", "move-1", CopyOptions::default())?;
//! copy.receive_checkpoint(&checkpoint[..], checkpoint.len() as u64)?;
//! let mut chunk = Vec::new();
//! let after = copy.received_position().expect("the checkpoint was received");
//! source.write_records(after, None, u64::MAX, &mut chunk)?;
//! copy.receive_records(&chunk[..], chunk.len() as u64)?;
//! let report = copy.publish(p(2))?;
//! assert_eq!(report.final_position, p(2));
//! assert_eq!(report.records, 2);
//! assert!(matches!(copy.mark().state, CopyState::Published { .. }));
//! # drop((copy, source, checkpoints));
//! # std::fs::remove_dir_all(&root).ok();
//! # Ok::<(), Box<dyn std::error::Error>>(())
//! ```

mod copy;
mod error;
mod mark;
mod replica;
mod source;

#[cfg(test)]
mod tests;

pub use copy::{
    CopyOptions, CopyReport, MigrationCopy, SNAPSHOTS_DIR, WAL_DIR, claim_migration_copy,
    delete_migration_copy, verify_migration_copy,
};
pub use error::TransferError;
pub use mark::{
    CopyMark, CopyState, MAX_MIGRATION_ID_BYTES, MIGRATION_MARK_FILE,
    MIGRATION_MARK_FORMAT_VERSION, read_copy_mark,
};
pub use replica::{
    REPLICA_MARK_FILE, REPLICA_MARK_FORMAT_VERSION, ReplicaCopy, delete_replica_copy,
};
pub use source::{RecordChunk, TransferSource, write_record_chunk};
