//! Backup sets: taking, verifying and reading a graph's backup.
//!
//! **Experimental, planned for Knotrel 1.4.0.** Decision:
//! [ADR 0021](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0021-backup-restore-and-format-upgrade.md)
//! (backup, restore and storage format upgrade). Implementation details are
//! reviewed on [#160](https://github.com/knotrel/knotrel/issues/160).
//!
//! A backup holds one graph at one commit position E. Its backup set is one
//! directory:
//!
//! | File | Content |
//! | --- | --- |
//! | [`CHECKPOINT_FILE`] | the published checkpoint at position C (durable graph), or the published snapshot (`external/snapshot` graph), in its own file format |
//! | `segments/<base position>.wal` | the log records after C up to E, in the log's segment format, split where the log's own segments end (durable graphs only) |
//! | [`SHA256SUMS_FILE`] | the digests in `sha256sum` format, informative, so a copy can be checked off-host with standard tools |
//! | [`MANIFEST_FILE`] | the [`BackupManifest`], published last |
//!
//! A set without a published, valid manifest is **incomplete** and is never
//! a backup. Restoring a durable backup rebuilds exactly the state at E, even
//! when writes committed after E while it was copied; an `external/snapshot`
//! backup restores its snapshot, and the graph becomes ready only after the
//! feeder's barrier.
//!
//! # What this module does and does not do
//!
//! - It defines the manifest and its deterministic byte format
//!   ([`BackupManifest::encode`], [`BackupManifest::decode`]), publishes it
//!   last ([`publish_manifest`]) and checks every file's length and SHA-256
//!   digest ([`verify_backup_set`]).
//! - It takes backups: [`take_durable_backup`] reads E, holds the log's
//!   truncation from the checkpoint on and copies the checkpoint and the
//!   records up to E; [`take_snapshot_backup`] copies the latest snapshot
//!   with its source position. Both re-encode what they read with the
//!   stores' deterministic encoders: the checkpoint store has no raw byte
//!   access, so the checkpoint image is held in memory once while it is
//!   copied.
//! - It reads backups: [`read_backup`] streams the checkpoint and the records
//!   to a sink and a callback, checking every digest and every record
//!   against the manifest (graph, positions, contiguity), and
//!   [`verify_backup`] runs the same checks without keeping anything, so a
//!   restore can refuse a damaged set (a truncated segment, for instance)
//!   before it replaces anything.
//! - It materializes a verified set as a graph's files under a target
//!   identity: [`materialize_durable_backup`] writes the checkpoint and a
//!   new log holding the records up to E (positions optionally shifted, for
//!   a replace), which recovery then replays and checks;
//!   [`materialize_snapshot_backup`] publishes the snapshot. Publishing the
//!   result (the catalog for a restore, a swap for a replace) is the
//!   embedder's part.
//!
//! # Integrity, not authentication
//!
//! The SHA-256 digests detect corruption, including after a copy to another
//! host. They do not detect tampering: a backup set is neither signed nor
//! encrypted by Knotrel. For copies off the host, protecting the manifest,
//! controlling access and encrypting are the operator's responsibility
//! (ADR 0021, decision 3).

mod copy;
mod error;
mod manifest;
mod read;
mod restore;
mod set;
mod sha256;

/// The SHA-256 digest of `bytes`, for [`crate::sha256`].
pub(crate) fn digest(bytes: &[u8]) -> [u8; 32] {
    sha256::sha256(bytes)
}
mod storage;
mod take;

#[cfg(test)]
mod flow_tests;
#[cfg(test)]
mod tests;

pub use copy::{CopyReport, copy_durable_graph, copy_snapshot_graph};
pub use error::BackupError;
pub use manifest::{
    BackupFile, BackupGraphRecord, BackupKind, BackupManifest, CHECKPOINT_FILE, FileDigester,
    FileRole, MANIFEST_FILE, MANIFEST_FORMAT_VERSION, MAX_BACKUP_FILES, MAX_BACKUP_ID_BYTES,
    MAX_MANIFEST_BYTES, SEGMENTS_DIR, SHA256SUMS_FILE, Sha256Digest, SourceReference,
};
pub use read::{RestoredBackup, read_backup, verify_backup};
pub use restore::{
    RestoreReport, RestoreTarget, checkpoint_base, materialize_durable_backup,
    materialize_snapshot_backup,
};
pub use set::{
    VerifiedBackup, check_backup_id, create_backup_dir, publish_manifest, read_manifest,
    verify_backup_set,
};
pub use storage::{BackupStorage, FoundBackup};
pub use take::{BackupReport, BackupRequest, take_durable_backup, take_snapshot_backup};
