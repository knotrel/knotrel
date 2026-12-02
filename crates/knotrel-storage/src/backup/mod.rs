//! Backup sets: manifest format, publication and file verification.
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
//! | [`CHECKPOINT_FILE`] | a byte-for-byte copy of a published checkpoint at position C (durable graph), or of the published snapshot (`external/snapshot` graph) |
//! | `segments/<first position>.wal` | byte-for-byte copies of the log segments after C, the last one cut right after record E (durable graphs only) |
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
//! - It does **not** read the contents of checkpoints or segments yet:
//!   copying them under a truncation hold, cutting the last segment after E
//!   and the record-level checks of a restore build on the log store
//!   interfaces of [#158](https://github.com/knotrel/knotrel/issues/158).
//!
//! # Integrity, not authentication
//!
//! The SHA-256 digests detect corruption, including after a copy to another
//! host. They do not detect tampering: a backup set is neither signed nor
//! encrypted by Knotrel. For copies off the host, protecting the manifest,
//! controlling access and encrypting are the operator's responsibility
//! (ADR 0021, decision 3).

mod error;
mod manifest;
mod set;
mod sha256;

#[cfg(test)]
mod tests;

pub use error::BackupError;
pub use manifest::{
    BackupFile, BackupGraphRecord, BackupKind, BackupManifest, CHECKPOINT_FILE, FileDigester,
    FileRole, MANIFEST_FILE, MANIFEST_FORMAT_VERSION, MAX_BACKUP_FILES, MAX_BACKUP_ID_BYTES,
    MAX_MANIFEST_BYTES, SEGMENTS_DIR, SHA256SUMS_FILE, Sha256Digest, SourceReference,
};
pub use set::{
    VerifiedBackup, check_backup_id, create_backup_dir, publish_manifest, read_manifest,
    verify_backup_set,
};
