//! Errors of backup sets.

use std::error::Error;
use std::fmt;
use std::io;

use crate::error::{IoOp, StoreError};
use crate::wal::WalError;

/// Why a manifest or a backup set was refused.
///
/// Every variant means the backup set must not be restored. Nothing in this
/// module writes outside the backup set's own directory, so an error never
/// affects a graph or the data directory.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BackupError {
    /// A file listed in the manifest has a format version this build does
    /// not read ([`crate::formats`]); nothing is read from it.
    UnsupportedFileVersion {
        /// The file's path in the set.
        path: String,
        /// The version the manifest records for it.
        found: u16,
        /// The versions this build reads for that file, in words.
        readable: String,
    },
    /// The set was written by a newer Knotrel release than this one, or by
    /// a writer whose version is not a release version: a release restores
    /// only the backups of the releases in its supported window (ADR 0021,
    /// decision 7).
    NewerWriter {
        /// The writer version recorded in the manifest.
        writer: String,
    },
    /// The directory has no published `MANIFEST`: the backup was interrupted
    /// before its manifest was published, or the directory is not a backup
    /// set. An incomplete set is never a backup (ADR 0021, decision 1).
    Incomplete,
    /// The manifest is damaged or breaks a structural rule; the text says
    /// which. Checksums detect accidental corruption, not tampering.
    CorruptManifest(String),
    /// The manifest was written in a format version this build does not
    /// read.
    UnsupportedVersion {
        /// Version found in the manifest's header.
        found: u16,
        /// The newest version this build reads.
        supported: u16,
    },
    /// A manifest about to be written breaks a rule; the text says which.
    /// Nothing was written.
    InvalidManifest(String),
    /// A backup ID is not a single safe path component.
    InvalidBackupId,
    /// A file listed in the manifest is missing.
    MissingFile {
        /// The file's path, relative to the backup set.
        path: String,
    },
    /// A file's length differs from the manifest: for example a truncated
    /// segment.
    LengthMismatch {
        /// The file's path, relative to the backup set.
        path: String,
        /// Length recorded in the manifest.
        expected: u64,
        /// Length found on disk.
        found: u64,
    },
    /// A file's SHA-256 digest differs from the manifest.
    DigestMismatch {
        /// The file's path, relative to the backup set.
        path: String,
    },
    /// A backup set with this ID already exists, complete or not. Backup
    /// sets are never overwritten.
    AlreadyExists,
    /// The contents of a listed file are invalid even though its length and
    /// digest match the manifest: a checkpoint that does not decode or does
    /// not match the manifest, or a segment copy with an invalid, missing or
    /// extra record. In a backup set a short or torn segment is corruption,
    /// never a torn tail (ADR 0021, decision 4).
    CorruptContent {
        /// The file's path, relative to the backup set.
        path: String,
        /// What is wrong.
        reason: String,
    },
    /// There is nothing to back up yet: the graph has no published
    /// checkpoint (durable graph) or snapshot (`external/snapshot` graph).
    NothingToBackUp,
    /// The graph's log failed while the backup read it.
    Log(WalError),
    /// The graph's checkpoint or snapshot store failed while the backup read
    /// it.
    Store(StoreError),
    /// A file-system operation failed.
    Io {
        /// The operation that failed.
        op: IoOp,
        /// The I/O error kind.
        kind: io::ErrorKind,
        /// The operating system's message.
        message: String,
    },
}

impl BackupError {
    /// An I/O error of operation `op`.
    pub(crate) fn io(op: IoOp, error: &io::Error) -> Self {
        Self::Io {
            op,
            kind: error.kind(),
            message: error.to_string(),
        }
    }

    /// A corrupt manifest with reason `reason`.
    pub(crate) fn corrupt(reason: impl Into<String>) -> Self {
        Self::CorruptManifest(reason.into())
    }
}

impl fmt::Display for BackupError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Incomplete => f.write_str("backup set is incomplete: no published manifest"),
            Self::CorruptManifest(reason) => write!(f, "backup manifest is corrupt: {reason}"),
            Self::UnsupportedVersion { found, supported } => write!(
                f,
                "backup manifest format version {found} is not supported (newest supported: {supported})"
            ),
            Self::UnsupportedFileVersion {
                path,
                found,
                readable,
            } => write!(
                f,
                "backup file {path} has format version {found}; this release reads {readable}"
            ),
            Self::NewerWriter { writer } => write!(
                f,
                "the backup was written by Knotrel {writer}; this release ({}) restores only \
                 backups of the same or older releases",
                env!("CARGO_PKG_VERSION")
            ),
            Self::InvalidManifest(reason) => write!(f, "invalid backup manifest: {reason}"),
            Self::InvalidBackupId => f.write_str("invalid backup ID"),
            Self::MissingFile { path } => write!(f, "backup file {path} is missing"),
            Self::LengthMismatch {
                path,
                expected,
                found,
            } => write!(
                f,
                "backup file {path} has {found} bytes, the manifest records {expected}"
            ),
            Self::DigestMismatch { path } => {
                write!(f, "backup file {path} does not match its SHA-256 digest")
            }
            Self::AlreadyExists => f.write_str("a backup set with this ID already exists"),
            Self::CorruptContent { path, reason } => {
                write!(f, "backup file {path} is corrupt: {reason}")
            }
            Self::NothingToBackUp => {
                f.write_str("the graph has no published checkpoint or snapshot to back up")
            }
            Self::Log(error) => write!(f, "backup could not read the log: {error}"),
            Self::Store(error) => write!(f, "backup could not read the checkpoint store: {error}"),
            Self::Io { op, message, .. } => write!(f, "backup I/O error during {op}: {message}"),
        }
    }
}

impl Error for BackupError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Log(error) => Some(error),
            Self::Store(error) => Some(error),
            _ => None,
        }
    }
}

impl From<WalError> for BackupError {
    fn from(error: WalError) -> Self {
        Self::Log(error)
    }
}

impl From<StoreError> for BackupError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}
