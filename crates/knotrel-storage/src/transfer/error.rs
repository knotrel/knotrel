//! Errors of a graph transfer.

use std::fmt;
use std::io;

use crate::error::{CorruptKind, IoOp, StoreError};
use crate::wal::{CommitPosition, WalError};

/// Why a transfer step failed.
///
/// On the source, an error never changes the graph: the source only reads,
/// and its hold is released when it is dropped. On the destination, an error
/// leaves the migration copy as it was before the failed step, except where
/// a variant says otherwise; a copy that is not [published](super::CopyState)
/// is never used, and the caller deletes it when it gives up.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TransferError {
    /// The records after `requested` are not available: the stream can only
    /// continue from `available`.
    ///
    /// On the source, `requested` is below the hold (or the log's first
    /// position), for example because a restarted source lost its hold. On
    /// the destination, a record chunk starts at `available`, after the
    /// position `requested` where the copy ends. Either way the caller
    /// deletes the copy and copies again from a newer checkpoint (ADR 0028
    /// decision 2).
    Gap {
        /// The position after which records were needed.
        requested: CommitPosition,
        /// The position the records actually start after.
        available: CommitPosition,
    },
    /// A record chunk starts before the position where the copy ends: its
    /// first records are already stored. Nothing was appended; request the
    /// records after [`received_position`](super::MigrationCopy::received_position).
    Overlap {
        /// The position where the copy ends.
        expected: CommitPosition,
        /// The position the chunk starts after.
        found: CommitPosition,
    },
    /// The durable graph has no published checkpoint to start a transfer
    /// from.
    NoCheckpoint,
    /// The checkpoint, the chunk or the copy belongs to another graph.
    GraphMismatch {
        /// The graph expected.
        expected: String,
        /// The graph found.
        found: String,
    },
    /// The copy did not end at the final position P when it was published.
    /// Nothing was published.
    FinalPosition {
        /// P, as the caller passed it.
        expected: CommitPosition,
        /// The position the copy reached.
        reached: CommitPosition,
    },
    /// The step is not allowed in the copy's current state, for example
    /// records before the checkpoint, a second checkpoint, claiming a copy
    /// that is not published, or reading records the hold does not cover.
    /// The text says which.
    InvalidState(&'static str),
    /// The directory holds graph files but no migration mark: it is not a
    /// migration copy, and nothing in it was changed.
    NotAMigrationCopy,
    /// The copy's directory already exists. Copies are never written over.
    AlreadyExists,
    /// A migration identifier is empty or longer than
    /// [`MAX_MIGRATION_ID_BYTES`](super::MAX_MIGRATION_ID_BYTES) bytes, or a
    /// graph identifier is empty or longer than its bound.
    InvalidId,
    /// The migration mark is damaged. Checksums detect accidental
    /// corruption, not tampering.
    CorruptMark(CorruptKind),
    /// The migration mark has a format version this build does not read.
    UnsupportedMarkVersion {
        /// The version found.
        found: u16,
    },
    /// A file-system operation on the copy's directory or its mark failed.
    Io {
        /// The operation.
        op: IoOp,
        /// The I/O error kind.
        kind: io::ErrorKind,
    },
    /// The checkpoint store failed, or the checkpoint is invalid
    /// ([`StoreError::Corrupt`], [`StoreError::NotACheckpoint`], ...).
    Store(StoreError),
    /// The log failed, or a record chunk is invalid
    /// ([`WalError::Corrupt`] for a damaged or truncated frame).
    Log(WalError),
}

impl TransferError {
    /// Builds a [`TransferError::Io`] from an I/O error.
    pub(crate) fn io(op: IoOp, error: &io::Error) -> Self {
        Self::Io {
            op,
            kind: error.kind(),
        }
    }
}

impl From<StoreError> for TransferError {
    fn from(error: StoreError) -> Self {
        Self::Store(error)
    }
}

impl From<WalError> for TransferError {
    fn from(error: WalError) -> Self {
        Self::Log(error)
    }
}

impl fmt::Display for TransferError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Gap {
                requested,
                available,
            } => write!(
                f,
                "gap in the transfer: records after {requested} are needed, the stream \
                 continues after {available}"
            ),
            Self::Overlap { expected, found } => write!(
                f,
                "record chunk starts after {found}, the copy already ends at {expected}"
            ),
            Self::NoCheckpoint => f.write_str("the graph has no published checkpoint"),
            Self::GraphMismatch { expected, found } => write!(
                f,
                "transfer data belongs to graph {found:?}, expected {expected:?}"
            ),
            Self::FinalPosition { expected, reached } => write!(
                f,
                "the copy reached position {reached}, the final position is {expected}"
            ),
            Self::InvalidState(reason) => write!(f, "invalid transfer step: {reason}"),
            Self::NotAMigrationCopy => {
                f.write_str("the directory holds graph files but is not a migration copy")
            }
            Self::AlreadyExists => f.write_str("the migration copy's directory already exists"),
            Self::InvalidId => f.write_str("invalid graph or migration identifier"),
            Self::CorruptMark(kind) => write!(f, "corrupt migration mark: {kind}"),
            Self::UnsupportedMarkVersion { found } => write!(
                f,
                "migration mark has unsupported format version {found}; this release reads {}",
                crate::formats::Format::MigrationMark.describe_readable()
            ),
            Self::Io { op, kind } => write!(f, "migration copy {op} failed: {kind}"),
            Self::Store(error) => write!(f, "checkpoint: {error}"),
            Self::Log(error) => write!(f, "log: {error}"),
        }
    }
}

impl std::error::Error for TransferError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Store(error) => Some(error),
            Self::Log(error) => Some(error),
            _ => None,
        }
    }
}
