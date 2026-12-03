//! Typed errors of the snapshot format and stores.

use crate::formats::Format;
use std::fmt;
use std::io;

/// Error reported by an [`ImageSource`](crate::ImageSource) or an
/// [`ImageSink`](crate::ImageSink) to stop a publication or a restore.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ImageError {
    /// The operation was cancelled (for example on shutdown). Reported by the
    /// store as [`StoreError::Cancelled`].
    Cancelled,
    /// The source or sink refused the image, with a reason. Reported by the
    /// store as [`StoreError::Rejected`].
    Rejected(String),
}

impl fmt::Display for ImageError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Cancelled => f.write_str("cancelled"),
            Self::Rejected(reason) => write!(f, "rejected: {reason}"),
        }
    }
}

impl std::error::Error for ImageError {}

/// Why stored bytes are not a valid snapshot, log segment or catalog.
///
/// Every kind means "these bytes cannot be used"; the distinction is for
/// diagnostics and tests. Checksums detect accidental corruption, not
/// tampering.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CorruptKind {
    /// The file does not start with the magic bytes of its format.
    BadMagic,
    /// The header checksum does not match the header.
    HeaderChecksum,
    /// The trailer checksum does not match the file contents.
    Checksum,
    /// The file ends before the encoded content does.
    Truncated,
    /// A declared length or count is inconsistent with the file length, or
    /// the trailer length differs from the file length.
    LengthMismatch,
    /// A flags field has a bit set that this format version does not define.
    UnknownFlags,
    /// A presence or boolean byte is neither 0 nor 1.
    InvalidValue,
    /// A text or byte field is longer than its format bound, or a collection
    /// has more entries than its bound.
    FieldTooLong,
    /// A text field is not valid UTF-8 or violates its syntax (token,
    /// canonical decimal).
    InvalidText,
    /// Nodes, edges or metadata keys are not in strictly ascending order
    /// (which also excludes duplicates).
    OutOfOrder,
    /// An edge is not in canonical form (`low < high`).
    NonCanonicalEdge,
    /// An edge endpoint is not one of the image's nodes.
    UnknownEndpoint,
    /// A log record does not continue the commit positions before it, or a
    /// segment does not continue the previous segment.
    PositionGap,
}

impl fmt::Display for CorruptKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::BadMagic => "bad magic (not a file of this format)",
            Self::HeaderChecksum => "header checksum mismatch",
            Self::Checksum => "checksum mismatch",
            Self::Truncated => "truncated",
            Self::LengthMismatch => "length mismatch",
            Self::UnknownFlags => "unknown flags",
            Self::InvalidValue => "invalid presence or boolean byte",
            Self::FieldTooLong => "field exceeds its bound",
            Self::InvalidText => "invalid text field",
            Self::OutOfOrder => "records not strictly ascending",
            Self::NonCanonicalEdge => "edge not canonical",
            Self::UnknownEndpoint => "edge endpoint is not a node",
            Self::PositionGap => "commit positions not contiguous",
        })
    }
}

/// A configured restore limit (see [`ImageLimits`](crate::ImageLimits)).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Limit {
    /// Maximum number of nodes.
    Nodes,
    /// Maximum number of edges.
    Edges,
}

impl fmt::Display for Limit {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Nodes => "nodes",
            Self::Edges => "edges",
        })
    }
}

/// The file-system operation that failed, carried by [`StoreError::Io`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum IoOp {
    /// Creating the store directory.
    CreateDir,
    /// Opening or locking the store lock file.
    Lock,
    /// Listing the store directory.
    List,
    /// Creating the temporary file of a publication.
    Create,
    /// Writing snapshot bytes.
    Write,
    /// Flushing a file to stable storage (`fsync`).
    Sync,
    /// Renaming the temporary file to its final name.
    Rename,
    /// Flushing the directory entry to stable storage.
    SyncDir,
    /// Opening a snapshot for reading.
    Open,
    /// Reading snapshot bytes.
    Read,
    /// Removing a file.
    Remove,
    /// Truncating a file (the torn tail of a log segment).
    Truncate,
}

impl fmt::Display for IoOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::CreateDir => "create directory",
            Self::Lock => "lock",
            Self::List => "list",
            Self::Create => "create",
            Self::Write => "write",
            Self::Sync => "sync",
            Self::Rename => "rename",
            Self::SyncDir => "sync directory",
            Self::Open => "open",
            Self::Read => "read",
            Self::Remove => "remove",
            Self::Truncate => "truncate",
        })
    }
}

/// Error of a snapshot store, the encoder or the decoder.
///
/// A failed publication never changes the snapshots published before it, and
/// a failed restore must be treated as "no snapshot": the caller discards what
/// the sink received and rebuilds the graph normally
/// ([ADR 0016](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0016-authority-snapshots-and-restore.md)).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StoreError {
    /// The requested snapshot does not exist.
    NotFound,
    /// The stored bytes are not a valid snapshot.
    Corrupt(CorruptKind),
    /// The snapshot was written with a format version this build cannot read.
    UnsupportedVersion {
        /// The version found in the header.
        found: u16,
    },
    /// The snapshot exceeds a configured restore limit. Checked before any
    /// node or edge is passed to the sink.
    LimitExceeded {
        /// Which limit.
        what: Limit,
        /// The configured limit.
        limit: u64,
        /// The count declared by the snapshot.
        found: u64,
    },
    /// On publication, the [`ImageSource`](crate::ImageSource) produced an
    /// image that breaks the format rules (order, counts, bounds, syntax).
    InvalidImage(String),
    /// The source or sink refused the image ([`ImageError::Rejected`]).
    Rejected(String),
    /// Another owner holds the store lock.
    Locked,
    /// A file-system operation failed.
    Io {
        /// The operation.
        op: IoOp,
        /// The I/O error kind (for example `StorageFull` or
        /// `PermissionDenied`).
        kind: io::ErrorKind,
    },
    /// The source or sink cancelled the operation ([`ImageError::Cancelled`]).
    Cancelled,
    /// The checkpoint belongs to another graph than the one expected
    /// (integration specification, section 2.1).
    GraphMismatch {
        /// The graph expected.
        expected: String,
        /// The graph recorded in the checkpoint.
        found: String,
    },
    /// The snapshot is a plain snapshot, not a checkpoint.
    NotACheckpoint,
}

impl StoreError {
    /// Builds an [`StoreError::Io`] from an I/O error.
    pub(crate) fn io(op: IoOp, error: &io::Error) -> Self {
        Self::Io {
            op,
            kind: error.kind(),
        }
    }
}

impl From<ImageError> for StoreError {
    fn from(error: ImageError) -> Self {
        match error {
            ImageError::Cancelled => Self::Cancelled,
            ImageError::Rejected(reason) => Self::Rejected(reason),
        }
    }
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NotFound => f.write_str("snapshot not found"),
            Self::Corrupt(kind) => write!(f, "corrupt snapshot: {kind}"),
            Self::UnsupportedVersion { found } => write!(
                f,
                "unsupported snapshot format version {found}; this release reads snapshot {} \
                 and checkpoint {}",
                Format::Snapshot.describe_readable(),
                Format::Checkpoint.describe_readable()
            ),
            Self::LimitExceeded { what, limit, found } => {
                write!(f, "snapshot has {found} {what}, limit is {limit}")
            }
            Self::InvalidImage(reason) => write!(f, "invalid image: {reason}"),
            Self::Rejected(reason) => write!(f, "image rejected: {reason}"),
            Self::Locked => f.write_str("snapshot store is locked by another owner"),
            Self::Io { op, kind } => write!(f, "snapshot store {op} failed: {kind}"),
            Self::Cancelled => f.write_str("cancelled"),
            Self::GraphMismatch { expected, found } => {
                write!(
                    f,
                    "checkpoint belongs to graph {found:?}, expected {expected:?}"
                )
            }
            Self::NotACheckpoint => f.write_str("snapshot is not a checkpoint"),
        }
    }
}

impl std::error::Error for StoreError {}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    /// Every error has a distinct, readable message.
    #[test]
    fn every_error_has_a_distinct_message() {
        let corrupt = [
            CorruptKind::BadMagic,
            CorruptKind::HeaderChecksum,
            CorruptKind::Checksum,
            CorruptKind::Truncated,
            CorruptKind::LengthMismatch,
            CorruptKind::UnknownFlags,
            CorruptKind::InvalidValue,
            CorruptKind::FieldTooLong,
            CorruptKind::InvalidText,
            CorruptKind::OutOfOrder,
            CorruptKind::NonCanonicalEdge,
            CorruptKind::UnknownEndpoint,
            CorruptKind::PositionGap,
        ]
        .map(StoreError::Corrupt);
        let io = [
            IoOp::CreateDir,
            IoOp::Lock,
            IoOp::List,
            IoOp::Create,
            IoOp::Write,
            IoOp::Sync,
            IoOp::Rename,
            IoOp::SyncDir,
            IoOp::Open,
            IoOp::Read,
            IoOp::Remove,
            IoOp::Truncate,
        ]
        .map(|op| StoreError::Io {
            op,
            kind: io::ErrorKind::StorageFull,
        });
        let other = [
            StoreError::NotFound,
            StoreError::UnsupportedVersion { found: 9 },
            StoreError::LimitExceeded {
                what: Limit::Nodes,
                limit: 1,
                found: 2,
            },
            StoreError::LimitExceeded {
                what: Limit::Edges,
                limit: 1,
                found: 2,
            },
            StoreError::InvalidImage("bad".into()),
            StoreError::Rejected("no".into()),
            StoreError::Locked,
            StoreError::Cancelled,
            StoreError::GraphMismatch {
                expected: "a".into(),
                found: "b".into(),
            },
            StoreError::NotACheckpoint,
        ];
        let messages: Vec<String> = corrupt
            .iter()
            .chain(&io)
            .chain(&other)
            .map(ToString::to_string)
            .collect();
        let distinct: BTreeSet<&String> = messages.iter().collect();
        assert_eq!(distinct.len(), messages.len(), "{messages:?}");
        assert_eq!(other[2].to_string(), "snapshot has 2 nodes, limit is 1");
        assert!(
            io[7]
                .to_string()
                .starts_with("snapshot store sync directory failed: "),
            "{}",
            io[7]
        );

        assert_eq!(ImageError::Cancelled.to_string(), "cancelled");
        assert_eq!(
            ImageError::Rejected("why".into()).to_string(),
            "rejected: why"
        );
        assert_eq!(
            StoreError::from(ImageError::Rejected("why".into())),
            StoreError::Rejected("why".into())
        );
    }
}
