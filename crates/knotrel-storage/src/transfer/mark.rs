//! The migration mark: the file that makes a directory a migration copy.
//!
//! Format version 1. All integers are little-endian and fixed-width.
//!
//! | Field | Content |
//! | --- | --- |
//! | magic | `KNRLMIG\0` |
//! | version | `u16`, [`MIGRATION_MARK_FORMAT_VERSION`] |
//! | flags | `u16`, none defined (0) |
//! | state | `u8`: 1 receiving, 2 published, 3 image |
//! | checkpoint position | `u64`; 0 while receiving and for an image |
//! | final position | `u64`, P; 0 while receiving |
//! | graph ID | `u16` length + 1 to 256 bytes of UTF-8 |
//! | migration ID | `u16` length + 1 to [`MAX_MIGRATION_ID_BYTES`] bytes of UTF-8 |
//! | checksum | CRC-32C `u32` of every preceding byte |
//!
//! The file is published atomically (temporary file, sync, rename, directory
//! sync), so a reader sees a complete mark or the previous one.

use std::io::{self, Read};
use std::path::Path;

use super::error::TransferError;
use crate::crc::crc32c;
use crate::error::{CorruptKind, IoOp};
use crate::fsio::{Fs, RealFs, publish_atomically, remove_if_present};
use crate::image::MAX_TEXT_BYTES;
use crate::wal::CommitPosition;

/// The migration mark format version written and read by this build.
pub const MIGRATION_MARK_FORMAT_VERSION: u16 = 1;
/// The name of the migration mark in a copy's directory.
pub const MIGRATION_MARK_FILE: &str = "MIGRATION";
/// Maximum length in bytes of a migration identifier.
pub const MAX_MIGRATION_ID_BYTES: usize = 256;

/// Name of the mark's temporary file during a publication.
pub(crate) const MARK_TEMP_FILE: &str = "MIGRATION.tmp";
/// Magic bytes at the start of every mark.
const MAGIC: [u8; 8] = *b"KNRLMIG\0";
/// Length of the fixed part: magic, version, flags, state, two positions.
const FIXED_LEN: usize = 8 + 2 + 2 + 1 + 8 + 8;
/// Largest valid mark.
const MAX_MARK_LEN: u64 = (FIXED_LEN + 2 + MAX_TEXT_BYTES + 2 + MAX_MIGRATION_ID_BYTES + 4) as u64;
/// State byte of a copy being received.
const RECEIVING: u8 = 1;
/// State byte of a published copy.
const PUBLISHED: u8 = 2;
/// State byte of a published image copy.
const IMAGE: u8 = 3;

/// Where a migration copy stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CopyState {
    /// The copy is being received. It is incomplete: after a crash it is
    /// deleted, never used.
    Receiving,
    /// The copy holds, durably, the checkpoint at `checkpoint` and every
    /// record up to `final_position`, verified.
    Published {
        /// The position of the copied checkpoint, C.
        checkpoint: CommitPosition,
        /// The final commit position P the copy was published at.
        final_position: CommitPosition,
    },
    /// The copy holds, durably, one verified snapshot image of a graph
    /// without a log (a `source_managed` graph), and nothing else.
    Image {
        /// The final position P: the source's identifier of the snapshot
        /// it took at the cutover. Opaque to this crate.
        position: u64,
    },
}

/// The contents of a migration mark.
///
/// While a directory holds a mark, it is a migration copy and never a graph
/// that can be adopted (ADR 0031 decision 2).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct CopyMark {
    /// The graph the copy belongs to.
    pub graph_id: String,
    /// The caller's identifier of the move, 1 to [`MAX_MIGRATION_ID_BYTES`]
    /// bytes, recorded so a reconciliation can match the copy with its
    /// migration record. Opaque to this crate.
    pub migration_id: String,
    /// Where the copy stands.
    pub state: CopyState,
}

impl CopyMark {
    /// Checks the identifiers against their bounds.
    pub(crate) fn validate(&self) -> Result<(), TransferError> {
        let valid = |id: &str, max: usize| !id.is_empty() && id.len() <= max && !id.contains('\0');
        if !valid(&self.graph_id, MAX_TEXT_BYTES)
            || !valid(&self.migration_id, MAX_MIGRATION_ID_BYTES)
        {
            return Err(TransferError::InvalidId);
        }
        Ok(())
    }

    /// The mark's bytes. The identifiers must be valid.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(MAX_MARK_LEN as usize);
        out.extend_from_slice(&MAGIC);
        out.extend_from_slice(&MIGRATION_MARK_FORMAT_VERSION.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        let (state, checkpoint, final_position) = match self.state {
            CopyState::Receiving => (RECEIVING, 0, 0),
            CopyState::Published {
                checkpoint,
                final_position,
            } => (PUBLISHED, checkpoint.get(), final_position.get()),
            CopyState::Image { position } => (IMAGE, 0, position),
        };
        out.push(state);
        out.extend_from_slice(&checkpoint.to_le_bytes());
        out.extend_from_slice(&final_position.to_le_bytes());
        for text in [&self.graph_id, &self.migration_id] {
            // Bounded by validate.
            out.extend_from_slice(&(text.len() as u16).to_le_bytes());
            out.extend_from_slice(text.as_bytes());
        }
        let crc = crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    /// Decodes a mark. Order: length bounds, magic, checksum (so a damaged
    /// file fails before its fields are trusted), then version, flags and
    /// fields.
    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, TransferError> {
        let corrupt = TransferError::CorruptMark;
        if bytes.len() < FIXED_LEN + 4 {
            return Err(corrupt(CorruptKind::Truncated));
        }
        if bytes[..8] != MAGIC {
            return Err(corrupt(CorruptKind::BadMagic));
        }
        let (body, stored) = bytes.split_at(bytes.len() - 4);
        let stored = u32::from_le_bytes([stored[0], stored[1], stored[2], stored[3]]);
        if crc32c(body) != stored {
            return Err(corrupt(CorruptKind::Checksum));
        }
        let version = u16::from_le_bytes([body[8], body[9]]);
        if !crate::formats::Format::MigrationMark.reads(version) {
            return Err(TransferError::UnsupportedMarkVersion { found: version });
        }
        if body[10..12] != [0, 0] {
            return Err(corrupt(CorruptKind::UnknownFlags));
        }
        let u64_at = |at: usize| {
            let mut array = [0u8; 8];
            array.copy_from_slice(&body[at..at + 8]);
            u64::from_le_bytes(array)
        };
        let checkpoint = CommitPosition::new(u64_at(13));
        let final_position = CommitPosition::new(u64_at(21));
        let state = match body[12] {
            RECEIVING
                if checkpoint == CommitPosition::ZERO && final_position == CommitPosition::ZERO =>
            {
                CopyState::Receiving
            }
            PUBLISHED if checkpoint <= final_position => CopyState::Published {
                checkpoint,
                final_position,
            },
            IMAGE if checkpoint == CommitPosition::ZERO => CopyState::Image {
                position: final_position.get(),
            },
            _ => return Err(corrupt(CorruptKind::InvalidValue)),
        };
        let mut rest = &body[FIXED_LEN..];
        let mut text = || -> Result<String, TransferError> {
            if rest.len() < 2 {
                return Err(corrupt(CorruptKind::LengthMismatch));
            }
            let len = usize::from(u16::from_le_bytes([rest[0], rest[1]]));
            if rest.len() < 2 + len {
                return Err(corrupt(CorruptKind::LengthMismatch));
            }
            let value = String::from_utf8(rest[2..2 + len].to_vec())
                .map_err(|_| corrupt(CorruptKind::InvalidText))?;
            rest = &rest[2 + len..];
            Ok(value)
        };
        let graph_id = text()?;
        let migration_id = text()?;
        if !rest.is_empty() {
            return Err(corrupt(CorruptKind::LengthMismatch));
        }
        let mark = Self {
            graph_id,
            migration_id,
            state,
        };
        mark.validate()
            .map_err(|_| corrupt(CorruptKind::FieldTooLong))?;
        Ok(mark)
    }
}

/// Publishes `mark` atomically and durably as the mark of `dir`.
pub(crate) fn publish_mark(fs: &dyn Fs, dir: &Path, mark: &CopyMark) -> Result<(), TransferError> {
    let temp = dir.join(MARK_TEMP_FILE);
    // A leftover of an interrupted publication; the mark itself is intact.
    remove_if_present(fs, &temp).map_err(|e| TransferError::io(IoOp::Remove, &e))?;
    publish_atomically(
        fs,
        dir,
        &temp,
        &dir.join(MIGRATION_MARK_FILE),
        &mark.encode(),
    )
    .map_err(|(op, e)| TransferError::io(op, &e))
}

/// Reads the mark of `dir` through `fs`.
pub(crate) fn read_mark_with(fs: &dyn Fs, dir: &Path) -> Result<Option<CopyMark>, TransferError> {
    let (reader, len) = match fs.open(&dir.join(MIGRATION_MARK_FILE)) {
        Ok(opened) => opened,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(TransferError::io(IoOp::Open, &e)),
    };
    if len > MAX_MARK_LEN {
        return Err(TransferError::CorruptMark(CorruptKind::FieldTooLong));
    }
    let mut bytes = Vec::with_capacity(len as usize);
    reader
        .take(len)
        .read_to_end(&mut bytes)
        .map_err(|e| TransferError::io(IoOp::Read, &e))?;
    CopyMark::decode(&bytes).map(Some)
}

/// Reads the migration mark of directory `dir`: `Some` if `dir` is a
/// migration copy, `None` if it has no mark (or does not exist).
///
/// Adoption (ADR 0031 decision 2) refuses a directory for which this returns
/// `Some`, or an error: a damaged mark still marks a copy.
///
/// ```
/// use knotrel_storage::transfer::{CopyOptions, CopyState, MigrationCopy, read_copy_mark};
/// # let root = std::env::temp_dir().join(format!("knotrel-mark-doc-{}", std::process::id()));
/// let copy = MigrationCopy::create(&root, "g_1", "move-7", CopyOptions::default())?;
/// let mark = read_copy_mark(&root)?.expect("a migration copy");
/// assert_eq!(mark.migration_id, "move-7");
/// assert_eq!(mark.state, CopyState::Receiving);
/// assert_eq!(read_copy_mark(&root.join("elsewhere"))?, None);
/// # drop(copy);
/// # std::fs::remove_dir_all(&root).ok();
/// # Ok::<(), knotrel_storage::transfer::TransferError>(())
/// ```
///
/// # Errors
///
/// [`TransferError::CorruptMark`] or [`TransferError::UnsupportedMarkVersion`]
/// for a mark this build cannot read; [`TransferError::Io`] if it cannot be
/// read.
pub fn read_copy_mark(dir: impl AsRef<Path>) -> Result<Option<CopyMark>, TransferError> {
    read_mark_with(&RealFs, dir.as_ref())
}
