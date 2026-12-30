//! The copy of a replicated graph on a node that does not lead it.
//!
//! Its directory has the layout of a durable graph and a **replica mark**,
//! `REPLICA`. All integers are little-endian and fixed-width.
//!
//! | Field | Content |
//! | --- | --- |
//! | magic | `KNRLREP\0` |
//! | version | `u16`, [`REPLICA_MARK_FORMAT_VERSION`] |
//! | flags | `u16`, none defined (0) |
//! | state | `u8`: 1 receiving, 2 ready |
//! | copy ID | `u128` |
//! | graph ID | `u16` length + 1 to 256 bytes of UTF-8 |
//! | checksum | CRC-32C `u32` of every preceding byte |

use std::fmt;
use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use super::copy::{
    CopyOptions, SNAPSHOTS_DIR, WAL_DIR, append_chunk, checkpoint_options, delete_marked,
    store_checkpoint,
};
use super::error::TransferError;
use super::source::RecordChunk;
use crate::crc::crc32c;
use crate::error::{CorruptKind, IoOp};
use crate::fsio::{Fs, RealFs, publish_atomically, remove_if_present};
use crate::image::MAX_TEXT_BYTES;
use crate::local::LocalStore;
use crate::wal::{CommitPosition, LocalLogStore, LogStore, SetAside, WalError};

/// The replica mark format version written and read by this build.
pub const REPLICA_MARK_FORMAT_VERSION: u16 = 1;
/// The name of the replica mark in a copy's directory.
pub const REPLICA_MARK_FILE: &str = "REPLICA";

const MARK_TEMP_FILE: &str = "REPLICA.tmp";
const MAGIC: [u8; 8] = *b"KNRLREP\0";
/// Magic, version, flags, state, copy ID and the length of the graph ID.
const FIXED_LEN: usize = 8 + 2 + 2 + 1 + 16 + 2;
const RECEIVING: u8 = 1;
const READY: u8 = 2;

/// The contents of a replica mark.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Mark {
    pub(super) graph_id: String,
    pub(super) copy_id: u128,
    /// Whether the checkpoint and the log are complete. A copy that is not is
    /// never opened.
    pub(super) ready: bool,
}

impl Mark {
    pub(super) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(FIXED_LEN + self.graph_id.len() + 4);
        out.extend_from_slice(&MAGIC);
        out.extend_from_slice(&REPLICA_MARK_FORMAT_VERSION.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes());
        out.push(if self.ready { READY } else { RECEIVING });
        out.extend_from_slice(&self.copy_id.to_le_bytes());
        // Bounded by `ReplicaCopy::receive`.
        out.extend_from_slice(&(self.graph_id.len() as u16).to_le_bytes());
        out.extend_from_slice(self.graph_id.as_bytes());
        let crc = crc32c(&out);
        out.extend_from_slice(&crc.to_le_bytes());
        out
    }

    /// The checksum is verified before any field but the magic is trusted.
    pub(super) fn decode(bytes: &[u8]) -> Result<Self, TransferError> {
        let corrupt = TransferError::CorruptMark;
        let Some((body, stored)) = bytes
            .split_last_chunk::<4>()
            .filter(|(body, _)| body.len() >= FIXED_LEN)
        else {
            return Err(corrupt(CorruptKind::Truncated));
        };
        if body[..8] != MAGIC {
            return Err(corrupt(CorruptKind::BadMagic));
        }
        if crc32c(body) != u32::from_le_bytes(*stored) {
            return Err(corrupt(CorruptKind::Checksum));
        }
        let version = u16::from_le_bytes([body[8], body[9]]);
        if !crate::formats::Format::ReplicaMark.reads(version) {
            return Err(TransferError::UnsupportedMarkVersion { found: version });
        }
        if body[10..12] != [0, 0] {
            return Err(corrupt(CorruptKind::UnknownFlags));
        }
        let ready = match body[12] {
            RECEIVING => false,
            READY => true,
            _ => return Err(corrupt(CorruptKind::InvalidValue)),
        };
        let mut copy_id = [0; 16];
        copy_id.copy_from_slice(&body[13..29]);
        let (len, graph_id) = body[29..].split_at(2);
        if usize::from(u16::from_le_bytes([len[0], len[1]])) != graph_id.len() {
            return Err(corrupt(CorruptKind::LengthMismatch));
        }
        Ok(Self {
            graph_id: String::from_utf8(graph_id.to_vec())
                .map_err(|_| corrupt(CorruptKind::InvalidText))?,
            copy_id: u128::from_le_bytes(copy_id),
            ready,
        })
    }

    fn publish(&self, fs: &dyn Fs, dir: &Path) -> Result<(), TransferError> {
        let temp = dir.join(MARK_TEMP_FILE);
        remove_if_present(fs, &temp).map_err(|e| TransferError::io(IoOp::Remove, &e))?;
        let target = dir.join(REPLICA_MARK_FILE);
        publish_atomically(fs, dir, &temp, &target, &self.encode())
            .map_err(|(op, e)| TransferError::io(op, &e))
    }

    fn read(fs: &dyn Fs, dir: &Path) -> Result<Option<Self>, TransferError> {
        let (reader, len) = match fs.open(&dir.join(REPLICA_MARK_FILE)) {
            Ok(opened) => opened,
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(TransferError::io(IoOp::Open, &e)),
        };
        if len > (FIXED_LEN + MAX_TEXT_BYTES + 4) as u64 {
            return Err(TransferError::CorruptMark(CorruptKind::FieldTooLong));
        }
        let mut bytes = Vec::new();
        reader
            .take(len)
            .read_to_end(&mut bytes)
            .map_err(|e| TransferError::io(IoOp::Read, &e))?;
        Self::decode(&bytes).map(Some)
    }
}

/// A replica's copy of a graph: a checkpoint and the log after it, which
/// grows with what the leader sends (ADR 0056).
///
/// While its mark exists the directory is not a graph of this node: only a
/// promotion makes it one. The copy holds the locks of its two stores while
/// it is open.
///
/// ```
/// use knotrel_storage::transfer::{CopyOptions, ReplicaCopy};
/// # let root = std::env::temp_dir().join(format!("knotrel-replica-doc-{}", std::process::id()));
/// // Nothing was received on this node yet.
/// assert!(ReplicaCopy::open(&root, "g_1", CopyOptions::default())?.is_none());
/// # Ok::<(), knotrel_storage::transfer::TransferError>(())
/// ```
pub struct ReplicaCopy {
    dir: PathBuf,
    mark: Mark,
    options: CopyOptions,
    checkpoints: Arc<LocalStore>,
    log: Arc<LocalLogStore>,
}

impl fmt::Debug for ReplicaCopy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplicaCopy")
            .field("dir", &self.dir)
            .field("mark", &self.mark)
            .field("end", &self.end())
            .finish_non_exhaustive()
    }
}

impl ReplicaCopy {
    /// Makes the copy `copy_id` of graph `graph_id` in the new directory
    /// `dir`, from the checkpoint of `len` bytes read from `checkpoint`
    /// (written by
    /// [`TransferSource::write_checkpoint`](super::TransferSource::write_checkpoint)).
    ///
    /// `epoch` is the epoch of the leader's record that ends at the
    /// checkpoint's position. Without it, the copy's empty log would have
    /// nothing in common with the leader's.
    ///
    /// The checkpoint is verified completely before it is published. A crash
    /// leaves a copy that [`open`](Self::open) does not return, and an error
    /// leaves no directory (best effort).
    ///
    /// # Errors
    ///
    /// - [`TransferError::InvalidId`] for an empty or too long identifier;
    /// - [`TransferError::AlreadyExists`] if `dir` exists;
    /// - [`TransferError::GraphMismatch`] or [`TransferError::Store`] if the
    ///   checkpoint belongs to another graph, is invalid, or cannot be
    ///   published;
    /// - [`TransferError::Log`] or [`TransferError::Io`] if a file cannot be
    ///   written.
    pub fn receive<R: Read>(
        dir: impl AsRef<Path>,
        graph_id: &str,
        copy_id: u128,
        epoch: u64,
        checkpoint: R,
        len: u64,
        options: CopyOptions,
    ) -> Result<Self, TransferError> {
        if graph_id.is_empty() || graph_id.len() > MAX_TEXT_BYTES || graph_id.contains('\0') {
            return Err(TransferError::InvalidId);
        }
        let mark = Mark {
            graph_id: graph_id.to_owned(),
            copy_id,
            ready: false,
        };
        let dir = dir.as_ref();
        // A directory without a parent is the root, which always exists.
        fs::create_dir_all(dir.parent().unwrap_or(dir))
            .and_then(|()| fs::create_dir(dir))
            .map_err(|e| match e.kind() {
                io::ErrorKind::AlreadyExists => TransferError::AlreadyExists,
                _ => TransferError::io(IoOp::CreateDir, &e),
            })?;
        Self::fill(dir, mark, epoch, checkpoint, len, options, &|| {
            Box::new(RealFs)
        })
        .inspect_err(|_| {
            // New and ours; what is left is removed by `delete_replica_copy`.
            let _ = fs::remove_dir_all(dir);
        })
    }

    /// Fills the new, empty directory `dir`. The mark says that the copy is
    /// complete only once everything else is durable.
    pub(super) fn fill<R: Read>(
        dir: &Path,
        mut mark: Mark,
        epoch: u64,
        checkpoint: R,
        len: u64,
        options: CopyOptions,
        new_fs: &dyn Fn() -> Box<dyn Fs>,
    ) -> Result<Self, TransferError> {
        let fs = new_fs();
        mark.publish(fs.as_ref(), dir)?;
        let checkpoints = LocalStore::open_with(
            &dir.join(SNAPSHOTS_DIR),
            checkpoint_options(&options),
            new_fs(),
        )?;
        let graph_id = &mark.graph_id;
        let (position, _) =
            store_checkpoint(&checkpoints, graph_id, &options.limits, checkpoint, len)?;
        let wal = dir.join(WAL_DIR);
        let log = LocalLogStore::create_with(&wal, graph_id, position, options.log, new_fs())?;
        log.set_base_epoch(epoch)?;
        mark.ready = true;
        mark.publish(fs.as_ref(), dir)?;
        Ok(Self {
            dir: dir.to_path_buf(),
            mark,
            options,
            checkpoints: Arc::new(checkpoints),
            log: Arc::new(log),
        })
    }

    /// Makes the copy `copy_id` of graph `graph_id` in the new directory
    /// `dir`, from a graph that this node led: `wal` and `snapshots` are its
    /// directories, which nothing has open. Their files are linked, not
    /// copied, and stay where they are.
    ///
    /// What the copy appends to its newest segment is then in the graph's
    /// file too: open that graph no more once the copy has received records.
    /// A crash leaves a copy that [`open`](Self::open) does not return.
    ///
    /// # Errors
    ///
    /// - [`TransferError::InvalidId`] for an empty or too long identifier;
    /// - [`TransferError::AlreadyExists`] if `dir` exists;
    /// - [`TransferError::Io`] if a file cannot be linked;
    /// - those of [`open`](Self::open).
    pub fn take_back(
        dir: impl AsRef<Path>,
        graph_id: &str,
        copy_id: u128,
        wal: impl AsRef<Path>,
        snapshots: impl AsRef<Path>,
        options: CopyOptions,
    ) -> Result<Self, TransferError> {
        if graph_id.is_empty() || graph_id.len() > MAX_TEXT_BYTES || graph_id.contains('\0') {
            return Err(TransferError::InvalidId);
        }
        let mut mark = Mark {
            graph_id: graph_id.to_owned(),
            copy_id,
            ready: false,
        };
        let dir = dir.as_ref();
        let created = |e: io::Error| match e.kind() {
            io::ErrorKind::AlreadyExists => TransferError::AlreadyExists,
            _ => TransferError::io(IoOp::CreateDir, &e),
        };
        fs::create_dir_all(dir.parent().unwrap_or(dir)).map_err(created)?;
        fs::create_dir(dir).map_err(created)?;
        mark.publish(&RealFs, dir)?;
        for (from, name) in [(wal.as_ref(), WAL_DIR), (snapshots.as_ref(), SNAPSHOTS_DIR)] {
            let to = dir.join(name);
            fs::create_dir(&to).map_err(created)?;
            let names = RealFs.list(from);
            for name in names.map_err(|e| TransferError::io(IoOp::List, &e))? {
                fs::hard_link(from.join(&name), to.join(&name))
                    .map_err(|e| TransferError::io(IoOp::Create, &e))?;
            }
            let synced = RealFs.sync_dir(&to);
            synced.map_err(|e| TransferError::io(IoOp::SyncDir, &e))?;
        }
        mark.ready = true;
        mark.publish(&RealFs, dir)?;
        Self::open(dir, graph_id, options)?
            .ok_or(TransferError::CorruptMark(CorruptKind::InvalidValue))
    }

    /// Opens the copy of graph `graph_id` in `dir` after a restart. `None` if
    /// there is no complete copy: no directory, no mark, or a copy whose
    /// checkpoint was still being received. No record was ever confirmed from
    /// such a copy, so the caller deletes it and asks for a new one.
    ///
    /// # Errors
    ///
    /// - [`TransferError::GraphMismatch`] if the copy is of another graph;
    /// - [`TransferError::CorruptMark`] or
    ///   [`TransferError::UnsupportedMarkVersion`] for a mark this build
    ///   cannot read;
    /// - [`TransferError::Store`], [`TransferError::Log`] or
    ///   [`TransferError::Io`] if the files cannot be opened.
    pub fn open(
        dir: impl AsRef<Path>,
        graph_id: &str,
        options: CopyOptions,
    ) -> Result<Option<Self>, TransferError> {
        let dir = dir.as_ref();
        let Some(mark) = Mark::read(&RealFs, dir)? else {
            return Ok(None);
        };
        if mark.graph_id != graph_id {
            return Err(TransferError::GraphMismatch {
                expected: graph_id.to_owned(),
                found: mark.graph_id,
            });
        }
        if !mark.ready {
            return Ok(None);
        }
        let checkpoints = LocalStore::open(dir.join(SNAPSHOTS_DIR), checkpoint_options(&options))?;
        let (log, _) = LocalLogStore::open(dir.join(WAL_DIR), graph_id, options.log)?;
        Ok(Some(Self {
            dir: dir.to_path_buf(),
            mark,
            options,
            checkpoints: Arc::new(checkpoints),
            log: Arc::new(log),
        }))
    }

    /// The identifier the copy was made with: the leader counts a
    /// confirmation only of the copy it knows.
    #[must_use]
    pub fn copy_id(&self) -> u128 {
        self.mark.copy_id
    }

    /// The copy's log, to read its records from.
    #[must_use]
    pub fn log(&self) -> &Arc<LocalLogStore> {
        &self.log
    }

    /// The copy's checkpoints.
    #[must_use]
    pub fn checkpoints(&self) -> &Arc<LocalStore> {
        &self.checkpoints
    }

    /// The end of the copy's synced log: what the replica confirms, and where
    /// the next chunk must start.
    #[must_use]
    pub fn end(&self) -> CommitPosition {
        self.log.durable_position()
    }

    /// Verifies the record chunk of `len` bytes read from `reader` (written
    /// by [`TransferSource::write_records`](super::TransferSource::write_records)),
    /// appends its records, and syncs them.
    ///
    /// The records before a damaged frame are kept: they verified, and
    /// [`end`](Self::end) says where the next chunk starts.
    ///
    /// # Errors
    ///
    /// As [`MigrationCopy::receive_records`](super::MigrationCopy::receive_records).
    /// After an error of the log itself the copy must be opened again.
    pub fn receive_records<R: Read>(
        &self,
        reader: R,
        len: u64,
    ) -> Result<RecordChunk, TransferError> {
        let received = append_chunk(&self.log, &self.options.log, reader, len);
        if self.log.appended_position() > self.log.durable_position() {
            self.log.sync()?;
        }
        received
    }

    /// Takes the records after `position`, which the leader does not have,
    /// out of the log ([`LocalLogStore::set_aside_after`]).
    ///
    /// # Errors
    ///
    /// [`TransferError::InvalidState`] if a checkpoint is after `position`:
    /// it holds committed records only, so the leader must have them. Else
    /// those of [`LocalLogStore::set_aside_after`]. Nothing is changed by the
    /// first.
    pub fn set_aside_after(
        &self,
        position: CommitPosition,
    ) -> Result<Option<SetAside>, TransferError> {
        use crate::checkpoint::CheckpointStore;
        let newest = self.checkpoints.checkpoints()?.into_iter().next();
        if newest.is_some_and(|checkpoint| checkpoint.position > position) {
            return Err(TransferError::InvalidState(
                "a checkpoint is after the position",
            ));
        }
        self.log
            .set_aside_after(position)
            .map_err(|error: WalError| error.into())
    }
}

/// Deletes the replica copy in `dir`, complete or not, and returns whether
/// there was anything to delete. The mark goes last, so an interrupted
/// deletion leaves a copy, never a graph.
///
/// The copy must not be open in this process.
///
/// # Errors
///
/// - [`TransferError::NotAMigrationCopy`] for a directory without a mark that
///   holds other files; nothing is removed;
/// - [`TransferError::Io`] if a file cannot be removed; the mark stays.
pub fn delete_replica_copy(dir: impl AsRef<Path>) -> Result<bool, TransferError> {
    let (fs, dir) = (&RealFs, dir.as_ref());
    let names = match fs.list(dir) {
        Ok(names) => names,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(TransferError::io(IoOp::List, &e)),
    };
    // A damaged mark still marks a copy.
    let marked = names.iter().any(|name| name == REPLICA_MARK_FILE);
    delete_marked(fs, dir, &names, marked, REPLICA_MARK_FILE, MARK_TEMP_FILE)
}
