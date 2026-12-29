//! Local filesystem store.

use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, BufWriter};
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use crate::checkpoint::{CheckpointInfo, CheckpointState, CheckpointStore};
use crate::error::{ImageError, IoOp, StoreError};
use crate::format::{ImageLimits, PreCheck, VerifySink, decode_with, encode_with};
use crate::fsio::{Fs, RealFs};
use crate::image::{EdgeRecord, ImageHeader, ImageSink, ImageSource, NodeRecord};
use crate::store::{PublishReport, SnapshotId, SnapshotInfo, SnapshotStore};
use crate::wal::IdempotencyWindow;

/// Default number of verified snapshots kept by retention: the newest one and
/// one earlier known-good snapshot.
pub const DEFAULT_KEEP: NonZeroUsize = NonZeroUsize::new(2).unwrap();

/// Name of the lock file in the store directory.
const LOCK_FILE: &str = "store.lock";
/// Prefix of snapshot file names.
const SNAPSHOT_PREFIX: &str = "snapshot-";
/// Extension of snapshot file names.
const SNAPSHOT_SUFFIX: &str = ".knrs";
/// Extension appended to a snapshot name while it is being written.
const TEMP_SUFFIX: &str = ".tmp";
/// Digits of the zero-padded sequence number in a file name.
const SEQUENCE_DIGITS: usize = 20;
/// Write buffer of a publication.
const WRITE_BUFFER: usize = 64 * 1024;

/// Options of a [`LocalStore`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LocalStoreOptions {
    /// Verified snapshots kept after each publication; default
    /// [`DEFAULT_KEEP`]. The disk budget is `keep` snapshots plus one
    /// temporary file during a publication.
    pub keep: NonZeroUsize,
    /// Limits checked on restore and when looking for the latest snapshot.
    pub limits: ImageLimits,
}

impl Default for LocalStoreOptions {
    fn default() -> Self {
        Self {
            keep: DEFAULT_KEEP,
            limits: ImageLimits::default(),
        }
    }
}

/// The file name of snapshot `sequence`.
fn snapshot_name(sequence: u64) -> String {
    format!("{SNAPSHOT_PREFIX}{sequence:0SEQUENCE_DIGITS$}{SNAPSHOT_SUFFIX}")
}

/// The sequence number of a snapshot file name, or `None` for any other name.
fn parse_snapshot_name(name: &str) -> Option<u64> {
    let digits = name
        .strip_prefix(SNAPSHOT_PREFIX)?
        .strip_suffix(SNAPSHOT_SUFFIX)?;
    if digits.len() != SEQUENCE_DIGITS || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    digits.parse().ok()
}

/// Whether `name` is a temporary file of a publication.
fn is_temp_name(name: &str) -> bool {
    name.strip_suffix(TEMP_SUFFIX)
        .and_then(parse_snapshot_name)
        .is_some()
}

/// Records the header a source returns, for the publication report.
struct Recording<'a> {
    inner: &'a mut dyn ImageSource,
    header: Option<ImageHeader>,
}

impl ImageSource for Recording<'_> {
    fn header(&mut self) -> Result<ImageHeader, ImageError> {
        let header = self.inner.header()?;
        self.header = Some(header.clone());
        Ok(header)
    }

    fn next_node(&mut self) -> Result<Option<NodeRecord>, ImageError> {
        self.inner.next_node()
    }

    fn next_edge(&mut self) -> Result<Option<EdgeRecord>, ImageError> {
        self.inner.next_edge()
    }
}

/// A [`SnapshotStore`] in one local directory.
///
/// Layout: `snapshot-<sequence>.knrs` (sequence zero-padded to 20 digits),
/// `<name>.tmp` while a publication writes, and `store.lock`.
///
/// - **Lock:** [`open`](Self::open) takes an exclusive advisory lock on
///   `store.lock` ([`File::try_lock`]) and holds it until the store is dropped,
///   so one owner (process or store instance) uses a directory at a time. The
///   operating system releases the lock when the process dies; there is no
///   stale lock to recover. The lock belongs to the open lock file: a child
///   process spawned while the store is open shares it until the child starts
///   its program, so reopening the directory right after dropping the store
///   can briefly see [`StoreError::Locked`] in a process that spawns. After locking, leftover temporary files of an
///   interrupted publication are removed.
/// - **Publication:** write the temporary file, `fsync` it, rename it to its
///   final name, `fsync` the directory; only then apply retention. Any failure
///   or cancellation removes the temporary file (and the renamed file if the
///   directory sync failed) and leaves earlier snapshots untouched. A process
///   killed mid-publication leaves at most a temporary file, removed at the
///   next open.
/// - **Durability assumptions:** process-kill safety follows from the steps
///   above. Power-loss safety additionally assumes that the file system honors
///   `fsync` on files and directories; on Windows the directory entry is not
///   flushed explicitly (std offers no safe way to open a directory there).
/// - Operations of one store are serialized by an internal mutex.
#[derive(Debug)]
pub struct LocalStore {
    dir: PathBuf,
    options: LocalStoreOptions,
    fs: Box<dyn Fs>,
    /// Holds the advisory lock while the store is alive; `None` for a store
    /// opened to be read only.
    lock: Option<File>,
    /// Next sequence number; the mutex also serializes all operations.
    next: Mutex<u64>,
}

impl LocalStore {
    /// Opens (creating it if needed) the store in `dir` and takes its lock.
    ///
    /// ```
    /// use knotrel_storage::{LocalStore, LocalStoreOptions, SnapshotStore, StoreError};
    /// # let dir = std::env::temp_dir().join(format!("knotrel-storage-doc-{}", std::process::id()));
    /// let store = LocalStore::open(&dir, LocalStoreOptions::default())?;
    /// assert!(store.latest()?.is_none());
    /// // A second owner of the same directory is refused.
    /// assert_eq!(LocalStore::open(&dir, LocalStoreOptions::default()).err(), Some(StoreError::Locked));
    /// # drop(store);
    /// # std::fs::remove_dir_all(&dir).ok();
    /// # Ok::<(), StoreError>(())
    /// ```
    ///
    /// # Errors
    ///
    /// - [`StoreError::Locked`] if another owner holds the lock;
    /// - [`StoreError::Io`] if the directory cannot be created, listed or
    ///   locked, or a leftover temporary file cannot be removed.
    pub fn open(dir: impl AsRef<Path>, options: LocalStoreOptions) -> Result<Self, StoreError> {
        Self::open_with(dir.as_ref(), options, Box::new(RealFs))
    }

    /// [`open`](Self::open) with an injected file system.
    pub(crate) fn open_with(
        dir: &Path,
        options: LocalStoreOptions,
        fs: Box<dyn Fs>,
    ) -> Result<Self, StoreError> {
        fs::create_dir_all(dir).map_err(|e| StoreError::io(IoOp::CreateDir, &e))?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(dir.join(LOCK_FILE))
            .map_err(|e| StoreError::io(IoOp::Lock, &e))?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Err(StoreError::Locked),
            Err(TryLockError::Error(e)) => return Err(StoreError::io(IoOp::Lock, &e)),
        }
        let names = fs.list(dir).map_err(|e| StoreError::io(IoOp::List, &e))?;
        let mut next = 1u64;
        for name in &names {
            if is_temp_name(name) {
                remove_if_present(fs.as_ref(), &dir.join(name))?;
            } else if let Some(sequence) = parse_snapshot_name(name) {
                next = next.max(sequence.saturating_add(1));
            }
        }
        Ok(Self {
            dir: dir.to_path_buf(),
            options,
            fs,
            lock: Some(lock),
            next: Mutex::new(next),
        })
    }

    /// The existing store in `dir`, to be read only: no lock is taken, also
    /// while another owner holds it, and nothing in `dir` is created,
    /// changed or removed. The caller makes sure that nothing writes the
    /// store meanwhile; a file removed while it is read is
    /// [`StoreError::NotFound`]. New in 1.9.0, Experimental.
    ///
    /// Every operation that writes returns [`StoreError::Locked`].
    #[must_use]
    pub fn read_only(dir: impl AsRef<Path>, options: LocalStoreOptions) -> Self {
        Self {
            dir: dir.as_ref().to_path_buf(),
            options,
            fs: Box::new(RealFs),
            lock: None,
            next: Mutex::new(1),
        }
    }

    /// The store directory.
    #[must_use]
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// The store options.
    #[must_use]
    pub fn options(&self) -> &LocalStoreOptions {
        &self.options
    }

    fn path(&self, sequence: u64) -> PathBuf {
        self.dir.join(snapshot_name(sequence))
    }

    /// Snapshot sequence numbers present, newest first.
    fn sequences(&self) -> Result<Vec<u64>, StoreError> {
        let names = self
            .fs
            .list(&self.dir)
            .map_err(|e| StoreError::io(IoOp::List, &e))?;
        let mut sequences: Vec<u64> = names
            .iter()
            .filter_map(|name| parse_snapshot_name(name))
            .collect();
        sequences.sort_unstable_by(|a, b| b.cmp(a));
        Ok(sequences)
    }

    /// Decodes snapshot `sequence` into `sink`.
    fn read(&self, sequence: u64, sink: &mut dyn ImageSink) -> Result<SnapshotInfo, StoreError> {
        self.read_with(sequence, sink, &mut |_, _| Ok(()))
            .map(|(info, _)| info)
    }

    /// Decodes snapshot or checkpoint `sequence` into `sink`, running `check`
    /// before the sink receives anything.
    fn read_with(
        &self,
        sequence: u64,
        sink: &mut dyn ImageSink,
        check: &mut PreCheck<'_>,
    ) -> Result<(SnapshotInfo, Option<CheckpointState>), StoreError> {
        let (reader, len) = self.fs.open(&self.path(sequence)).map_err(|e| {
            if e.kind() == io::ErrorKind::NotFound {
                StoreError::NotFound
            } else {
                StoreError::io(IoOp::Open, &e)
            }
        })?;
        let (header, checkpoint) = decode_with(reader, len, &self.options.limits, sink, check)?;
        let info = SnapshotInfo {
            id: SnapshotId::new(sequence),
            size_bytes: len,
            header,
        };
        Ok((info, checkpoint))
    }

    /// Verifies snapshot `sequence`: `Ok(None)` if it is unusable (corrupt,
    /// unsupported, over the limits or gone), `Err` only for I/O errors.
    fn verify(&self, sequence: u64) -> Result<Option<SnapshotInfo>, StoreError> {
        match self.read(sequence, &mut VerifySink) {
            Ok(info) => Ok(Some(info)),
            Err(StoreError::Io { op, kind }) => Err(StoreError::Io { op, kind }),
            Err(_) => Ok(None),
        }
    }

    /// Writes, syncs and renames a new snapshot, then syncs the directory.
    fn write_snapshot(
        &self,
        temp: &Path,
        target: &Path,
        source: &mut dyn ImageSource,
        checkpoint: Option<&CheckpointState>,
    ) -> Result<u64, StoreError> {
        let file = self
            .fs
            .create_new(temp)
            .map_err(|e| StoreError::io(IoOp::Create, &e))?;
        let mut writer = BufWriter::with_capacity(WRITE_BUFFER, file);
        let size = encode_with(source, checkpoint, &mut writer)?;
        // `encode` flushed the writer on success, so nothing is left buffered.
        let (mut file, _) = writer.into_parts();
        file.sync().map_err(|e| StoreError::io(IoOp::Sync, &e))?;
        // Closed before the rename, which Windows requires.
        drop(file);
        self.fs
            .rename(temp, target)
            .map_err(|e| StoreError::io(IoOp::Rename, &e))?;
        if let Err(e) = self.fs.sync_dir(&self.dir) {
            // Not known to be durable: withdraw it so the failed publication
            // stays invisible. Best effort; a failure here leaves a complete,
            // valid snapshot.
            let _ = self.fs.remove(target);
            let _ = self.fs.sync_dir(&self.dir);
            return Err(StoreError::io(IoOp::SyncDir, &e));
        }
        Ok(size)
    }

    /// Retention, with the operation mutex held.
    fn prune_locked(&self, keep: NonZeroUsize) -> Result<usize, StoreError> {
        let mut kept = 0usize;
        let mut removed = 0usize;
        for sequence in self.sequences()? {
            if kept < keep.get() {
                if self.verify(sequence)?.is_some() {
                    kept += 1;
                }
                continue;
            }
            if remove_if_present(self.fs.as_ref(), &self.path(sequence))? {
                removed += 1;
            }
        }
        if removed > 0 {
            self.fs
                .sync_dir(&self.dir)
                .map_err(|e| StoreError::io(IoOp::SyncDir, &e))?;
        }
        Ok(removed)
    }

    /// [`Self::lock`] for an operation that writes, which needs the
    /// directory's lock.
    fn lock_to_write(&self) -> Result<std::sync::MutexGuard<'_, u64>, StoreError> {
        if self.lock.is_none() {
            return Err(StoreError::Locked);
        }
        Ok(self.lock())
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, u64> {
        // The guarded value is a counter that is always valid.
        self.next.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Removes `path`; `Ok(false)` if it did not exist.
fn remove_if_present(fs: &dyn Fs, path: &Path) -> Result<bool, StoreError> {
    match fs.remove(path) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(StoreError::io(IoOp::Remove, &e)),
    }
}

impl LocalStore {
    /// Publishes a snapshot or, with `checkpoint`, a checkpoint, then applies
    /// retention.
    fn publish_inner(
        &self,
        source: &mut dyn ImageSource,
        checkpoint: Option<&CheckpointState>,
    ) -> Result<PublishReport, StoreError> {
        let mut next = self.lock_to_write()?;
        let sequence = *next;
        // Never reuse a number, even after a failed attempt.
        *next = sequence.saturating_add(1);
        let target = self.path(sequence);
        let temp = self
            .dir
            .join(format!("{}{TEMP_SUFFIX}", snapshot_name(sequence)));
        let mut recording = Recording {
            inner: source,
            header: None,
        };
        let size = match self.write_snapshot(&temp, &target, &mut recording, checkpoint) {
            Ok(size) => size,
            Err(error) => {
                // Best effort; a leftover is removed at the next open.
                let _ = self.fs.remove(&temp);
                return Err(error);
            }
        };
        let header = recording.header.unwrap_or_default();
        // Retention only after the new snapshot is durable.
        let (pruned, prune_error) = match self.prune_locked(self.options.keep) {
            Ok(pruned) => (pruned, None),
            Err(error) => (0, Some(error)),
        };
        Ok(PublishReport {
            snapshot: SnapshotInfo {
                id: SnapshotId::new(sequence),
                size_bytes: size,
                header,
            },
            pruned,
            prune_error,
        })
    }
}

impl SnapshotStore for LocalStore {
    fn publish(&self, source: &mut dyn ImageSource) -> Result<PublishReport, StoreError> {
        self.publish_inner(source, None)
    }

    fn latest(&self) -> Result<Option<SnapshotInfo>, StoreError> {
        let _guard = self.lock();
        for sequence in self.sequences()? {
            if let Some(info) = self.verify(sequence)? {
                return Ok(Some(info));
            }
        }
        Ok(None)
    }

    fn restore(
        &self,
        id: SnapshotId,
        sink: &mut dyn ImageSink,
    ) -> Result<SnapshotInfo, StoreError> {
        let _guard = self.lock();
        self.read(id.get(), sink)
    }

    fn prune(&self, keep: NonZeroUsize) -> Result<usize, StoreError> {
        let _guard = self.lock_to_write()?;
        self.prune_locked(keep)
    }

    fn delete_all(&self) -> Result<(), StoreError> {
        let _guard = self.lock_to_write()?;
        let names = self
            .fs
            .list(&self.dir)
            .map_err(|e| StoreError::io(IoOp::List, &e))?;
        for name in names {
            if parse_snapshot_name(&name).is_some() || is_temp_name(&name) {
                remove_if_present(self.fs.as_ref(), &self.dir.join(name))?;
            }
        }
        self.fs
            .sync_dir(&self.dir)
            .map_err(|e| StoreError::io(IoOp::SyncDir, &e))
    }
}

/// Checkpoints in the same directory and with the same publication,
/// retention and durability rules as snapshots. Retention keeps
/// [`LocalStoreOptions::keep`] verified files (default 2, the
/// [`RETAINED_CHECKPOINTS`](crate::wal::RETAINED_CHECKPOINTS) of the
/// integration specification); a durable graph's store holds only
/// checkpoints.
impl CheckpointStore for LocalStore {
    fn publish_checkpoint(
        &self,
        state: &CheckpointState,
        source: &mut dyn ImageSource,
    ) -> Result<PublishReport, StoreError> {
        self.publish_inner(source, Some(state))
    }

    fn checkpoints(&self) -> Result<Vec<CheckpointInfo>, StoreError> {
        let _guard = self.lock();
        let mut found = Vec::new();
        for sequence in self.sequences()? {
            match self.read_with(sequence, &mut VerifySink, &mut |_, _| Ok(())) {
                Ok((snapshot, Some(state))) => found.push(CheckpointInfo {
                    snapshot,
                    position: state.position,
                    window_keys: state.window.len(),
                }),
                Ok((_, None)) => {}
                Err(StoreError::Io { op, kind }) => return Err(StoreError::Io { op, kind }),
                // A checkpoint of a newer format is never skipped: recovery
                // would replay from an older one, or fail on removed
                // segments, instead of saying why (ADR 0021, decision 7).
                Err(StoreError::UnsupportedVersion { found }) => {
                    return Err(StoreError::UnsupportedVersion { found });
                }
                // Unpublished or invalid: ignored (section 2.3).
                Err(_) => {}
            }
        }
        Ok(found)
    }

    fn restore_checkpoint(
        &self,
        info: &CheckpointInfo,
        expected_graph_id: &str,
        sink: &mut dyn ImageSink,
    ) -> Result<IdempotencyWindow, StoreError> {
        let _guard = self.lock();
        let mut check = |header: &ImageHeader, state: Option<&CheckpointState>| {
            if header.identity.graph_id != expected_graph_id {
                return Err(StoreError::GraphMismatch {
                    expected: expected_graph_id.to_owned(),
                    found: header.identity.graph_id.clone(),
                });
            }
            if state.is_none() {
                return Err(StoreError::NotACheckpoint);
            }
            Ok(())
        };
        let (_, state) = self.read_with(info.snapshot.id.get(), sink, &mut check)?;
        state
            .map(|state| state.window)
            .ok_or(StoreError::NotACheckpoint)
    }
}

#[cfg(test)]
mod tests;
