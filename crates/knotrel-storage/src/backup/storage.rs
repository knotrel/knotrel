//! The directory backup sets are kept in, used so that a storage that fails
//! or stops answering ends the backup operation and nothing else.

use std::io::{self, Read as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::SnapshotStore;
use crate::backup::error::BackupError;
use crate::backup::manifest::{BackupManifest, MANIFEST_FILE, SEGMENTS_DIR};
use crate::backup::restore::{
    RestoreReport, RestoreTarget, materialize_durable_with, materialize_snapshot_with,
};
use crate::backup::set::{check_backup_id, check_complete, read_manifest_with};
use crate::backup::take::{
    BackupReport, BackupRequest, take_durable_backup_with, take_snapshot_backup_with,
};
use crate::bounded::BoundedFs;
use crate::checkpoint::CheckpointStore;
use crate::error::IoOp;
use crate::format::ImageLimits;
use crate::fsio::{Fs, RealFs};
use crate::wal::LogStore;

/// How many operations may be left waiting for a storage that stopped
/// answering before new ones are refused at once.
const MAX_STALLED: usize = 8;

/// The backup directory, possibly shared by several nodes and on a network
/// file system. New in 1.9.0, Experimental.
///
/// # Several writers
///
/// Nothing is locked. A backup claims its ID by creating its directory,
/// which only one creator can do, and publishes its manifest last, with a
/// rename; a published set is never changed. The file system must make both
/// atomic for every node.
///
/// # A storage that stops answering
///
/// An operation on a hung network mount cannot be cancelled. Every file
/// operation runs on a thread of its own and is waited for at most the
/// `stall` limit; after that the call fails with a [`BackupError::Io`] of
/// kind [`io::ErrorKind::TimedOut`], and whatever it held of the graph (log
/// holds, loaded files) is released. While eight threads are still stuck,
/// new calls fail at once.
///
/// A backup that failed this way may still have been completed by its last
/// operation: it is then a whole, valid backup.
#[derive(Debug, Clone)]
pub struct BackupStorage {
    root: PathBuf,
    stall: Duration,
    stalled: Arc<AtomicUsize>,
    fs: Arc<dyn Fs>,
}

/// A complete backup set found in a [`BackupStorage`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FoundBackup {
    /// Its manifest.
    pub manifest: BackupManifest,
    /// The SHA-256 digest of the manifest, which holds that of every file:
    /// two sets with the same digest hold the same backup.
    pub digest: [u8; 32],
}

impl BackupStorage {
    /// The backup sets in directory `root`, each file operation waited for
    /// at most `stall`. Reads and creates nothing.
    #[must_use]
    pub fn new(root: impl Into<PathBuf>, stall: Duration) -> Self {
        Self::over(Arc::new(RealFs), root.into(), stall)
    }

    /// [`Self::new`] over an injectable file system.
    pub(crate) fn over(fs: Arc<dyn Fs>, root: PathBuf, stall: Duration) -> Self {
        Self {
            root,
            stall,
            stalled: Arc::default(),
            fs,
        }
    }

    /// [`Self::new`] over a file system that hangs when told to.
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    #[must_use]
    pub fn hanging(root: impl Into<PathBuf>, stall: Duration, fs: &crate::HangingFs) -> Self {
        Self::over(Arc::new(fs.clone()), root.into(), stall)
    }

    /// The directory.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// Operations still waiting for a storage that did not answer in time.
    #[must_use]
    pub fn stalled(&self) -> usize {
        self.stalled.load(Ordering::Relaxed)
    }

    /// The file system for one operation.
    fn session(&self) -> Result<BoundedFs, BackupError> {
        if self.stalled() >= MAX_STALLED {
            let error = io::Error::new(
                io::ErrorKind::TimedOut,
                "earlier operations still wait for the backup storage",
            );
            return Err(BackupError::io(IoOp::Open, &error));
        }
        BoundedFs::new(Arc::clone(&self.fs), self.stall, &self.stalled)
            .map_err(|error| BackupError::io(IoOp::Open, &error))
    }

    /// The complete sets whose manifest `wanted` accepts, in no order. A
    /// directory without a manifest, with a damaged one, or with a file
    /// missing or of another length is not a complete set and is left out;
    /// file contents are verified when a set is restored. `O(sets)`
    /// manifest reads, and one length check per file of the accepted ones.
    ///
    /// # Errors
    ///
    /// [`BackupError::Io`] if the directory cannot be listed or the storage
    /// fails or stops answering on the way, instead of a listing that
    /// silently lacks sets.
    pub fn list(
        &self,
        wanted: &dyn Fn(&BackupManifest) -> bool,
    ) -> Result<Vec<FoundBackup>, BackupError> {
        let fs = self.session()?;
        let names = fs
            .list(&self.root)
            .map_err(|error| BackupError::io(IoOp::List, &error))?;
        let mut found = Vec::new();
        for name in names {
            if check_backup_id(&name).is_err() {
                continue;
            }
            let dir = self.root.join(name);
            let set = read_manifest_with(&fs, &dir).and_then(|manifest| {
                if !wanted(&manifest) {
                    return Ok(None);
                }
                check_complete(&fs, &dir, &manifest)?;
                let digest = crate::sha256(&manifest.encode()?);
                Ok(Some(FoundBackup { manifest, digest }))
            });
            match set {
                Ok(set) => found.extend(set),
                Err(error @ BackupError::Io { kind, .. }) if !of_one_set(kind) => {
                    return Err(error);
                }
                Err(_) => {}
            }
        }
        Ok(found)
    }

    /// The manifest of complete set `backup_id`; `None` if the ID is not
    /// valid, there is no such directory, or `wanted` does not accept the
    /// manifest (checked before anything else about the set is told).
    ///
    /// # Errors
    ///
    /// Those of [`read_manifest`](super::read_manifest), and
    /// [`BackupError::MissingFile`] or [`BackupError::LengthMismatch`] for a
    /// set that is not complete.
    pub fn find(
        &self,
        backup_id: &str,
        wanted: &dyn Fn(&BackupManifest) -> bool,
    ) -> Result<Option<BackupManifest>, BackupError> {
        if check_backup_id(backup_id).is_err() {
            return Ok(None);
        }
        let fs = self.session()?;
        let dir = self.root.join(backup_id);
        let is_dir = fs
            .is_dir(&dir)
            .map_err(|error| BackupError::io(IoOp::Open, &error))?;
        if !is_dir {
            return Ok(None);
        }
        let manifest = read_manifest_with(&fs, &dir)?;
        if !wanted(&manifest) {
            return Ok(None);
        }
        check_complete(&fs, &dir, &manifest)?;
        Ok(Some(manifest))
    }

    /// Copies set `backup_id` into the new directory `parent/<backup_id>` on
    /// local storage, to be used without this storage afterwards, and
    /// returns that directory. Its content is
    /// not verified: verify the copy ([`super::verify_backup`]), as
    /// [`super::materialize_durable_backup`] does.
    ///
    /// # Errors
    ///
    /// Those of [`Self::find`], and [`BackupError::Io`]. The caller removes
    /// `parent` after an error.
    pub fn copy_to(&self, backup_id: &str, parent: &Path) -> Result<PathBuf, BackupError> {
        check_backup_id(backup_id)?;
        let target = parent.join(backup_id);
        let fs = self.session()?;
        let dir = self.root.join(backup_id);
        let manifest = read_manifest_with(&fs, &dir)?;
        std::fs::create_dir_all(target.join(SEGMENTS_DIR))
            .map_err(|error| BackupError::io(IoOp::CreateDir, &error))?;
        for file in &manifest.files {
            let (mut from, _) = fs
                .open(&dir.join(&file.path))
                .map_err(|error| BackupError::io(IoOp::Open, &error))?;
            let mut to = std::fs::File::create_new(target.join(&file.path))
                .map_err(|error| BackupError::io(IoOp::Create, &error))?;
            // One byte over the recorded length is enough to be refused.
            io::copy(
                &mut (&mut from).take(file.length.saturating_add(1)),
                &mut to,
            )
            .map_err(|error| BackupError::io(IoOp::Write, &error))?;
        }
        std::fs::write(target.join(MANIFEST_FILE), manifest.encode()?)
            .map_err(|error| BackupError::io(IoOp::Write, &error))?;
        Ok(target)
    }

    /// [`take_durable_backup`](super::take_durable_backup) into this
    /// storage.
    ///
    /// # Errors
    ///
    /// As that function.
    pub fn take_durable(
        &self,
        request: &BackupRequest,
        checkpoints: &dyn CheckpointStore,
        log: &dyn LogStore,
    ) -> Result<BackupReport, BackupError> {
        take_durable_backup_with(&self.session()?, &self.root, request, checkpoints, log)
    }

    /// [`take_snapshot_backup`](super::take_snapshot_backup) into this
    /// storage.
    ///
    /// # Errors
    ///
    /// As that function.
    pub fn take_snapshot(
        &self,
        request: &BackupRequest,
        snapshots: &dyn SnapshotStore,
    ) -> Result<BackupReport, BackupError> {
        take_snapshot_backup_with(&self.session()?, &self.root, request, snapshots)
    }

    /// [`materialize_durable_backup`](super::materialize_durable_backup) of
    /// set `backup_id`.
    ///
    /// # Errors
    ///
    /// As that function, and [`BackupError::InvalidBackupId`].
    pub fn materialize_durable(
        &self,
        backup_id: &str,
        limits: &ImageLimits,
        target: &RestoreTarget<'_>,
        checkpoints: &dyn CheckpointStore,
        log: &dyn LogStore,
    ) -> Result<RestoreReport, BackupError> {
        check_backup_id(backup_id)?;
        let dir = self.root.join(backup_id);
        materialize_durable_with(&self.session()?, &dir, limits, target, checkpoints, log)
    }

    /// [`materialize_snapshot_backup`](super::materialize_snapshot_backup)
    /// of set `backup_id`.
    ///
    /// # Errors
    ///
    /// As that function, and [`BackupError::InvalidBackupId`].
    pub fn materialize_snapshot(
        &self,
        backup_id: &str,
        limits: &ImageLimits,
        target: &RestoreTarget<'_>,
        snapshots: &dyn SnapshotStore,
    ) -> Result<RestoreReport, BackupError> {
        check_backup_id(backup_id)?;
        let dir = self.root.join(backup_id);
        materialize_snapshot_with(&self.session()?, &dir, limits, target, snapshots)
    }
}

/// Whether an I/O error of this kind is about one entry of the directory
/// (not a set, not readable, or removed meanwhile), not about the storage.
fn of_one_set(kind: io::ErrorKind) -> bool {
    matches!(
        kind,
        io::ErrorKind::NotFound
            | io::ErrorKind::NotADirectory
            | io::ErrorKind::PermissionDenied
            | io::ErrorKind::StaleNetworkFileHandle
    )
}

#[cfg(test)]
#[path = "storage_tests.rs"]
mod tests;
