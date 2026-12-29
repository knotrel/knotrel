//! Backup set directories: creation, manifest publication and verification.

use std::io::{self, Read};
use std::path::{Path, PathBuf};

use crate::backup::error::BackupError;
use crate::backup::manifest::{
    BackupManifest, FileDigester, MANIFEST_FILE, MAX_BACKUP_ID_BYTES, MAX_MANIFEST_BYTES,
    SEGMENTS_DIR, SHA256SUMS_FILE,
};
use crate::error::IoOp;
use crate::fsio::{Fs, RealFs, publish_atomically};

/// Suffix of a file being written before its rename.
const TEMP_SUFFIX: &str = ".tmp";
/// Read buffer of a verification.
const READ_BUFFER: usize = 64 * 1024;

/// Checks a backup ID: 1 to [`MAX_BACKUP_ID_BYTES`] bytes of ASCII letters,
/// digits, `-` and `_`. Such an ID is always a single path component that
/// cannot leave the backup directory, on every platform.
///
/// # Errors
///
/// [`BackupError::InvalidBackupId`] otherwise.
///
/// # Example
///
/// ```
/// use knotrel_storage::backup::check_backup_id;
///
/// assert!(check_backup_id("b_2026-12-02_01").is_ok());
/// assert!(check_backup_id("../escape").is_err());
/// ```
pub fn check_backup_id(id: &str) -> Result<(), BackupError> {
    let valid = !id.is_empty()
        && id.len() <= MAX_BACKUP_ID_BYTES
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_');
    if valid {
        Ok(())
    } else {
        Err(BackupError::InvalidBackupId)
    }
}

/// A backup set whose files all matched its manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedBackup {
    /// The backup set's directory.
    pub dir: PathBuf,
    /// Its manifest.
    pub manifest: BackupManifest,
    /// Total bytes of the files checked, the manifest excluded. Reported as
    /// the bytes read by a restore (ADR 0021, decision 8).
    pub bytes_checked: u64,
}

/// Creates the directory of a new backup set, `root/<backup_id>/`, with its
/// `segments/` subdirectory. `root` must exist.
///
/// The set stays incomplete until [`publish_manifest`] succeeds. A set that
/// failed or was interrupted is never reused: the caller removes it and
/// starts a new backup with a new ID.
///
/// # Errors
///
/// - [`BackupError::InvalidBackupId`] if `backup_id` is not a valid ID;
/// - [`BackupError::AlreadyExists`] if the directory exists, complete or not;
/// - [`BackupError::Io`] if it cannot be created.
pub fn create_backup_dir(root: &Path, backup_id: &str) -> Result<PathBuf, BackupError> {
    create_backup_dir_with(&RealFs, root, backup_id)
}

/// [`create_backup_dir`] over an injectable file system.
pub(crate) fn create_backup_dir_with(
    fs: &dyn Fs,
    root: &Path,
    backup_id: &str,
) -> Result<PathBuf, BackupError> {
    check_backup_id(backup_id)?;
    let dir = root.join(backup_id);
    fs.create_dir(&dir).map_err(|e| match e.kind() {
        io::ErrorKind::AlreadyExists => BackupError::AlreadyExists,
        _ => BackupError::io(IoOp::CreateDir, &e),
    })?;
    if let Err(error) = fs.create_dir(&dir.join(SEGMENTS_DIR)) {
        let _ = fs.remove_tree(&dir);
        return Err(BackupError::io(IoOp::CreateDir, &error));
    }
    Ok(dir)
}

/// Publishes the manifest of the backup set in `dir`, completing it.
///
/// The caller has copied every file the manifest lists. The steps are:
/// publish `SHA256SUMS` (temporary file, sync, rename, directory sync), then write the
/// manifest to a temporary file, sync it, rename it to `MANIFEST` and sync the
/// directory. The manifest is always the last file published. If any step
/// fails, the temporary files are removed and, if the directory sync failed
/// after the rename, `MANIFEST` too, so a failed publication leaves an
/// incomplete set (best effort; a process killed at any point leaves at most
/// temporary files and no `MANIFEST`, or a durable one).
///
/// The manifest is validated first; the files themselves are not
/// re-read (use [`verify_backup_set`]).
///
/// # Errors
///
/// - [`BackupError::InvalidManifest`] if the manifest breaks a rule, or names
///   another backup ID than the directory; nothing is written;
/// - [`BackupError::AlreadyExists`] if `dir` already has a manifest;
/// - [`BackupError::Io`] if a step fails.
pub fn publish_manifest(dir: &Path, manifest: &BackupManifest) -> Result<(), BackupError> {
    publish_manifest_with(&RealFs, dir, manifest)
}

/// [`publish_manifest`] over an injectable file system.
pub(crate) fn publish_manifest_with(
    fs: &dyn Fs,
    dir: &Path,
    manifest: &BackupManifest,
) -> Result<(), BackupError> {
    let bytes = manifest.encode()?;
    if dir.file_name().and_then(|n| n.to_str()) != Some(manifest.backup_id.as_str()) {
        return Err(BackupError::InvalidManifest(
            "the backup ID differs from the directory name".into(),
        ));
    }
    let target = dir.join(MANIFEST_FILE);
    match fs.open(&target) {
        Ok(_) => return Err(BackupError::AlreadyExists),
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(BackupError::io(IoOp::Open, &e)),
    }
    publish(fs, dir, SHA256SUMS_FILE, manifest.sha256sums().as_bytes())?;
    publish(fs, dir, MANIFEST_FILE, &bytes)
}

/// Publishes `name` in `dir` atomically (temporary file, sync, rename,
/// directory sync); a failure withdraws it as far as the file system allows.
fn publish(fs: &dyn Fs, dir: &Path, name: &str, bytes: &[u8]) -> Result<(), BackupError> {
    let temp = dir.join(format!("{name}{TEMP_SUFFIX}"));
    publish_atomically(fs, dir, &temp, &dir.join(name), bytes)
        .map_err(|(op, error)| BackupError::io(op, &error))
}

/// Reads and decodes the manifest of the backup set in `dir`, without
/// checking the other files.
///
/// # Errors
///
/// - [`BackupError::Incomplete`] if there is no `MANIFEST`;
/// - [`BackupError::CorruptManifest`] or
///   [`BackupError::UnsupportedVersion`] from [`BackupManifest::decode`], or if
///   the manifest is larger than [`MAX_MANIFEST_BYTES`] or names another
///   backup ID than the directory;
/// - [`BackupError::Io`] if it cannot be read.
pub fn read_manifest(dir: &Path) -> Result<BackupManifest, BackupError> {
    read_manifest_with(&RealFs, dir)
}

/// [`read_manifest`] over an injectable file system.
pub(crate) fn read_manifest_with(fs: &dyn Fs, dir: &Path) -> Result<BackupManifest, BackupError> {
    let (reader, len) = match fs.open(&dir.join(MANIFEST_FILE)) {
        Ok(opened) => opened,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Err(BackupError::Incomplete),
        Err(e) => return Err(BackupError::io(IoOp::Open, &e)),
    };
    if len > MAX_MANIFEST_BYTES {
        return Err(BackupError::corrupt("larger than the manifest size bound"));
    }
    let mut bytes = Vec::with_capacity(len as usize);
    reader
        .take(MAX_MANIFEST_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| BackupError::io(IoOp::Read, &e))?;
    let manifest = BackupManifest::decode(&bytes)?;
    if dir.file_name().and_then(|n| n.to_str()) != Some(manifest.backup_id.as_str()) {
        return Err(BackupError::corrupt(
            "the backup ID differs from the directory name",
        ));
    }
    Ok(manifest)
}

/// Checks that every file `manifest` lists is in `dir` with its recorded
/// length, without reading it: a set still being copied into the backup
/// directory by hand is not offered for a restore. `O(files)`.
///
/// # Errors
///
/// [`BackupError::MissingFile`], [`BackupError::LengthMismatch`] or
/// [`BackupError::Io`] for the first file that fails.
pub(crate) fn check_complete(
    fs: &dyn Fs,
    dir: &Path,
    manifest: &BackupManifest,
) -> Result<(), BackupError> {
    for file in &manifest.files {
        let found = fs
            .file_len(&dir.join(&file.path))
            .map_err(|e| BackupError::io(IoOp::Open, &e))?;
        match found {
            Some(length) if length == file.length => {}
            Some(found) => {
                return Err(BackupError::LengthMismatch {
                    path: file.path.clone(),
                    expected: file.length,
                    found,
                });
            }
            None => {
                return Err(BackupError::MissingFile {
                    path: file.path.clone(),
                });
            }
        }
    }
    Ok(())
}

/// Verifies the backup set in `dir`: decodes its manifest, then checks the
/// length and SHA-256 digest of every file it lists. Files the manifest does
/// not list (such as `SHA256SUMS`) are ignored.
///
/// This is the file-level part of the checks a restore runs before writing
/// anything (ADR 0021, decision 4); the record-level checks of the checkpoint
/// and segments come on top. `O(total bytes)` time, constant memory beyond
/// the manifest.
///
/// # Errors
///
/// Every error of [`read_manifest`], then for the first file that fails:
/// [`BackupError::MissingFile`], [`BackupError::LengthMismatch`] (for
/// example a truncated segment, detected before its digest is computed),
/// [`BackupError::DigestMismatch`] or [`BackupError::Io`].
///
/// # Example
///
/// ```
/// use knotrel_storage::backup::{verify_backup_set, BackupError};
///
/// # let root = std::env::temp_dir().join(format!("knotrel-backup-doc-{}", std::process::id()));
/// # std::fs::create_dir_all(&root).unwrap();
/// let dir = knotrel_storage::backup::create_backup_dir(&root, "b-1")?;
/// // Nothing published yet: the set is incomplete, never a backup.
/// assert_eq!(verify_backup_set(&dir), Err(BackupError::Incomplete));
/// # std::fs::remove_dir_all(&root).ok();
/// # Ok::<(), BackupError>(())
/// ```
pub fn verify_backup_set(dir: &Path) -> Result<VerifiedBackup, BackupError> {
    verify_backup_set_with(&RealFs, dir)
}

/// [`verify_backup_set`] over an injectable file system.
pub(crate) fn verify_backup_set_with(
    fs: &dyn Fs,
    dir: &Path,
) -> Result<VerifiedBackup, BackupError> {
    let manifest = read_manifest_with(fs, dir)?;
    let mut bytes_checked = 0_u64;
    let mut buffer = vec![0; READ_BUFFER];
    for file in &manifest.files {
        let path = dir.join(&file.path);
        let (mut reader, len) = match fs.open(&path) {
            Ok(opened) => opened,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                return Err(BackupError::MissingFile {
                    path: file.path.clone(),
                });
            }
            Err(e) => return Err(BackupError::io(IoOp::Open, &e)),
        };
        if len != file.length {
            return Err(BackupError::LengthMismatch {
                path: file.path.clone(),
                expected: file.length,
                found: len,
            });
        }
        let mut digester = FileDigester::new();
        let mut read = 0_u64;
        loop {
            let n = match reader.read(&mut buffer) {
                Ok(0) => break,
                Ok(n) => n,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(BackupError::io(IoOp::Read, &e)),
            };
            read += n as u64;
            if read > file.length {
                break;
            }
            digester.update(&buffer[..n]);
        }
        if read != file.length {
            // The file changed length while it was read.
            return Err(BackupError::LengthMismatch {
                path: file.path.clone(),
                expected: file.length,
                found: read,
            });
        }
        if digester.finish() != file.sha256 {
            return Err(BackupError::DigestMismatch {
                path: file.path.clone(),
            });
        }
        bytes_checked += file.length;
    }
    Ok(VerifiedBackup {
        dir: dir.to_path_buf(),
        manifest,
        bytes_checked,
    })
}
