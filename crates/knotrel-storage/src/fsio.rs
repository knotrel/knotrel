//! The private file-system layer of the local stores, injectable for fault
//! tests (`crate::testfs`). Locks and directory creation use `std::fs`
//! directly.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, Read, Seek, SeekFrom, Write};
use std::panic::{RefUnwindSafe, UnwindSafe};
use std::path::Path;

/// Read buffer of a file opened for reading.
const READ_BUFFER: usize = 64 * 1024;

/// A file being written by a publication or a log.
pub(crate) trait WriteFile: Write + Send {
    /// Flushes the file's data and metadata to stable storage.
    fn sync(&mut self) -> io::Result<()>;
    /// Truncates (or extends) the file to `len` bytes.
    fn set_len(&mut self, len: u64) -> io::Result<()>;
}

/// The file-system operations of the local stores, injectable for fault
/// tests.
pub(crate) trait Fs: Send + Sync + UnwindSafe + RefUnwindSafe + fmt::Debug {
    /// Creates a new file for writing; fails if it exists.
    fn create_new(&self, path: &Path) -> io::Result<Box<dyn WriteFile>>;
    /// Opens an existing file for writing at its end.
    fn open_append(&self, path: &Path) -> io::Result<Box<dyn WriteFile>>;
    /// Opens a file for reading and returns it with its length.
    fn open(&self, path: &Path) -> io::Result<(Box<dyn Read + Send>, u64)>;
    /// Opens a file for reading from byte `offset`, which it holds.
    fn open_at(&self, path: &Path, offset: u64) -> io::Result<Box<dyn Read + Send>> {
        let (mut reader, _) = self.open(path)?;
        io::copy(&mut (&mut reader).take(offset), &mut io::sink())?;
        Ok(reader)
    }
    /// Renames `from` to `to`.
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    /// Flushes the directory's entries to stable storage.
    fn sync_dir(&self, dir: &Path) -> io::Result<()>;
    /// Removes a file.
    fn remove(&self, path: &Path) -> io::Result<()>;
    /// The names of the directory's entries that are valid UTF-8.
    fn list(&self, dir: &Path) -> io::Result<Vec<String>>;

    /// Creates one directory; fails if it exists.
    fn create_dir(&self, dir: &Path) -> io::Result<()> {
        fs::create_dir(dir)
    }
    /// Removes a directory with its content.
    fn remove_tree(&self, dir: &Path) -> io::Result<()> {
        fs::remove_dir_all(dir)
    }
    /// The length of a regular file; `None` if `path` is anything else or
    /// does not exist.
    fn file_len(&self, path: &Path) -> io::Result<Option<u64>> {
        match fs::metadata(path) {
            Ok(found) => Ok(found.is_file().then_some(found.len())),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }
    /// Whether `path` is a directory.
    fn is_dir(&self, path: &Path) -> io::Result<bool> {
        match fs::metadata(path) {
            Ok(found) => Ok(found.is_dir()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
        }
    }
}

/// The real file system.
#[derive(Debug, Default)]
pub(crate) struct RealFs;

impl WriteFile for File {
    fn sync(&mut self) -> io::Result<()> {
        // On Apple platforms std uses F_FULLFSYNC, which also flushes the
        // drive cache.
        self.sync_all()
    }

    /// Truncates the file and moves the write position to its new end, so
    /// later writes continue there instead of leaving a hole.
    fn set_len(&mut self, len: u64) -> io::Result<()> {
        File::set_len(self, len)?;
        self.seek(SeekFrom::End(0)).map(|_| ())
    }
}

impl Fs for RealFs {
    fn create_new(&self, path: &Path) -> io::Result<Box<dyn WriteFile>> {
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;
        Ok(Box::new(file))
    }

    /// A plain write handle positioned at the end rather than an append-mode
    /// one: on Windows an append-only handle may not truncate.
    fn open_append(&self, path: &Path) -> io::Result<Box<dyn WriteFile>> {
        let mut file = OpenOptions::new().write(true).open(path)?;
        file.seek(SeekFrom::End(0))?;
        Ok(Box::new(file))
    }

    fn open(&self, path: &Path) -> io::Result<(Box<dyn Read + Send>, u64)> {
        let file = File::open(path)?;
        let len = file.metadata()?.len();
        Ok((Box::new(BufReader::with_capacity(READ_BUFFER, file)), len))
    }

    fn open_at(&self, path: &Path, offset: u64) -> io::Result<Box<dyn Read + Send>> {
        let mut file = File::open(path)?;
        file.seek(SeekFrom::Start(offset))?;
        Ok(Box::new(BufReader::with_capacity(READ_BUFFER, file)))
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        fs::rename(from, to)
    }

    #[cfg(unix)]
    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        File::open(dir)?.sync_all()
    }

    /// std cannot open a directory on Windows without `unsafe` flags, so the
    /// directory entry is not flushed explicitly there (documented platform
    /// assumption).
    #[cfg(not(unix))]
    fn sync_dir(&self, _dir: &Path) -> io::Result<()> {
        Ok(())
    }

    fn remove(&self, path: &Path) -> io::Result<()> {
        fs::remove_file(path)
    }

    fn list(&self, dir: &Path) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in fs::read_dir(dir)? {
            if let Ok(name) = entry?.file_name().into_string() {
                names.push(name);
            }
        }
        Ok(names)
    }
}

/// Opens (creating it if needed) the lock file `path` and takes an exclusive
/// advisory lock on it ([`File::try_lock`]). Returns `Ok(None)` if another
/// owner holds the lock. The lock lasts as long as the returned file.
pub(crate) fn try_lock(path: &Path) -> io::Result<Option<File>> {
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)?;
    match file.try_lock() {
        Ok(()) => Ok(Some(file)),
        Err(fs::TryLockError::WouldBlock) => Ok(None),
        Err(fs::TryLockError::Error(e)) => Err(e),
    }
}

/// Removes `path`; `Ok(false)` if it did not exist.
pub(crate) fn remove_if_present(fs: &dyn Fs, path: &Path) -> io::Result<bool> {
    match fs.remove(path) {
        Ok(()) => Ok(true),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(e) => Err(e),
    }
}

/// Publishes `bytes` atomically and durably as `target` in `dir`: write
/// `temp`, sync it, rename it to `target`, sync the directory. On failure the
/// temporary file is removed (best effort); if only the directory sync
/// failed, `target` is withdrawn too (best effort), so a failed publication
/// stays invisible as far as the file system allows. Returns the failed
/// operation with its error.
pub(crate) fn publish_atomically(
    fs: &dyn Fs,
    dir: &Path,
    temp: &Path,
    target: &Path,
    bytes: &[u8],
) -> Result<(), (crate::error::IoOp, io::Error)> {
    write_and_rename(fs, temp, target, bytes)?;
    if let Err(e) = fs.sync_dir(dir) {
        let _ = fs.remove(target);
        let _ = fs.sync_dir(dir);
        return Err((crate::error::IoOp::SyncDir, e));
    }
    Ok(())
}

/// [`publish_atomically`] over an existing `target`. If only the directory
/// sync fails, the new content stays, since the old one is gone: a crash may
/// bring back either.
pub(crate) fn replace_atomically(
    fs: &dyn Fs,
    dir: &Path,
    temp: &Path,
    target: &Path,
    bytes: &[u8],
) -> Result<(), (crate::error::IoOp, io::Error)> {
    write_and_rename(fs, temp, target, bytes)?;
    fs.sync_dir(dir)
        .map_err(|e| (crate::error::IoOp::SyncDir, e))
}

/// Writes and syncs `temp`, then renames it to `target`. On failure the
/// temporary file is removed (best effort).
fn write_and_rename(
    fs: &dyn Fs,
    temp: &Path,
    target: &Path,
    bytes: &[u8],
) -> Result<(), (crate::error::IoOp, io::Error)> {
    use crate::error::IoOp;
    let written = (|| {
        let mut file = fs.create_new(temp).map_err(|e| (IoOp::Create, e))?;
        file.write_all(bytes).map_err(|e| (IoOp::Write, e))?;
        file.flush().map_err(|e| (IoOp::Write, e))?;
        file.sync().map_err(|e| (IoOp::Sync, e))?;
        drop(file);
        fs.rename(temp, target).map_err(|e| (IoOp::Rename, e))
    })();
    if written.is_err() {
        let _ = fs.remove(temp);
    }
    written
}
