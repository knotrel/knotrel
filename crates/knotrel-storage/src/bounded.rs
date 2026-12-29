//! A file system whose operations end within a time limit, for storage that
//! may stop answering, such as a network mount ([`crate::backup::BackupStorage`]).
//!
//! An operation on a hung mount cannot be cancelled. So every operation runs
//! on a thread that belongs to one [`BoundedFs`], and the caller waits for
//! it at most `limit`. After the first operation that does not end in time
//! the file system has *stalled*: that operation and every later one fail
//! with [`io::ErrorKind::TimedOut`] at once, so the caller ends and releases
//! what it holds. The thread stays behind until its operation returns, then
//! ends without running anything else.
//!
//! What a late operation did is unknown to the caller. Callers must be safe
//! either way, as after a crash.

use std::collections::HashMap;
use std::fmt;
use std::io::{self, BufReader, Read, Write};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError, mpsc};
use std::time::Duration;

use crate::fsio::{Fs, WriteFile};

/// The most bytes one read operation moves.
const READ_CHUNK: usize = 256 * 1024;
/// A file is synced after this many written bytes, so that no single sync
/// has a whole large file to flush within the limit.
const SYNC_EVERY: u64 = 64 << 20;

/// The files open on the thread, by handle.
#[derive(Default)]
struct Files {
    next: u64,
    writers: HashMap<u64, Box<dyn WriteFile>>,
    readers: HashMap<u64, Box<dyn Read + Send>>,
}

impl Files {
    fn handle(&mut self) -> u64 {
        self.next += 1;
        self.next
    }

    fn writer(&mut self, handle: u64) -> io::Result<&mut Box<dyn WriteFile>> {
        self.writers
            .get_mut(&handle)
            .ok_or_else(|| io::ErrorKind::NotFound.into())
    }
}

type Job = Box<dyn FnOnce(&mut Files) + Send>;

/// Counts one stalled thread until it ends.
struct Stalled(Arc<AtomicUsize>);

impl Stalled {
    fn new(count: &Arc<AtomicUsize>) -> Self {
        count.fetch_add(1, Ordering::Relaxed);
        Self(Arc::clone(count))
    }
}

impl Drop for Stalled {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

/// Shared by the callers and the thread. The mark is dropped with the last
/// of them, which for a stalled thread is the thread.
#[derive(Default)]
struct State {
    stalled: AtomicBool,
    mark: OnceLock<Stalled>,
}

struct Shared {
    jobs: Mutex<mpsc::Sender<Job>>,
    state: Arc<State>,
    limit: Duration,
    stalls: Arc<AtomicUsize>,
}

impl Shared {
    fn jobs(&self) -> MutexGuard<'_, mpsc::Sender<Job>> {
        self.jobs.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs `job` on the thread and returns its result, or
    /// [`io::ErrorKind::TimedOut`] once it has stalled.
    fn run<T: Send + 'static>(
        &self,
        job: impl FnOnce(&mut Files) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        if self.state.stalled.load(Ordering::Acquire) {
            return Err(timed_out());
        }
        let (done, result) = mpsc::sync_channel(1);
        let job: Job = Box::new(move |files| {
            let _ = done.send(job(files));
        });
        let ended = || io::Error::other("the storage thread ended");
        self.jobs().send(job).map_err(|_| ended())?;
        match result.recv_timeout(self.limit) {
            Ok(result) => result,
            Err(mpsc::RecvTimeoutError::Disconnected) => Err(ended()),
            Err(mpsc::RecvTimeoutError::Timeout) => {
                self.state.mark.get_or_init(|| Stalled::new(&self.stalls));
                self.state.stalled.store(true, Ordering::Release);
                Err(timed_out())
            }
        }
    }
}

fn timed_out() -> io::Error {
    io::Error::new(
        io::ErrorKind::TimedOut,
        "the storage did not answer within the time limit",
    )
}

/// See the module documentation.
#[derive(Clone)]
pub(crate) struct BoundedFs {
    shared: Arc<Shared>,
    inner: Arc<dyn Fs>,
}

impl fmt::Debug for BoundedFs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BoundedFs")
            .field("inner", &self.inner)
            .field("limit", &self.shared.limit)
            .finish_non_exhaustive()
    }
}

impl BoundedFs {
    /// `inner` with each operation bounded by `limit`. `stalls` counts the
    /// threads left behind by stalled file systems.
    ///
    /// # Errors
    ///
    /// If the thread cannot be started.
    pub(crate) fn new(
        inner: Arc<dyn Fs>,
        limit: Duration,
        stalls: &Arc<AtomicUsize>,
    ) -> io::Result<Self> {
        let (jobs, queue) = mpsc::channel::<Job>();
        let state = Arc::new(State::default());
        let seen = Arc::clone(&state);
        std::thread::Builder::new()
            .name("knotrel-backup".into())
            .spawn(move || {
                let mut files = Files::default();
                while let Ok(job) = queue.recv() {
                    job(&mut files);
                    if seen.stalled.load(Ordering::Acquire) {
                        break;
                    }
                }
                // Closing a file may block too: before the mark is dropped.
                drop(files);
                drop(seen);
            })?;
        Ok(Self {
            shared: Arc::new(Shared {
                jobs: Mutex::new(jobs),
                state,
                limit,
                stalls: Arc::clone(stalls),
            }),
            inner,
        })
    }

    /// Runs `operation` of the inner file system on `path`.
    fn on<T: Send + 'static>(
        &self,
        path: &Path,
        operation: impl FnOnce(&dyn Fs, &Path) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let (fs, path) = (Arc::clone(&self.inner), path.to_path_buf());
        self.shared.run(move |_| operation(&*fs, &path))
    }

    /// Opens a file for writing with `open`.
    fn writer(
        &self,
        path: &Path,
        open: impl FnOnce(&dyn Fs, &Path) -> io::Result<Box<dyn WriteFile>> + Send + 'static,
    ) -> io::Result<Box<dyn WriteFile>> {
        let (fs, path) = (Arc::clone(&self.inner), path.to_path_buf());
        let handle = self.shared.run(move |files| {
            let file = open(&*fs, &path)?;
            let handle = files.handle();
            files.writers.insert(handle, file);
            Ok(handle)
        })?;
        Ok(Box::new(Writer {
            shared: Arc::clone(&self.shared),
            handle,
            unsynced: 0,
        }))
    }
}

impl Fs for BoundedFs {
    fn create_new(&self, path: &Path) -> io::Result<Box<dyn WriteFile>> {
        self.writer(path, |fs, path| fs.create_new(path))
    }

    fn open_append(&self, path: &Path) -> io::Result<Box<dyn WriteFile>> {
        self.writer(path, |fs, path| fs.open_append(path))
    }

    fn open(&self, path: &Path) -> io::Result<(Box<dyn Read + Send>, u64)> {
        let (fs, path) = (Arc::clone(&self.inner), path.to_path_buf());
        let (handle, len) = self.shared.run(move |files| {
            let (file, len) = fs.open(&path)?;
            let handle = files.handle();
            files.readers.insert(handle, file);
            Ok((handle, len))
        })?;
        let reader = Reader {
            shared: Arc::clone(&self.shared),
            handle,
        };
        Ok((Box::new(BufReader::with_capacity(READ_CHUNK, reader)), len))
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        let to = to.to_path_buf();
        self.on(from, move |fs, from| fs.rename(from, &to))
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        self.on(dir, |fs, dir| fs.sync_dir(dir))
    }

    fn remove(&self, path: &Path) -> io::Result<()> {
        self.on(path, |fs, path| fs.remove(path))
    }

    fn list(&self, dir: &Path) -> io::Result<Vec<String>> {
        self.on(dir, |fs, dir| fs.list(dir))
    }

    fn create_dir(&self, dir: &Path) -> io::Result<()> {
        self.on(dir, |fs, dir| fs.create_dir(dir))
    }

    fn remove_tree(&self, dir: &Path) -> io::Result<()> {
        self.on(dir, |fs, dir| fs.remove_tree(dir))
    }

    fn file_len(&self, path: &Path) -> io::Result<Option<u64>> {
        self.on(path, |fs, path| fs.file_len(path))
    }

    fn is_dir(&self, path: &Path) -> io::Result<bool> {
        self.on(path, |fs, path| fs.is_dir(path))
    }
}

/// A file written through the thread.
struct Writer {
    shared: Arc<Shared>,
    handle: u64,
    /// Bytes written since the last sync.
    unsynced: u64,
}

impl Writer {
    fn on(
        &self,
        operation: impl FnOnce(&mut dyn WriteFile) -> io::Result<()> + Send + 'static,
    ) -> io::Result<()> {
        let handle = self.handle;
        self.shared
            .run(move |files| operation(&mut **files.writer(handle)?))
    }
}

impl Write for Writer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let bytes = buf.to_vec();
        self.on(move |file| file.write_all(&bytes))?;
        self.unsynced += buf.len() as u64;
        if self.unsynced >= SYNC_EVERY {
            self.sync()?;
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.on(|file| file.flush())
    }
}

impl WriteFile for Writer {
    fn sync(&mut self) -> io::Result<()> {
        self.unsynced = 0;
        self.on(|file| file.sync())
    }

    fn set_len(&mut self, len: u64) -> io::Result<()> {
        self.on(move |file| file.set_len(len))
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        // Closed on the thread, and waited for: on a network file system
        // closing a file writes it back.
        let handle = self.handle;
        let _ = self.shared.run(move |files| {
            files.writers.remove(&handle);
            Ok(())
        });
    }
}

/// A file read through the thread.
struct Reader {
    shared: Arc<Shared>,
    handle: u64,
}

impl Read for Reader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let (handle, wanted) = (self.handle, buf.len().min(READ_CHUNK));
        let bytes = self.shared.run(move |files| {
            let file = files
                .readers
                .get_mut(&handle)
                .ok_or(io::ErrorKind::NotFound)?;
            let mut bytes = vec![0; wanted];
            let read = file.read(&mut bytes)?;
            bytes.truncate(read);
            Ok(bytes)
        })?;
        buf[..bytes.len()].copy_from_slice(&bytes);
        Ok(bytes.len())
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        let handle = self.handle;
        let _ = self.shared.run(move |files| {
            files.readers.remove(&handle);
            Ok(())
        });
    }
}

#[cfg(test)]
#[path = "bounded_tests.rs"]
pub(crate) mod tests;
