//! Test support: temporary directories and a file system with injected
//! faults, shared by the fault tests of the snapshot store, the log and the
//! catalog.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::error::IoOp;
use crate::fsio::{Fs, RealFs, WriteFile};

/// A unique temporary directory, removed on drop.
pub(crate) struct TestDir(pub(crate) PathBuf);

impl TestDir {
    pub(crate) fn new() -> Self {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let name = format!(
            "knotrel-storage-unit-{}-{}-{nanos}",
            std::process::id(),
            COUNTER.fetch_add(1, Ordering::Relaxed)
        );
        Self(std::env::temp_dir().join(name))
    }
}

impl Drop for TestDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// A file-system operation that can fail.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Op {
    Create,
    Append,
    Write,
    Sync,
    Truncate,
    Rename,
    SyncDir,
    Remove,
    List,
    Open,
    Read,
}

impl Op {
    /// Whether the operation changes the disk; [`FaultFs::crash_after`]
    /// counts only these.
    fn mutates(self) -> bool {
        !matches!(self, Self::List | Self::Open | Self::Read)
    }

    /// The [`IoOp`] a store reports for a failure of this operation.
    pub(crate) fn io_op(self) -> IoOp {
        match self {
            Self::Create => IoOp::Create,
            Self::Append => IoOp::Open,
            Self::Write => IoOp::Write,
            Self::Sync => IoOp::Sync,
            Self::Truncate => IoOp::Truncate,
            Self::Rename => IoOp::Rename,
            Self::SyncDir => IoOp::SyncDir,
            Self::Remove => IoOp::Remove,
            Self::List => IoOp::List,
            Self::Open => IoOp::Open,
            Self::Read => IoOp::Read,
        }
    }
}

#[derive(Debug, Default)]
struct Plan {
    /// Fail the matching call after skipping this many of them.
    fail: Option<(Op, usize, io::ErrorKind)>,
    /// After the fault, every later call fails too, as if the process died
    /// (no cleanup reaches the disk).
    crash: bool,
    /// Die at the mutating call after this many of them.
    crash_after: Option<usize>,
    dead: Option<io::ErrorKind>,
}

/// A file system that fails chosen calls. Clones share one plan.
#[derive(Debug, Clone, Default)]
pub(crate) struct FaultFs {
    plan: Arc<Mutex<Plan>>,
}

impl FaultFs {
    /// Fails the `skip + 1`-th call of `op` with `kind`; with `crash`, every
    /// later call fails too.
    pub(crate) fn arm(&self, op: Op, skip: usize, kind: io::ErrorKind, crash: bool) {
        let mut plan = self.plan.lock().unwrap();
        plan.fail = Some((op, skip, kind));
        plan.crash = crash;
        plan.crash_after = None;
        plan.dead = None;
    }

    /// Simulates a process death at the mutating call after `calls` of them:
    /// that call and every later one fail, so nothing after it reaches the
    /// disk.
    pub(crate) fn crash_after(&self, calls: usize) {
        let mut plan = self.plan.lock().unwrap();
        plan.fail = None;
        plan.crash_after = Some(calls);
        plan.dead = None;
    }

    /// Whether the armed fault has not fired yet.
    pub(crate) fn pending(&self) -> bool {
        let plan = self.plan.lock().unwrap();
        plan.fail.is_some() || (plan.crash_after.is_some() && plan.dead.is_none())
    }

    /// Whether a crash fired.
    pub(crate) fn dead(&self) -> bool {
        self.plan.lock().unwrap().dead.is_some()
    }

    pub(crate) fn check(&self, op: Op) -> io::Result<()> {
        let mut plan = self.plan.lock().unwrap();
        if let Some(kind) = plan.dead {
            return Err(kind.into());
        }
        if op.mutates()
            && let Some(left) = plan.crash_after
        {
            if left == 0 {
                plan.dead = Some(io::ErrorKind::Other);
                return Err(io::ErrorKind::Other.into());
            }
            plan.crash_after = Some(left - 1);
        }
        if let Some((fault, skip, kind)) = plan.fail
            && fault == op
        {
            if skip == 0 {
                plan.fail = None;
                if plan.crash {
                    plan.dead = Some(kind);
                }
                return Err(kind.into());
            }
            plan.fail = Some((fault, skip - 1, kind));
        }
        Ok(())
    }
}

/// Writes at most 7 bytes per call, so a write makes many calls and a fault
/// at call `n` leaves a partial file.
struct FaultFile {
    file: File,
    fs: FaultFs,
}

impl Write for FaultFile {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.fs.check(Op::Write)?;
        self.file.write(&buf[..buf.len().min(7)])
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

/// A file being read; every read call may fail.
struct FaultReader {
    inner: Box<dyn Read + Send>,
    fs: FaultFs,
}

impl Read for FaultReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.fs.check(Op::Read)?;
        self.inner.read(buf)
    }
}

impl WriteFile for FaultFile {
    fn sync(&mut self) -> io::Result<()> {
        self.fs.check(Op::Sync)?;
        self.file.sync_all()
    }

    fn set_len(&mut self, len: u64) -> io::Result<()> {
        self.fs.check(Op::Truncate)?;
        self.file.set_len(len)?;
        self.file.seek(SeekFrom::End(0)).map(|_| ())
    }
}

impl Fs for FaultFs {
    fn create_new(&self, path: &Path) -> io::Result<Box<dyn WriteFile>> {
        self.check(Op::Create)?;
        let file = OpenOptions::new().write(true).create_new(true).open(path)?;
        Ok(Box::new(FaultFile {
            file,
            fs: self.clone(),
        }))
    }

    fn open_append(&self, path: &Path) -> io::Result<Box<dyn WriteFile>> {
        self.check(Op::Append)?;
        let mut file = OpenOptions::new().write(true).open(path)?;
        file.seek(SeekFrom::End(0))?;
        Ok(Box::new(FaultFile {
            file,
            fs: self.clone(),
        }))
    }

    fn open(&self, path: &Path) -> io::Result<(Box<dyn Read + Send>, u64)> {
        self.check(Op::Open)?;
        let (inner, len) = RealFs.open(path)?;
        let reader = FaultReader {
            inner,
            fs: self.clone(),
        };
        Ok((Box::new(reader), len))
    }

    fn open_at(&self, path: &Path, offset: u64) -> io::Result<Box<dyn Read + Send>> {
        self.check(Op::Open)?;
        let inner = RealFs.open_at(path, offset)?;
        Ok(Box::new(FaultReader {
            inner,
            fs: self.clone(),
        }))
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.check(Op::Rename)?;
        RealFs.rename(from, to)
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        self.check(Op::SyncDir)?;
        RealFs.sync_dir(dir)
    }

    fn remove(&self, path: &Path) -> io::Result<()> {
        self.check(Op::Remove)?;
        RealFs.remove(path)
    }

    fn list(&self, dir: &Path) -> io::Result<Vec<String>> {
        self.check(Op::List)?;
        RealFs.list(dir)
    }
}
