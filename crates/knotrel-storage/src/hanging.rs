//! Test instrumentation: a file system that stops answering, as a network
//! mount does when its server is gone.
#![allow(clippy::missing_panics_doc, reason = "test instrumentation")]

use std::io::{self, Read, Write};
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex};

use crate::fsio::{Fs, RealFs, WriteFile};

/// The real file system, on which every operation from the `n`-th on hangs
/// until [`Self::answer`].
#[derive(Debug, Clone)]
pub struct HangingFs(Arc<(Mutex<Plan>, Condvar)>);

#[derive(Debug)]
struct Plan {
    before: usize,
    calls: usize,
    answering: bool,
}

impl HangingFs {
    /// Operations hang after the first `before`.
    #[must_use]
    pub fn after(before: usize) -> Self {
        let plan = Plan {
            before,
            calls: 0,
            answering: false,
        };
        Self(Arc::new((Mutex::new(plan), Condvar::new())))
    }

    /// Makes every operation after the next `more` hang.
    pub fn hang_after(&self, more: usize) {
        let mut plan = self.0.0.lock().unwrap();
        plan.before = plan.calls + more;
        plan.answering = false;
    }

    /// Lets every hanging and later operation go on.
    pub fn answer(&self) {
        self.0.0.lock().unwrap().answering = true;
        self.0.1.notify_all();
    }

    /// The operations asked for so far.
    #[must_use]
    pub fn calls(&self) -> usize {
        self.0.0.lock().unwrap().calls
    }

    fn step(&self) {
        let mut plan = self.0.0.lock().unwrap();
        plan.calls += 1;
        if plan.calls <= plan.before {
            return;
        }
        while !plan.answering {
            plan = self.0.1.wait(plan).unwrap();
        }
    }
}

struct HangingFile<F>(F, HangingFs);

impl Write for HangingFile<Box<dyn WriteFile>> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.1.step();
        self.0.write(buf)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.0.flush()
    }
}

impl WriteFile for HangingFile<Box<dyn WriteFile>> {
    fn sync(&mut self) -> io::Result<()> {
        self.1.step();
        self.0.sync()
    }

    fn set_len(&mut self, len: u64) -> io::Result<()> {
        self.0.set_len(len)
    }
}

impl Read for HangingFile<Box<dyn Read + Send>> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.1.step();
        self.0.read(buf)
    }
}

impl Fs for HangingFs {
    fn create_new(&self, path: &Path) -> io::Result<Box<dyn WriteFile>> {
        self.step();
        Ok(Box::new(HangingFile(
            RealFs.create_new(path)?,
            self.clone(),
        )))
    }

    fn open_append(&self, path: &Path) -> io::Result<Box<dyn WriteFile>> {
        self.step();
        Ok(Box::new(HangingFile(
            RealFs.open_append(path)?,
            self.clone(),
        )))
    }

    fn open(&self, path: &Path) -> io::Result<(Box<dyn Read + Send>, u64)> {
        self.step();
        let (file, len) = RealFs.open(path)?;
        Ok((Box::new(HangingFile(file, self.clone())), len))
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        self.step();
        RealFs.rename(from, to)
    }

    fn sync_dir(&self, dir: &Path) -> io::Result<()> {
        self.step();
        RealFs.sync_dir(dir)
    }

    fn remove(&self, path: &Path) -> io::Result<()> {
        self.step();
        RealFs.remove(path)
    }

    fn list(&self, dir: &Path) -> io::Result<Vec<String>> {
        self.step();
        RealFs.list(dir)
    }

    fn create_dir(&self, dir: &Path) -> io::Result<()> {
        self.step();
        RealFs.create_dir(dir)
    }

    fn remove_tree(&self, dir: &Path) -> io::Result<()> {
        self.step();
        RealFs.remove_tree(dir)
    }

    fn file_len(&self, path: &Path) -> io::Result<Option<u64>> {
        self.step();
        RealFs.file_len(path)
    }

    fn is_dir(&self, path: &Path) -> io::Result<bool> {
        self.step();
        RealFs.is_dir(path)
    }
}
