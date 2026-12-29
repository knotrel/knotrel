//! Tests of the bounded file system over one whose operations hang.

use std::time::Instant;

use super::*;
use crate::hanging::HangingFs;
use crate::testfs::TestDir;

/// The limit in these tests: long enough for a real operation on a busy
/// machine, short enough to wait for.
pub(crate) const LIMIT: Duration = Duration::from_millis(300);

pub(crate) fn eventually(what: &str, condition: impl Fn() -> bool) {
    let started = Instant::now();
    while !condition() {
        assert!(started.elapsed() < Duration::from_secs(20), "{what}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

fn bounded(inner: &HangingFs, stalls: &Arc<AtomicUsize>) -> BoundedFs {
    BoundedFs::new(Arc::new(inner.clone()), LIMIT, stalls).unwrap()
}

#[test]
fn every_operation_reaches_the_file_system() {
    let dir = TestDir::new();
    std::fs::create_dir_all(&dir.0).unwrap();
    let stalls = Arc::default();
    let fs = bounded(&HangingFs::after(usize::MAX), &stalls);
    let (sub, a, b) = (dir.0.join("sub"), dir.0.join("sub/a"), dir.0.join("sub/b"));
    assert!(!fs.is_dir(&sub).unwrap());
    fs.create_dir(&sub).unwrap();
    assert!(fs.is_dir(&sub).unwrap());
    assert_eq!(
        fs.create_dir(&sub).unwrap_err().kind(),
        io::ErrorKind::AlreadyExists
    );
    let content: Vec<u8> = (0..700_000_u32).map(|n| n as u8).collect();
    let mut file = fs.create_new(&a).unwrap();
    file.write_all(&content).unwrap();
    file.flush().unwrap();
    file.sync().unwrap();
    drop(file);
    let mut file = fs.open_append(&a).unwrap();
    file.write_all(b"tail").unwrap();
    file.set_len(content.len() as u64).unwrap();
    drop(file);
    fs.rename(&a, &b).unwrap();
    fs.sync_dir(&sub).unwrap();
    assert_eq!(fs.list(&sub).unwrap(), ["b"]);
    assert_eq!(fs.file_len(&b).unwrap(), Some(content.len() as u64));
    assert_eq!(fs.file_len(&a).unwrap(), None);
    assert_eq!(fs.file_len(&sub).unwrap(), None);
    let (mut file, len) = fs.open(&b).unwrap();
    let mut read = Vec::new();
    file.read_to_end(&mut read).unwrap();
    assert_eq!((len, read), (content.len() as u64, content));
    assert_eq!(fs.open(&a).err().unwrap().kind(), io::ErrorKind::NotFound);
    fs.remove(&b).unwrap();
    fs.remove_tree(&sub).unwrap();
    assert!(!sub.exists());
    assert_eq!(stalls.load(Ordering::Relaxed), 0);
}

#[test]
fn a_hanging_operation_ends_the_caller_and_its_thread_ends_later() {
    let dir = TestDir::new();
    std::fs::create_dir_all(&dir.0).unwrap();
    let stalls = Arc::default();
    // The creation answers, the write does not.
    let hanging = HangingFs::after(1);
    let fs = bounded(&hanging, &stalls);
    let mut file = fs.create_new(&dir.0.join("a")).unwrap();
    let started = Instant::now();
    let error = file.write(b"bytes").unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(started.elapsed() >= LIMIT);
    // Nothing else is tried or waited for, closing the file included.
    let started = Instant::now();
    assert_eq!(
        fs.remove(&dir.0.join("a")).unwrap_err().kind(),
        io::ErrorKind::TimedOut
    );
    drop(file);
    assert!(started.elapsed() < LIMIT);
    assert_eq!(hanging.calls(), 2);
    drop(fs);
    assert_eq!(stalls.load(Ordering::Relaxed), 1);
    hanging.answer();
    eventually("the thread ends", || stalls.load(Ordering::Relaxed) == 0);
    // The late write did happen: its outcome was unknown, not undone.
    assert_eq!(std::fs::read(dir.0.join("a")).unwrap(), b"bytes");
}
