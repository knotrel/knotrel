//! Tests of the backup directory: storage that hangs, several writers, and
//! sets that are not complete.

use std::sync::Barrier;
use std::sync::atomic::AtomicBool;
use std::time::Instant;

use super::*;
use crate::backup::flow_tests::{durable_graph, durable_record, grow, request, temp};
use crate::backup::{MANIFEST_FILE, SEGMENTS_DIR, verify_backup};
use crate::bounded::tests::{LIMIT, eventually};
use crate::hanging::HangingFs;

const LONG: Duration = Duration::from_secs(60);

fn timed_out<T: std::fmt::Debug>(result: Result<T, BackupError>) -> bool {
    matches!(
        result,
        Err(BackupError::Io {
            kind: io::ErrorKind::TimedOut,
            ..
        })
    )
}

fn names(storage: &BackupStorage) -> Vec<String> {
    let mut names: Vec<String> = storage
        .list(&|_| true)
        .unwrap()
        .into_iter()
        .map(|found| found.manifest.backup_id)
        .collect();
    names.sort();
    names
}

/// At every file operation of a backup, a storage that stops answering ends
/// the backup, releases the log, and leaves either no backup or a whole one,
/// also after the late operation went through.
#[test]
fn a_storage_that_hangs_at_any_step_frees_the_graph_and_exposes_no_partial_set() {
    let graph = durable_graph(4, 11);
    let whole = temp();
    let counted = HangingFs::after(usize::MAX);
    BackupStorage::over(Arc::new(counted.clone()), whole.0.clone(), LONG)
        .take_durable(
            &request("b", durable_record()),
            &graph.checkpoints,
            &graph.log,
        )
        .unwrap();
    let steps = counted.calls();
    assert!(steps > 15, "{steps}");
    let mut completed = 0;
    std::thread::scope(|scope| {
        let runs: Vec<_> = (0..steps)
            .map(|step| {
                scope.spawn(move || {
                    let graph = durable_graph(4, 11);
                    let root = temp();
                    let hanging = HangingFs::after(step);
                    let storage =
                        BackupStorage::over(Arc::new(hanging.clone()), root.0.clone(), LIMIT);
                    let request = request("b", durable_record());
                    let started = Instant::now();
                    let taken = storage.take_durable(&request, &graph.checkpoints, &graph.log);
                    assert!(timed_out(taken), "step {step}");
                    // One wait, not one per operation.
                    assert!(started.elapsed() < LIMIT * 8, "step {step}");
                    assert_eq!(graph.log.holds(), [], "step {step}");
                    grow(&graph.log, 20);
                    let seen = BackupStorage::new(root.0.clone(), LONG);
                    let check = || {
                        let sets = names(&seen);
                        for name in &sets {
                            verify_backup(&root.0.join(name), &ImageLimits::default()).unwrap();
                        }
                        sets.len()
                    };
                    check();
                    hanging.answer();
                    eventually("the thread ends", || storage.stalled() == 0);
                    check()
                })
            })
            .collect();
        for run in runs {
            completed += run.join().unwrap();
        }
    });
    // Those whose manifest had been renamed when the storage hung.
    assert!((1..=2).contains(&completed), "{completed}");
}

#[test]
fn reads_end_too_and_a_storage_that_stays_silent_refuses_at_once() {
    let root = temp();
    let hanging = HangingFs::after(0);
    let storage = BackupStorage::over(Arc::new(hanging.clone()), root.0.clone(), LIMIT);
    assert!(timed_out(storage.find("b", &|_| true)));
    std::thread::scope(|scope| {
        for _ in 1..MAX_STALLED {
            scope.spawn(|| assert!(timed_out(storage.list(&|_| true))));
        }
    });
    assert_eq!(storage.stalled(), MAX_STALLED);
    let calls = hanging.calls();
    let started = Instant::now();
    assert!(timed_out(storage.list(&|_| true)));
    assert!(started.elapsed() < LIMIT);
    assert_eq!(hanging.calls(), calls);
    hanging.answer();
    eventually("the threads end", || storage.stalled() == 0);
    assert_eq!(names(&storage), Vec::<String>::new());
}

/// A listing that stops halfway is an error, never a shorter listing.
#[test]
fn a_listing_cut_short_is_an_error() {
    let graph = durable_graph(4, 6);
    let root = temp();
    let storage = BackupStorage::new(root.0.clone(), LONG);
    for id in ["a", "b", "c"] {
        storage
            .take_durable(
                &request(id, durable_record()),
                &graph.checkpoints,
                &graph.log,
            )
            .unwrap();
    }
    let counted = HangingFs::after(usize::MAX);
    let whole = BackupStorage::over(Arc::new(counted.clone()), root.0.clone(), LONG);
    assert_eq!(names(&whole), ["a", "b", "c"]);
    for step in 0..counted.calls() {
        let hanging = HangingFs::after(step);
        let storage = BackupStorage::over(Arc::new(hanging.clone()), root.0.clone(), LIMIT / 3);
        assert!(timed_out(storage.list(&|_| true)), "step {step}");
        hanging.answer();
    }
}

/// Two nodes (two storages of one directory) take backups under the same
/// and under different names, while a third lists them: a name has one
/// winner, and whatever is listed is whole.
#[test]
fn nodes_writing_one_directory_never_mix_or_expose_partial_sets() {
    const ROUNDS: usize = 5;
    let root = temp();
    let done = AtomicBool::new(false);
    let start = Barrier::new(2);
    let won = AtomicUsize::new(0);
    std::thread::scope(|scope| {
        let listing = scope.spawn(|| {
            let storage = BackupStorage::new(root.0.clone(), LONG);
            let mut seen = 0;
            while !done.load(Ordering::Relaxed) {
                for name in names(&storage) {
                    verify_backup(&root.0.join(&name), &ImageLimits::default()).unwrap();
                    seen += 1;
                }
            }
            seen
        });
        let writers: Vec<_> = ["n1", "n2"]
            .into_iter()
            .map(|node| {
                let (root, start, won) = (&root, &start, &won);
                scope.spawn(move || {
                    let graph = durable_graph(4, 11);
                    let storage = BackupStorage::new(root.0.clone(), LONG);
                    let take = |id: &str| {
                        let request = request(id, durable_record());
                        storage.take_durable(&request, &graph.checkpoints, &graph.log)
                    };
                    for round in 0..ROUNDS {
                        start.wait();
                        match take(&format!("same-{round}")) {
                            Ok(_) => drop(won.fetch_add(1, Ordering::Relaxed)),
                            Err(error) => assert_eq!(error, BackupError::AlreadyExists),
                        }
                        take(&format!("{node}-{round}")).unwrap();
                    }
                })
            })
            .collect();
        for writer in writers {
            writer.join().unwrap();
        }
        done.store(true, Ordering::Relaxed);
        assert!(listing.join().unwrap() > 0);
    });
    assert_eq!(won.load(Ordering::Relaxed), ROUNDS);
    let storage = BackupStorage::new(root.0.clone(), LONG);
    assert_eq!(names(&storage).len(), 3 * ROUNDS);
}

/// A set copied by hand is listed once it is whole, even if its manifest
/// arrives first, and never under a temporary name.
#[test]
fn only_complete_sets_are_listed() {
    let graph = durable_graph(4, 11);
    let root = temp();
    let storage = BackupStorage::new(root.0.clone(), LONG);
    let taken = storage
        .take_durable(
            &request("b", durable_record()),
            &graph.checkpoints,
            &graph.log,
        )
        .unwrap();
    assert_eq!(storage.root(), root.0);
    let found = storage.list(&|_| true).unwrap();
    assert_eq!(found[0].manifest, taken.manifest);
    let bytes = std::fs::read(taken.dir.join(MANIFEST_FILE)).unwrap();
    assert_eq!(found[0].digest, crate::sha256(&bytes));
    assert_eq!(storage.list(&|_| false).unwrap(), []);

    for file in &taken.manifest.files {
        let path = taken.dir.join(&file.path);
        let whole = std::fs::read(&path).unwrap();
        std::fs::write(&path, &whole[..whole.len() - 1]).unwrap();
        assert_eq!(names(&storage), Vec::<String>::new(), "{}", file.path);
        std::fs::remove_file(&path).unwrap();
        assert_eq!(names(&storage), Vec::<String>::new(), "{}", file.path);
        std::fs::write(&path, whole).unwrap();
        assert_eq!(names(&storage), ["b"]);
    }
    let partial = root.0.join("b.partial");
    std::fs::rename(&taken.dir, &partial).unwrap();
    assert_eq!(names(&storage), Vec::<String>::new());
    assert_eq!(storage.find("b.partial", &|_| true), Ok(None));
    std::fs::rename(&partial, &taken.dir).unwrap();
    assert_eq!(names(&storage), ["b"]);
    std::fs::remove_file(taken.dir.join(MANIFEST_FILE)).unwrap();
    assert_eq!(storage.find("b", &|_| true), Err(BackupError::Incomplete));
    assert!(taken.dir.join(SEGMENTS_DIR).is_dir());
}

/// What a caller may not see is not told apart from what is missing.
#[test]
fn an_unwanted_set_is_not_found_even_if_damaged() {
    let graph = durable_graph(4, 11);
    let root = temp();
    let storage = BackupStorage::new(root.0.clone(), LONG);
    let taken = storage
        .take_durable(
            &request("b", durable_record()),
            &graph.checkpoints,
            &graph.log,
        )
        .unwrap();
    assert_eq!(
        storage.find("b", &|_| true),
        Ok(Some(taken.manifest.clone()))
    );
    std::fs::remove_file(taken.dir.join(&taken.manifest.files[0].path)).unwrap();
    assert_eq!(storage.find("b", &|_| false), Ok(None));
    assert!(matches!(
        storage.find("b", &|_| true),
        Err(BackupError::MissingFile { .. })
    ));
    assert_eq!(storage.find("../b", &|_| true), Ok(None));
}

#[test]
fn a_copied_set_verifies_and_a_damaged_one_does_not() {
    let graph = durable_graph(4, 11);
    let (root, local) = (temp(), temp());
    let storage = BackupStorage::new(root.0.clone(), LONG);
    let taken = storage
        .take_durable(
            &request("b", durable_record()),
            &graph.checkpoints,
            &graph.log,
        )
        .unwrap();
    let copy = storage.copy_to("b", &local.0).unwrap();
    let limits = ImageLimits::default();
    assert_eq!(
        verify_backup(&copy, &limits).unwrap().manifest,
        taken.manifest
    );
    // It would mix two copies.
    assert!(storage.copy_to("b", &local.0).is_err());

    let path = taken.dir.join(&taken.manifest.files[0].path);
    let mut bytes = std::fs::read(&path).unwrap();
    bytes.extend_from_slice(b"more");
    std::fs::write(&path, bytes).unwrap();
    let longer = storage.copy_to("b", &local.0.join("longer")).unwrap();
    assert!(verify_backup(&longer, &limits).is_err());

    let hanging = HangingFs::after(6);
    let silent = BackupStorage::over(Arc::new(hanging.clone()), root.0.clone(), LIMIT);
    assert!(timed_out(silent.copy_to("b", &local.0.join("cut"))));
    hanging.answer();
}
