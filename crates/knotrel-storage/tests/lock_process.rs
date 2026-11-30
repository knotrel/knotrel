//! The store lock between processes.
//!
//! In its own test binary on purpose: spawning a child copies every open
//! descriptor of this process into the child until it starts its program,
//! and the advisory lock belongs to the open lock file. In a binary shared
//! with other store tests, a test that dropped its store and reopened its
//! directory during a spawn could find the lock still held by the
//! half-started child. Cargo runs test binaries one at a time, so nothing
//! else opens a store while this binary spawns.

use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Command, Stdio};

use knotrel_storage::{
    GraphConfig, GraphIdentity, LocalStore, LocalStoreOptions, LogicalImage, NodeRecord,
    SnapshotStore, SourceProgress, StoreError,
};

const CHILD_ENV: &str = "KNOTREL_STORAGE_LOCK_CHILD_DIR";
const CHILD_READY: &str = "KNOTREL_STORAGE_CHILD_LOCKED";

/// Child-process half of `lock_is_held_across_processes`: holds the store
/// lock until its stdin closes. Does nothing in a normal test run.
#[test]
fn lock_holder_child() {
    let Some(dir) = std::env::var_os(CHILD_ENV) else {
        return;
    };
    let store = LocalStore::open(PathBuf::from(dir), LocalStoreOptions::default()).unwrap();
    println!("{CHILD_READY}");
    let mut line = String::new();
    let _ = std::io::stdin().read_line(&mut line);
    drop(store);
}

/// The lock excludes another process, and the operating system releases it
/// when that process is killed.
#[test]
fn lock_is_held_across_processes() {
    let dir = std::env::temp_dir().join(format!("knotrel-storage-lock-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "lock_holder_child",
            "--nocapture",
            "--test-threads=1",
        ])
        .env(CHILD_ENV, &dir)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let stdout = child.stdout.take().unwrap();
    let ready = BufReader::new(stdout)
        .lines()
        .map_while(Result::ok)
        .any(|line| line.contains(CHILD_READY));
    assert!(ready, "child did not take the lock");

    assert_eq!(
        LocalStore::open(&dir, LocalStoreOptions::default()).err(),
        Some(StoreError::Locked)
    );
    child.kill().unwrap();
    child.wait().unwrap();
    let store = LocalStore::open(&dir, LocalStoreOptions::default()).unwrap();
    let image = LogicalImage::new(
        GraphIdentity::default(),
        GraphConfig {
            engine: "compact-bfs".into(),
            authority: "external".into(),
            persistence: "snapshot".into(),
            ..GraphConfig::default()
        },
        SourceProgress::default(),
        [NodeRecord {
            id: 1,
            active: true,
        }],
        [],
    )
    .unwrap();
    store.publish(&mut image.source()).unwrap();
    drop(store);
    std::fs::remove_dir_all(&dir).unwrap();
}
