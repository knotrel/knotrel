//! The backup directory as the server uses it: possibly shared by the nodes
//! of a cluster, on a network file system that may fail or hang (ADR 0054).
//!
//! What such a failure must not reach is the graphs:
//!
//! - every file operation is waited for at most the stall limit
//!   ([`BackupStorage`]), so a backup, restore or replace ends and lets go
//!   of its graph;
//! - at most [`READS`] listings and [`JOBS`] copies use the directory at a
//!   time, each kind apart, so waiting ones cannot take the threads graph
//!   work runs on. A copy gets its turn before it holds anything of a graph.
//!   Waiting for a turn needs no limit of its own: once the directory hangs,
//!   the running operations end within the stall limit and the following
//!   ones are refused at once;
//! - nothing reads or writes the directory under a graph's exclusive lock.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use knotrel_storage::backup::BackupStorage;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Listings and single lookups at a time.
const READS: usize = 16;
/// Backups, restores and replaces at a time.
const JOBS: usize = 16;

/// The backup directory of this node. Clones share the limits.
#[derive(Clone, Debug)]
pub(crate) struct Share {
    pub(super) storage: BackupStorage,
    reads: Arc<Semaphore>,
    jobs: Arc<Semaphore>,
}

impl Share {
    pub(crate) fn new(dir: PathBuf, stall: Duration) -> Self {
        Self::over(BackupStorage::new(dir, stall))
    }

    /// The backup directory of `storage`.
    pub(crate) fn over(storage: BackupStorage) -> Self {
        Self {
            storage,
            reads: Arc::new(Semaphore::new(READS)),
            jobs: Arc::new(Semaphore::new(JOBS)),
        }
    }

    pub(crate) fn dir(&self) -> &Path {
        self.storage.root()
    }

    /// Waits for the turn of a backup, restore or replace, which lasts as
    /// long as the permit.
    pub(super) async fn job(&self) -> OwnedSemaphorePermit {
        turn(&self.jobs).await
    }

    /// Runs `read` on a blocking thread in its turn.
    pub(super) async fn read<T: Send + 'static>(
        &self,
        read: impl FnOnce(&BackupStorage) -> T + Send + 'static,
    ) -> T {
        let permit = turn(&self.reads).await;
        let storage = self.storage.clone();
        crate::graphs::joined(
            tokio::task::spawn_blocking(move || {
                let result = read(&storage);
                drop(permit);
                result
            })
            .await,
        )
    }
}

async fn turn(turns: &Arc<Semaphore>) -> OwnedSemaphorePermit {
    Arc::clone(turns)
        .acquire_owned()
        .await
        .expect("the semaphore is never closed")
}

/// Creates directory `dir` if missing and resolves it, waiting at most
/// `limit`: the thread stays behind if the storage hangs.
pub(crate) fn resolve(dir: PathBuf, limit: Duration) -> std::io::Result<PathBuf> {
    let (done, resolved) = std::sync::mpsc::sync_channel(1);
    std::thread::Builder::new()
        .name("knotrel-backup".into())
        .spawn(move || {
            let result = std::fs::create_dir_all(&dir).and_then(|()| std::fs::canonicalize(&dir));
            let _ = done.send(result);
        })?;
    resolved.recv_timeout(limit).unwrap_or_else(|_| {
        Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "the storage did not answer within the time limit",
        ))
    })
}
