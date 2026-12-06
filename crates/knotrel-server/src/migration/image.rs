//! The moves of `source_managed` graphs, which have no log: the graph moves
//! as one snapshot, taken by the source once its writes stopped ([ADR 0028]
//! decision 3).
//!
//! Only a graph persisted as snapshots (`external/snapshot`) moves this way;
//! one with persistence `none` keeps nothing to move, and its feeder
//! rebuilds it. The graph must be initialized and not desynchronized: such a
//! graph has no snapshot, and its move is refused.
//!
//! The source records the snapshot's identifier as P, and serves that
//! snapshot's image on the internal listener. The destination receives it
//! into a migration copy in the image state
//! ([`knotrel_storage::transfer::CopyState::Image`]), commits, and installs
//! it as a graph restored from a snapshot: `generation`, `state_version`,
//! `applied_source_position` and the delivery state carry over, and its sync
//! status is not `ready` until the feeder's next barrier (decision 7).
//!
//! [ADR 0028]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md

use std::path::{Path, PathBuf};
use std::sync::Arc;

use knotrel_runtime::{GraphHandle, GraphRecord};

use crate::service::{GraphState, ScopedGraph, Service, SyncStatus, Target};
use crate::snapshot::SnapshotDir;

/// How a graph moves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kind {
    /// A durable graph: its checkpoint and log records.
    Log,
    /// A `source_managed` graph persisted as snapshots: one snapshot image.
    Image,
}

/// How the graph of `record` moves; `None` if it does not.
pub(crate) fn kind(record: &GraphRecord) -> Option<Kind> {
    match (record.mode(), record.persistence()) {
        (Some(crate::durable::MODE), _) => Some(Kind::Log),
        (Some("source_managed"), Some("snapshot")) => Some(Kind::Image),
        _ => None,
    }
}

/// Why the graph of `handle` cannot move as an image now, if it cannot: it
/// is not initialized, or desynchronized.
pub(crate) fn unmovable(handle: &GraphHandle<GraphState>) -> Option<&'static str> {
    // A graph that cannot be read fails at the snapshot: P is not
    // recorded, and the move aborts.
    match handle.read_now(GraphState::sync_position) {
        Ok((0, _)) => Some("the graph is not initialized: it has no snapshot to move"),
        Ok((_, SyncStatus::Desynchronized)) => {
            Some("the graph is desynchronized: it has no snapshot to move")
        }
        _ => None,
    }
}

/// Opens the snapshot directory `path` of the graph of `handle`. Blocking.
fn open(handle: &GraphHandle<GraphState>, path: PathBuf) -> Result<SnapshotDir, String> {
    let tenant = handle.tenant().name().map(str::to_owned);
    SnapshotDir::open_graph(path, handle.id().as_str(), tenant.as_deref()).map_err(
        crate::snapshot::because("cannot open the snapshot directory"),
    )
}

/// Takes a snapshot of the graph of `handle` into its snapshot directory
/// `path`, as `POST /v1/graphs/{graph_id}/snapshots` does, and returns its
/// identifier.
pub(crate) async fn snapshot(
    service: &Service,
    handle: &GraphHandle<GraphState>,
    path: &Path,
) -> Result<u64, String> {
    let (opened, path) = (handle.clone(), path.to_owned());
    let dir = tokio::task::spawn_blocking(move || open(&opened, path));
    let dir = Arc::new(dir.await.unwrap_or_else(stopped)?);
    let target = Target::Graph(Arc::new(ScopedGraph::new(
        handle.clone(),
        crate::ServerMode::SourceManaged,
    )));
    let created = service.create_snapshot_on(&target, Some(&dir)).await;
    let id = created.map_err(text)?.map_err(text)?.snapshot_id;
    id.parse().map_err(text)
}

/// The image of snapshot `id` of the graph of `handle`, in its snapshot
/// directory `path`.
pub(crate) async fn encoded(
    handle: &GraphHandle<GraphState>,
    path: &Path,
    id: u64,
) -> Result<Vec<u8>, String> {
    let (handle, path) = (handle.clone(), path.to_owned());
    let image = tokio::task::spawn_blocking(move || {
        let dir = open(&handle, path)?;
        dir.encoded(knotrel_storage::SnapshotId::new(id))
            .map_err(text)
    });
    image.await.unwrap_or_else(stopped)
}

/// An error as text.
fn text(error: impl std::fmt::Debug) -> String {
    format!("{error:?}")
}

/// The error of a blocking task that stopped unexpectedly.
fn stopped<T>(error: tokio::task::JoinError) -> Result<T, String> {
    Err(error.to_string())
}

#[cfg(test)]
#[path = "image_tests.rs"]
mod tests;
