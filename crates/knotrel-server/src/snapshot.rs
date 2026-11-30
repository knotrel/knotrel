//! Snapshots of the default graph (ADR 0016, #157): the snapshot directory
//! (`KNOTREL_SNAPSHOT_DIR`) and `POST /v1/snapshots`.
//!
//! A snapshot is taken in two steps. Under the graph's read lock, a graph job
//! copies the topology and the synchronization coordinates into memory
//! ([`GraphCopy::capture`]): queries keep running and feeder writes wait only
//! for this copy. Then, off-lock on a blocking thread, the copy is sorted
//! into a canonical image and published atomically by the local store
//! ([`SnapshotDir::publish`]), which also applies retention. A failure never
//! touches the in-memory graph or the snapshots published before.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use knotrel_runtime::GraphSync;
use knotrel_storage::{
    EdgeRecord, GraphConfig, GraphIdentity, ImageLimits, LocalStore, LocalStoreOptions,
    LogicalImage, NodeRecord, PublishReport, SnapshotStore, StoreError,
};

use crate::graph::{ServiceGraph, Topology};

/// The authority token of every snapshot the server takes (ADR 0016): a
/// snapshot directory is accepted only in source-managed mode.
const AUTHORITY: &str = "external";
/// The persistence token of every snapshot the server takes.
const PERSISTENCE: &str = "snapshot";

/// An open, locked snapshot directory with its one-at-a-time flag.
#[derive(Debug)]
pub(crate) struct SnapshotDir {
    path: PathBuf,
    store: LocalStore,
    /// Set while a snapshot is being taken.
    busy: AtomicBool,
}

impl SnapshotDir {
    /// Opens `path` (creating it if missing) and takes its lock, keeping the
    /// default number of snapshots. `limits` bound what a restore reads.
    ///
    /// The error is the reason, for a configuration error message.
    pub(crate) fn open(path: PathBuf, limits: knotrel_core::GraphLimits) -> Result<Self, String> {
        if path.as_os_str().is_empty() {
            return Err("must be a nonempty directory path".into());
        }
        let options = LocalStoreOptions {
            limits: ImageLimits {
                max_nodes: limits.max_nodes.map(|limit| limit as u64),
                max_edges: limits.max_edges.map(|limit| limit as u64),
            },
            ..LocalStoreOptions::default()
        };
        let store = LocalStore::open(&path, options).map_err(|error| match error {
            StoreError::Locked => format!(
                "{} is locked by another process or server: two servers never share \
                 one snapshot directory",
                path.display()
            ),
            other => format!("cannot open {}: {other}", path.display()),
        })?;
        Ok(Self {
            path,
            store,
            busy: AtomicBool::new(false),
        })
    }

    /// The directory, as configured.
    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    /// Marks a snapshot as in progress, or returns `None` if one already is.
    /// The mark is cleared when the returned guard is dropped, however the
    /// snapshot ends (success, failure, cancellation or panic).
    pub(crate) fn try_begin(self: &Arc<Self>) -> Option<InProgress> {
        self.busy
            .compare_exchange(false, true, Ordering::Acquire, Ordering::Relaxed)
            .ok()
            .map(|_| InProgress(Arc::clone(self)))
    }

    /// Sorts the copy into a canonical image and publishes it durably, then
    /// applies retention. Blocking: call it on a blocking thread.
    pub(crate) fn publish(&self, copy: GraphCopy) -> Result<PublishReport, StoreError> {
        let image = LogicalImage::new(
            GraphIdentity {
                graph_id: crate::api::DEFAULT_GRAPH_ID.to_owned(),
                store_key: crate::api::DEFAULT_GRAPH_ID.as_bytes().to_vec(),
                ..GraphIdentity::default()
            },
            copy.config,
            copy.progress,
            copy.nodes,
            copy.edges,
        )?;
        self.store.publish(&mut image.source())
    }
}

/// The in-progress mark of one snapshot; dropping it clears the mark.
#[derive(Debug)]
pub(crate) struct InProgress(Arc<SnapshotDir>);

impl InProgress {
    /// The directory the snapshot is taken in.
    pub(crate) fn dir(&self) -> &Arc<SnapshotDir> {
        &self.0
    }
}

impl Drop for InProgress {
    fn drop(&mut self) {
        self.0.busy.store(false, Ordering::Release);
    }
}

/// A coherent in-memory copy of the graph, taken under the read lock.
///
/// Records are kept in the engine's order; sorting happens off-lock.
#[derive(Debug)]
pub(crate) struct GraphCopy {
    config: GraphConfig,
    progress: knotrel_storage::SourceProgress,
    nodes: Vec<NodeRecord>,
    edges: Vec<EdgeRecord>,
}

impl GraphCopy {
    /// Copies every node and edge with its flag, and the graph's progress.
    /// `O(V + E)` under the caller's read lock, with no I/O.
    pub(crate) fn capture(graph: &ServiceGraph, sync: &GraphSync) -> Self {
        let limits = graph.limits();
        let config = GraphConfig {
            engine: graph.engine().as_str().to_owned(),
            authority: AUTHORITY.to_owned(),
            persistence: PERSISTENCE.to_owned(),
            max_nodes: limits.max_nodes.map(|limit| limit as u64),
            max_edges: limits.max_edges.map(|limit| limit as u64),
            topology_lifecycle: graph.is_lifecycle(),
        };
        let mut nodes = Vec::with_capacity(graph.node_count());
        let mut edges = Vec::with_capacity(graph.edge_count());
        match graph.topology() {
            Topology::Plain(graph) => {
                graph.for_each_node(|id| nodes.push(NodeRecord { id, active: true }));
                graph.for_each_edge(|low, high| {
                    edges.push(EdgeRecord {
                        low,
                        high,
                        enabled: true,
                    });
                });
            }
            Topology::Lifecycle(graph) => {
                graph.for_each_node(|spec| {
                    nodes.push(NodeRecord {
                        id: spec.node,
                        active: spec.active,
                    });
                });
                graph.for_each_edge(|spec| {
                    edges.push(EdgeRecord {
                        low: spec.source,
                        high: spec.target,
                        enabled: spec.enabled,
                    });
                });
            }
        }
        Self {
            config,
            progress: sync.source_progress(),
            nodes,
            edges,
        }
    }
}

/// Why a snapshot was not taken (`409`), or why it failed (`503`).
#[derive(Debug)]
pub(crate) enum SnapshotRefusal {
    /// No snapshot directory is configured.
    Disabled,
    /// Another snapshot is being taken.
    InProgress,
    /// The graph has no generation yet (uninitialized or loading).
    Uninitialized,
    /// The graph is desynchronized: its contents match no source position.
    Desynchronized,
    /// Encoding or the store failed; the previous snapshots are kept. The
    /// reason is for the response message.
    Failed(String),
}

/// A published snapshot, as `POST /v1/snapshots` reports it.
#[derive(Debug, serde::Serialize)]
pub(crate) struct SnapshotCreated {
    /// The snapshot's ID: a decimal string, larger than every earlier one of
    /// the directory.
    pub(crate) snapshot_id: String,
    pub(crate) size_bytes: u64,
    pub(crate) generation: u64,
    pub(crate) state_version: String,
    pub(crate) source_position: Option<String>,
    pub(crate) delivery_sequence: u64,
    pub(crate) node_count: u64,
    pub(crate) edge_count: u64,
    /// Older snapshots removed by retention after this one was published.
    pub(crate) pruned: usize,
}

impl From<&PublishReport> for SnapshotCreated {
    fn from(report: &PublishReport) -> Self {
        let header = &report.snapshot.header;
        Self {
            snapshot_id: report.snapshot.id.to_string(),
            size_bytes: report.snapshot.size_bytes,
            generation: header.progress.generation,
            state_version: header.progress.revision.clone(),
            source_position: header.progress.source_position.clone(),
            delivery_sequence: header.progress.delivery_sequence,
            node_count: header.node_count,
            edge_count: header.edge_count,
            pruned: report.pruned,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use knotrel_core::{EngineConfig, GraphLimits};

    fn temp_dir(name: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "knotrel-server-snapshot-{name}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        dir
    }

    #[test]
    fn a_directory_has_one_owner_and_one_snapshot_at_a_time() {
        let path = temp_dir("owner");
        let dir = Arc::new(SnapshotDir::open(path.clone(), GraphLimits::default()).unwrap());
        assert_eq!(dir.path(), path);
        let error = SnapshotDir::open(path.clone(), GraphLimits::default()).unwrap_err();
        assert!(error.contains("is locked by another process"), "{error}");
        let first = dir.try_begin().expect("first snapshot");
        assert!(dir.try_begin().is_none(), "one snapshot at a time");
        assert!(Arc::ptr_eq(first.dir(), &dir));
        drop(first);
        assert!(dir.try_begin().is_some(), "the mark is cleared on drop");
        drop(dir);
        std::fs::remove_dir_all(&path).unwrap();
    }

    #[test]
    fn unusable_paths_are_refused() {
        let error = SnapshotDir::open(PathBuf::new(), GraphLimits::default()).unwrap_err();
        assert!(error.contains("nonempty"), "{error}");
        let file = temp_dir("file");
        std::fs::write(&file, b"not a directory").unwrap();
        let error = SnapshotDir::open(file.clone(), GraphLimits::default()).unwrap_err();
        assert!(error.starts_with("cannot open"), "{error}");
        std::fs::remove_file(&file).unwrap();
    }

    #[test]
    fn capture_and_publish_record_flags_and_progress() {
        let path = temp_dir("publish");
        let dir = SnapshotDir::open(path.clone(), GraphLimits::default()).unwrap();
        let limits = GraphLimits {
            max_nodes: Some(10),
            max_edges: None,
        };
        let mut graph = ServiceGraph::empty(EngineConfig::CompactBfs, limits, true, false);
        graph.link(1, 2).unwrap();
        graph.link(2, 3).unwrap();
        graph.set_node_active(3, false).unwrap();
        graph.set_edge_enabled(1, 2, false).unwrap();
        let mut sync = GraphSync::new(4);
        sync.begin_generation("pg".into(), "e1".into(), "0/16".into())
            .unwrap();
        sync.increment_version();
        let report = dir.publish(GraphCopy::capture(&graph, &sync)).unwrap();
        let created = SnapshotCreated::from(&report);
        assert_eq!(created.snapshot_id, "1");
        assert_eq!(
            (created.generation, created.state_version.as_str()),
            (1, "1")
        );
        assert_eq!(created.source_position.as_deref(), Some("0/16"));
        assert_eq!((created.node_count, created.edge_count), (3, 2));
        let header = &report.snapshot.header;
        assert_eq!(header.identity.graph_id, "default");
        assert_eq!(header.identity.tenant_id, None);
        assert_eq!(header.config.engine, "compact-bfs");
        assert_eq!(header.config.authority, "external");
        assert_eq!(header.config.persistence, "snapshot");
        assert_eq!(header.config.max_nodes, Some(10));
        assert!(header.config.topology_lifecycle);
        assert_eq!(header.progress.source_id.as_deref(), Some("pg"));
        assert_eq!(header.progress.source_epoch.as_deref(), Some("e1"));

        let mut sink = knotrel_storage::ImageCollector::new();
        dir.store
            .restore(report.snapshot.id, &mut sink)
            .expect("the snapshot verifies");
        let image = sink.into_image().unwrap();
        assert_eq!(
            image.nodes(),
            [
                NodeRecord {
                    id: 1,
                    active: true
                },
                NodeRecord {
                    id: 2,
                    active: true
                },
                NodeRecord {
                    id: 3,
                    active: false
                },
            ]
        );
        assert_eq!(
            image.edges(),
            [
                EdgeRecord {
                    low: 1,
                    high: 2,
                    enabled: false
                },
                EdgeRecord {
                    low: 2,
                    high: 3,
                    enabled: true
                },
            ]
        );
        drop(dir);
        std::fs::remove_dir_all(&path).unwrap();
    }

    #[test]
    fn plain_graphs_of_every_engine_are_captured() {
        for engine in [
            EngineConfig::CompactBfs,
            EngineConfig::EulerTour,
            EngineConfig::Hdt,
            EngineConfig::ClusterForest,
        ] {
            let mut graph = ServiceGraph::empty(engine, GraphLimits::default(), false, false);
            graph.link(5, 9).unwrap();
            graph.add_node(7).unwrap();
            let copy = GraphCopy::capture(&graph, &GraphSync::new(1));
            let mut nodes: Vec<_> = copy.nodes.iter().map(|node| node.id).collect();
            nodes.sort_unstable();
            assert_eq!(nodes, [5, 7, 9], "{engine:?}");
            assert_eq!(
                copy.edges,
                [EdgeRecord {
                    low: 5,
                    high: 9,
                    enabled: true
                }],
                "{engine:?}"
            );
            assert!(copy.nodes.iter().all(|node| node.active));
            assert_eq!(copy.config.engine, engine.as_str());
            assert!(!copy.config.topology_lifecycle);
        }
    }
}
