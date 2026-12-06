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
    EdgeRecord, GraphConfig, GraphIdentity, LocalStore, LocalStoreOptions, LogicalImage,
    NodeRecord, PublishReport, SnapshotStore, StoreError,
};

use crate::graph::{ServiceGraph, Topology};

// A restored source position always fits the feeder API: the snapshot format
// bounds every text by the same 256 bytes.
const _: () = assert!(knotrel_storage::MAX_TEXT_BYTES <= crate::api::MAX_SOURCE_POSITION_BYTES);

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
    /// The graph whose snapshots these are: `default`, or a created graph.
    graph_id: String,
    /// The created graph's tenant; `None` for the default graph and the
    /// local default tenant.
    tenant_id: Option<String>,
    /// Set while a snapshot is being taken.
    busy: AtomicBool,
}

impl SnapshotDir {
    /// Opens `path` (creating it if missing) and takes its lock, keeping the
    /// default number of snapshots.
    ///
    /// The store itself applies no image limits: verification streams and
    /// allocates nothing, so an oversized snapshot is still found by
    /// [`Self::load`], which refuses it from its header before reading its
    /// records (a logged, counted fallback instead of a silent skip).
    ///
    /// The error is the reason, for a configuration error message.
    pub(crate) fn open(path: PathBuf) -> Result<Self, String> {
        if path.as_os_str().is_empty() {
            return Err("must be a nonempty directory path".into());
        }
        Self::open_graph(path.clone(), crate::api::DEFAULT_GRAPH_ID, None).map_err(|error| {
            match error {
                StoreError::Locked => format!(
                    "{} is locked by another process or server: two servers never share \
                     one snapshot directory",
                    path.display()
                ),
                other => format!("cannot open {}: {other}", path.display()),
            }
        })
    }

    /// [`Self::open`] for the snapshots of graph `graph_id` of tenant
    /// `tenant_id`: its images carry that identity, and only images of that
    /// identity are restored.
    ///
    /// # Errors
    ///
    /// The store's: [`StoreError::Locked`] while another owner (a snapshot
    /// being published, a restore) holds the directory.
    pub(crate) fn open_graph(
        path: PathBuf,
        graph_id: &str,
        tenant_id: Option<&str>,
    ) -> Result<Self, StoreError> {
        let store = LocalStore::open(&path, LocalStoreOptions::default())?;
        Ok(Self {
            path,
            store,
            graph_id: graph_id.to_owned(),
            tenant_id: tenant_id.map(str::to_owned),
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
                graph_id: self.graph_id.clone(),
                store_key: self.graph_id.as_bytes().to_vec(),
                tenant_id: self.tenant_id.clone(),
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

impl SnapshotDir {
    /// The bytes of snapshot `id`, in the image format: read, verified and
    /// encoded again (the encoding is a pure function of the image). The
    /// image is held in memory once. Blocking.
    ///
    /// # Errors
    ///
    /// The store's: [`StoreError::NotFound`] once retention removed it, or
    /// a corrupt or unreadable file.
    pub(crate) fn encoded(&self, id: knotrel_storage::SnapshotId) -> Result<Vec<u8>, StoreError> {
        let mut sink = knotrel_storage::ImageCollector::new();
        self.store.restore(id, &mut sink)?;
        let image = sink.into_image()?;
        let mut bytes = Vec::new();
        knotrel_storage::encode(&mut image.source(), &mut bytes)?;
        Ok(bytes)
    }
}

/// Prefixes an error with its context: `context: error`. The context is
/// built where the error can occur, so failure paths share this one body.
pub(crate) fn because<E: std::fmt::Display>(context: &str) -> impl FnOnce(E) -> String + '_ {
    move |error| format!("{context}: {error}")
}

/// A graph built from a snapshot, ready to be published.
#[derive(Debug)]
pub(crate) struct RestoredGraph {
    pub(crate) graph: ServiceGraph,
    pub(crate) progress: knotrel_storage::SourceProgress,
    pub(crate) snapshot: RestoredSnapshot,
}

/// The snapshot the current generation was restored from, as `GET /v1/stats`
/// reports it (`restored_snapshot`).
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize)]
pub(crate) struct RestoredSnapshot {
    /// The snapshot's ID, a decimal string.
    pub(crate) snapshot_id: String,
    /// Generation of the process that took it (information only).
    pub(crate) generation: u64,
    /// Applied delivery sequence when it was taken (information only).
    pub(crate) delivery_sequence: u64,
}

/// How the graph is configured now, for the compatibility check.
#[derive(Debug, Clone, Copy)]
pub(crate) struct GraphSettings {
    pub(crate) engine: knotrel_core::EngineConfig,
    pub(crate) limits: knotrel_core::GraphLimits,
    pub(crate) lifecycle: bool,
    pub(crate) inspection: bool,
}

impl SnapshotDir {
    /// Reads the newest valid snapshot and builds it into a graph for
    /// `settings`, off-lock. Blocking: call it on a blocking thread.
    ///
    /// Corrupt newer snapshots are skipped by the store. The engine may
    /// differ from the one that took the snapshot: the image is
    /// engine-neutral. Files are never deleted here.
    /// `Ok(None)` when the directory holds no valid snapshot; `Err` with the
    /// reason, for the log, when the snapshot cannot be used (corrupt,
    /// unsupported version, incompatible, read error): the caller falls
    /// back to a rebuild by the feeder.
    pub(crate) fn load(&self, settings: GraphSettings) -> Result<Option<RestoredGraph>, String> {
        let Some(info) = self
            .store
            .latest()
            .map_err(because("cannot list snapshots"))?
        else {
            return Ok(None);
        };
        let context = format!("snapshot {}", info.id);
        // Refuse oversized snapshots from the header, before allocating.
        let over =
            |count: u64, limit: Option<usize>| limit.is_some_and(|limit| count > limit as u64);
        if over(info.header.node_count, settings.limits.max_nodes)
            || over(info.header.edge_count, settings.limits.max_edges)
        {
            return Err(format!(
                "{context} is incompatible: {} nodes and {} edges exceed the configured limits",
                info.header.node_count, info.header.edge_count
            ));
        }
        let mut sink = knotrel_storage::ImageCollector::new();
        let image = self
            .store
            .restore(info.id, &mut sink)
            .and_then(|_| sink.into_image())
            .map_err(because(&context))?;
        check_compatible(&image, settings, &self.graph_id, self.tenant_id.as_deref())
            .map_err(because(&format!("{context} is incompatible")))?;
        let graph = build_graph(&image, settings).map_err(because(&context))?;
        let progress = image.header().progress.clone();
        Ok(Some(RestoredGraph {
            graph,
            snapshot: RestoredSnapshot {
                snapshot_id: info.id.to_string(),
                generation: progress.generation,
                delivery_sequence: progress.delivery_sequence,
            },
            progress,
        }))
    }
}

/// Checks that an image can become graph `graph_id` of `tenant_id` under
/// `settings`.
fn check_compatible(
    image: &LogicalImage,
    settings: GraphSettings,
    graph_id: &str,
    tenant_id: Option<&str>,
) -> Result<(), String> {
    let header = image.header();
    let identity = &header.identity;
    if identity.graph_id != graph_id || identity.tenant_id.as_deref() != tenant_id {
        return Err(format!(
            "it belongs to graph {:?} of tenant {:?}, not graph {graph_id:?} of tenant {tenant_id:?}",
            identity.graph_id, identity.tenant_id
        ));
    }
    let config = &header.config;
    if config.authority != AUTHORITY || config.persistence != PERSISTENCE {
        return Err(format!(
            "authority {:?} and persistence {:?} are not external and snapshot",
            config.authority, config.persistence
        ));
    }
    let progress = &header.progress;
    if progress.generation == 0
        || progress.source_id.is_none()
        || progress.source_epoch.is_none()
        || progress.source_position.is_none()
    {
        return Err("it has no source position to resume from".into());
    }
    let flagged = image.nodes().iter().any(|node| !node.active)
        || image.edges().iter().any(|edge| !edge.enabled);
    if flagged && !settings.lifecycle {
        return Err(
            "it has inactive nodes or disabled edges and KNOTREL_TOPOLOGY_LIFECYCLE is off".into(),
        );
    }
    Ok(())
}

/// Builds the service graph of a compatible image, off-lock.
pub(crate) fn build_graph(
    image: &LogicalImage,
    settings: GraphSettings,
) -> Result<ServiceGraph, String> {
    let order = settings
        .inspection
        .then(|| image.nodes().iter().map(|node| node.id).collect());
    let topology = if settings.lifecycle {
        let nodes: Vec<knotrel_core::NodeSpec> = image
            .nodes()
            .iter()
            .map(|node| knotrel_core::NodeSpec {
                node: node.id,
                active: node.active,
            })
            .collect();
        let edges: Vec<knotrel_core::EdgeSpec> = image
            .edges()
            .iter()
            .map(|edge| knotrel_core::EdgeSpec {
                source: edge.low,
                target: edge.high,
                enabled: edge.enabled,
            })
            .collect();
        Topology::Lifecycle(
            knotrel_core::LifecycleGraph::try_from_topology(
                settings.engine,
                settings.limits,
                &nodes,
                &edges,
            )
            .map_err(because("the engine refused it"))?,
        )
    } else {
        let nodes: Vec<u64> = image.nodes().iter().map(|node| node.id).collect();
        let edges: Vec<(u64, u64)> = image
            .edges()
            .iter()
            .map(|edge| (edge.low, edge.high))
            .collect();
        Topology::Plain(
            knotrel_core::ConnectivityGraph::try_from_edges(
                settings.engine,
                settings.limits,
                &nodes,
                &edges,
            )
            .map_err(because("the engine refused it"))?,
        )
    };
    Ok(ServiceGraph::from_parts(topology, order))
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
        let dir = Arc::new(SnapshotDir::open(path.clone()).unwrap());
        assert_eq!(dir.path(), path);
        let error = SnapshotDir::open(path.clone()).unwrap_err();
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
        let error = SnapshotDir::open(PathBuf::new()).unwrap_err();
        assert!(error.contains("nonempty"), "{error}");
        let file = temp_dir("file");
        std::fs::write(&file, b"not a directory").unwrap();
        let error = SnapshotDir::open(file.clone()).unwrap_err();
        assert!(error.starts_with("cannot open"), "{error}");
        std::fs::remove_file(&file).unwrap();
    }

    #[test]
    fn capture_and_publish_record_flags_and_progress() {
        let path = temp_dir("publish");
        let dir = SnapshotDir::open(path.clone()).unwrap();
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

    fn image(
        identity: GraphIdentity,
        config: GraphConfig,
        progress: knotrel_storage::SourceProgress,
    ) -> LogicalImage {
        LogicalImage::new(
            identity,
            config,
            progress,
            [NodeRecord {
                id: 1,
                active: true,
            }],
            [],
        )
        .unwrap()
    }

    fn compatible_parts() -> (GraphIdentity, GraphConfig, knotrel_storage::SourceProgress) {
        (
            GraphIdentity {
                graph_id: "default".into(),
                ..GraphIdentity::default()
            },
            GraphConfig {
                engine: "hdt".into(),
                authority: AUTHORITY.into(),
                persistence: PERSISTENCE.into(),
                ..GraphConfig::default()
            },
            knotrel_storage::SourceProgress {
                generation: 2,
                revision: "3".into(),
                source_id: Some("pg".into()),
                source_epoch: Some("e".into()),
                source_position: Some("p".into()),
                delivery_sequence: 4,
            },
        )
    }

    const SETTINGS: GraphSettings = GraphSettings {
        engine: EngineConfig::CompactBfs,
        limits: GraphLimits {
            max_nodes: None,
            max_edges: None,
        },
        lifecycle: false,
        inspection: false,
    };

    #[test]
    fn only_a_snapshot_of_this_external_graph_at_a_position_is_compatible() {
        let (identity, config, progress) = compatible_parts();
        assert_eq!(
            check_compatible(
                &image(identity.clone(), config.clone(), progress.clone()),
                SETTINGS,
                "default",
                None
            ),
            Ok(())
        );
        let refused = |identity, config, progress| {
            check_compatible(
                &image(identity, config, progress),
                SETTINGS,
                "default",
                None,
            )
            .unwrap_err()
        };
        let other_graph = GraphIdentity {
            graph_id: "g_other".into(),
            ..identity.clone()
        };
        assert!(
            refused(other_graph, config.clone(), progress.clone())
                .contains("not graph \"default\"")
        );
        let created = GraphIdentity {
            graph_id: "g_other".into(),
            tenant_id: Some("acme".into()),
            ..identity.clone()
        };
        assert_eq!(
            check_compatible(
                &image(created, config.clone(), progress.clone()),
                SETTINGS,
                "g_other",
                Some("acme")
            ),
            Ok(())
        );
        let tenant = GraphIdentity {
            tenant_id: Some("acme".into()),
            ..identity.clone()
        };
        assert!(refused(tenant, config.clone(), progress.clone()).contains("tenant"));
        let direct = GraphConfig {
            authority: "direct".into(),
            ..config.clone()
        };
        assert!(refused(identity.clone(), direct, progress.clone()).contains("authority"));
        let volatile = GraphConfig {
            persistence: "none".into(),
            ..config.clone()
        };
        assert!(refused(identity.clone(), volatile, progress.clone()).contains("persistence"));
        let unpositioned = knotrel_storage::SourceProgress {
            source_position: None,
            ..progress.clone()
        };
        assert!(
            refused(identity.clone(), config.clone(), unpositioned).contains("no source position")
        );
        let first = knotrel_storage::SourceProgress {
            generation: 0,
            ..progress.clone()
        };
        assert!(refused(identity, config, first).contains("no source position"));
    }

    #[cfg(unix)]
    #[test]
    fn an_unreadable_directory_falls_back() {
        use std::os::unix::fs::PermissionsExt;
        let path = temp_dir("unreadable");
        let dir = SnapshotDir::open(path.clone()).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        let loaded = dir.load(SETTINGS);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        // A user that ignores permissions (root) lists the empty directory.
        assert!(
            loaded
                .as_ref()
                .is_err_and(|reason| reason.starts_with("cannot list snapshots"))
                || loaded.is_ok_and(|graph| graph.is_none())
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
