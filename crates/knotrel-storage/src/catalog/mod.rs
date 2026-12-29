//! The persistent catalog of graphs.
//!
//! **Experimental, planned for Knotrel 1.4.0.** Implements the storage side
//! of [ADR 0022](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0022-persistent-catalog-and-idempotent-creation.md)
//! and section 3 of the
//! [v1.4 durable storage integration specification](https://github.com/knotrel/knotrel/blob/main/docs/design/v1.4-durable-storage-integration.md).
//!
//! - A [`Catalog`] holds one [`CatalogGraph`] per persisted graph and the
//!   [`CreationEntry`]s of creation idempotency.
//! - A [`CatalogStore`] publishes the whole catalog atomically and durably on
//!   every change. Creation, record updates and deletion are durable once
//!   the catalog containing them has been published.
//! - Deletion takes two publications: first the graph is marked
//!   [`GraphLifecycle::Deleting`], then, once its files are removed, its entry
//!   is removed. A `deleting` graph is never loaded again.
//! - Creation idempotency is a catalog rule: a creation entry lasts
//!   [`CREATION_WINDOW_MS`] from its creation time, each tenant has at most
//!   [`MAX_CREATION_ENTRIES_PER_TENANT`] entries within their window, a full
//!   window refuses new keys before anything is written, and the oldest
//!   entry is never evicted early ([`Catalog::decide_creation`]).
//!
//! The catalog stores engine, authority, persistence and residency as tokens
//! that the runtime maps to its own types, as snapshots do.
//!
//! In cluster mode (new in 1.5.0, Experimental) a graph also carries the
//! [`OwnershipStamp`] its node recorded before claiming it, and a copy the
//! cluster gave to another node is kept [`GraphLifecycle::Quarantined`]
//! ([ADR 0026](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0026-ownership-epochs-and-fencing.md)
//! decisions 3 and 5). Both need catalog format version
//! [`CLUSTER_CATALOG_FORMAT_VERSION`]; a catalog without them is written in
//! version [`CATALOG_FORMAT_VERSION`], as in 1.4.
//!
//! [`LocalCatalogStore`] keeps the catalog in the data directory, in the
//! format of [`encode_catalog`]; [`MemoryCatalogStore`] is an in-memory
//! implementation with fault injection.

use std::collections::BTreeMap;
use std::fmt;
use std::io;

use crate::error::{CorruptKind, IoOp};
use crate::image::{MAX_METADATA_ENTRIES, MAX_METADATA_KEY_BYTES, MAX_TEXT_BYTES, check_token};
use crate::wal::MAX_REQUEST_DIGEST_BYTES;

pub(crate) mod local;
mod memory;

pub use local::{
    DEFAULT_MAX_CATALOG_GRAPHS, LocalCatalogOptions, LocalCatalogStore, MAX_CATALOG_BYTES,
    decode_catalog, encode_catalog,
};
pub use memory::MemoryCatalogStore;

/// The catalog format version written for a catalog without cluster data,
/// as by 1.4.
pub const CATALOG_FORMAT_VERSION: u16 = 1;
/// The catalog format version that records ownership stamps and quarantined
/// copies, written only in cluster mode (new in 1.5.0, Experimental).
pub const CLUSTER_CATALOG_FORMAT_VERSION: u16 = 2;
/// How long a creation entry lasts from its creation time: 24 hours, in
/// milliseconds (ADR 0022, decision 4).
pub const CREATION_WINDOW_MS: u64 = 24 * 60 * 60 * 1000;
/// Maximum number of creation entries of one tenant within their window
/// (ADR 0022, decision 4).
pub const MAX_CREATION_ENTRIES_PER_TENANT: usize = 256;
/// Maximum length in bytes of a creation idempotency key.
pub const MAX_CREATION_KEY_BYTES: usize = 256;

/// The lifecycle state of a catalogued graph.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub enum GraphLifecycle {
    /// The graph exists and is loaded at startup.
    #[default]
    Active,
    /// The graph's deletion is durable; its files may still exist. At startup
    /// the deletion is finished and the graph is never loaded.
    Deleting,
    /// The cluster gave the graph to another node, or recorded an epoch
    /// this copy does not know: the copy is kept for the operator, never
    /// loaded, served or adopted (ADR 0026 decision 5, ADR 0031). Only a
    /// deletion leaves this state. Cluster mode only (new in 1.5.0,
    /// Experimental; catalog format version 2).
    Quarantined,
}

/// The claim a node recorded before claiming a graph in cluster mode
/// (ADR 0026 decision 3): its node identifier and the ownership epoch it
/// was about to claim. New in 1.5.0, Experimental; catalog format version 2.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct OwnershipStamp {
    /// The cluster node identifier, 1 to [`MAX_TEXT_BYTES`] bytes.
    pub node: String,
    /// The epoch, at least 1.
    pub epoch: u64,
}

impl OwnershipStamp {
    /// Checks the node identifier's length and that the epoch is at least 1.
    ///
    /// # Errors
    ///
    /// [`CatalogError::Invalid`] naming the field.
    pub fn validate(&self) -> Result<(), CatalogError> {
        check_id("ownership node", &self.node)?;
        if self.epoch == 0 {
            return Err(invalid("ownership epoch"));
        }
        Ok(())
    }
}

/// The record of one persisted graph.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct CatalogGraph {
    /// The `GraphId`: 1 to [`MAX_TEXT_BYTES`] bytes. `GraphId`s are never
    /// reused; the default graph is `default`.
    pub graph_id: String,
    /// The owning tenant: `None` for the runtime's local default tenant, or a
    /// named tenant, 1 to [`MAX_TEXT_BYTES`] bytes.
    pub tenant_id: Option<String>,
    /// Creation time, in milliseconds since the Unix epoch.
    pub created_at_ms: u64,
    /// Record revision, incremented by the runtime on every record update.
    pub revision: u64,
    /// Engine token (for example `compact-bfs`).
    pub engine: String,
    /// Authority token (`knotrel`, `external`).
    pub authority: String,
    /// Persistence token (`wal`, `snapshot`, `none`).
    pub persistence: String,
    /// Residency token (ADR 0020).
    pub residency: String,
    /// Optional name, at most [`MAX_TEXT_BYTES`] bytes.
    pub name: Option<String>,
    /// Optional description, at most [`MAX_TEXT_BYTES`] bytes.
    pub description: Option<String>,
    /// Optional environment, at most [`MAX_TEXT_BYTES`] bytes.
    pub environment: Option<String>,
    /// Metadata: at most [`MAX_METADATA_ENTRIES`] entries, keys of 1 to
    /// [`MAX_METADATA_KEY_BYTES`] bytes, values of at most [`MAX_TEXT_BYTES`]
    /// bytes.
    pub metadata: BTreeMap<String, String>,
    /// Lifecycle state.
    pub lifecycle: GraphLifecycle,
    /// The newest claim recorded by the node that keeps this copy, in
    /// cluster mode (new in 1.5.0, Experimental); `None` otherwise.
    pub ownership: Option<OwnershipStamp>,
}

impl CatalogGraph {
    /// Whether the graph needs catalog format version
    /// [`CLUSTER_CATALOG_FORMAT_VERSION`]: it has an ownership stamp or is
    /// quarantined.
    #[must_use]
    pub fn needs_cluster_format(&self) -> bool {
        self.ownership.is_some() || self.lifecycle == GraphLifecycle::Quarantined
    }

    /// Checks every field against its bound and syntax.
    ///
    /// # Errors
    ///
    /// [`CatalogError::Invalid`] naming the first field that breaks a rule.
    pub fn validate(&self) -> Result<(), CatalogError> {
        check_id("graph_id", &self.graph_id)?;
        if let Some(tenant) = &self.tenant_id {
            check_id("tenant_id", tenant)?;
        }
        for (field, value) in [
            ("engine", &self.engine),
            ("authority", &self.authority),
            ("persistence", &self.persistence),
            ("residency", &self.residency),
        ] {
            check_token(field, value).map_err(|_| invalid(field))?;
        }
        for (field, value) in [
            ("name", &self.name),
            ("description", &self.description),
            ("environment", &self.environment),
        ] {
            if value
                .as_ref()
                .is_some_and(|text| text.len() > MAX_TEXT_BYTES)
            {
                return Err(invalid(field));
            }
        }
        if self.metadata.len() > MAX_METADATA_ENTRIES
            || self.metadata.iter().any(|(key, value)| {
                key.is_empty() || key.len() > MAX_METADATA_KEY_BYTES || value.len() > MAX_TEXT_BYTES
            })
        {
            return Err(invalid("metadata"));
        }
        if let Some(stamp) = &self.ownership {
            stamp.validate()?;
        }
        Ok(())
    }
}

/// One creation idempotency entry (ADR 0022, decision 4).
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct CreationEntry {
    /// The tenant that created the graph, as [`CatalogGraph::tenant_id`].
    pub tenant_id: Option<String>,
    /// The idempotency key, 1 to [`MAX_CREATION_KEY_BYTES`] bytes.
    pub key: String,
    /// The digest of the creation request, 1 to
    /// [`MAX_REQUEST_DIGEST_BYTES`] bytes.
    pub request_digest: Vec<u8>,
    /// The graph created.
    pub graph_id: String,
    /// Creation time, in milliseconds since the Unix epoch, by the wall clock
    /// of the server that created it.
    pub created_at_ms: u64,
}

impl CreationEntry {
    /// Whether the entry is still within its window at `now_ms`. An entry
    /// whose creation time is in the future (the clock went back) is within
    /// its window; a clock jump forward can end the window early.
    #[must_use]
    pub fn is_live(&self, now_ms: u64) -> bool {
        now_ms < self.created_at_ms.saturating_add(CREATION_WINDOW_MS)
    }

    /// Checks every field against its bound.
    ///
    /// # Errors
    ///
    /// [`CatalogError::Invalid`] naming the first field that breaks a rule.
    pub fn validate(&self) -> Result<(), CatalogError> {
        if let Some(tenant) = &self.tenant_id {
            check_id("tenant_id", tenant)?;
        }
        if self.key.is_empty() || self.key.len() > MAX_CREATION_KEY_BYTES {
            return Err(invalid("key"));
        }
        if self.request_digest.is_empty() || self.request_digest.len() > MAX_REQUEST_DIGEST_BYTES {
            return Err(invalid("request_digest"));
        }
        check_id("graph_id", &self.graph_id)
    }
}

/// The answer of [`Catalog::decide_creation`] for a creation request with an
/// idempotency key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CreationDecision {
    /// The key is new and the tenant's window has room: create the graph,
    /// and publish its record and its creation entry together.
    New,
    /// The same key and the same request, and the graph exists: return the
    /// original outcome with this `GraphId`, and create nothing.
    Replay {
        /// The graph created by the first request.
        graph_id: String,
    },
    /// The same key and the same request, but the graph was deleted (or is
    /// being deleted): answer that the graph was not found, and create
    /// nothing.
    Deleted {
        /// The graph created by the first request.
        graph_id: String,
    },
    /// The same key with a different request: refuse it as reused, and
    /// create nothing.
    Reused {
        /// The graph created by the first request.
        graph_id: String,
    },
    /// The key is new but the tenant already has
    /// [`MAX_CREATION_ENTRIES_PER_TENANT`] entries within their window:
    /// refuse it before writing anything.
    WindowFull,
}

/// The catalog: every persisted graph and the creation entries.
///
/// The catalog keeps its own invariants: graph IDs are unique, every graph
/// and entry is valid, and keys are unique per tenant among live entries.
/// Graphs are kept in `GraphId` order and entries in insertion order, so one
/// catalog always encodes to the same bytes.
///
/// ```
/// use knotrel_storage::catalog::{Catalog, CatalogGraph, CreationDecision, CreationEntry};
/// let mut catalog = Catalog::new();
/// let graph = CatalogGraph {
///     graph_id: "g_1".into(),
///     tenant_id: Some("acme".into()),
///     engine: "compact-bfs".into(),
///     authority: "knotrel".into(),
///     persistence: "wal".into(),
///     residency: "resident".into(),
///     ..CatalogGraph::default()
/// };
/// let entry = CreationEntry {
///     tenant_id: Some("acme".into()),
///     key: "create-1".into(),
///     request_digest: vec![7; 32],
///     graph_id: "g_1".into(),
///     created_at_ms: 1_000,
/// };
/// let now = 1_000;
/// assert_eq!(catalog.decide_creation(Some("acme"), "create-1", &[7; 32], now), CreationDecision::New);
/// catalog.create_graph(graph, Some(entry), now)?;
/// // A retry after a crash that lost the response returns the same graph.
/// assert_eq!(
///     catalog.decide_creation(Some("acme"), "create-1", &[7; 32], now),
///     CreationDecision::Replay { graph_id: "g_1".into() }
/// );
/// # Ok::<(), knotrel_storage::catalog::CatalogError>(())
/// ```
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Catalog {
    graphs: BTreeMap<String, CatalogGraph>,
    creations: Vec<CreationEntry>,
    etcd_cluster: Option<u64>,
}

impl Catalog {
    /// An empty catalog.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Builds a catalog from its parts, checking every invariant. Used by
    /// decoders.
    ///
    /// # Errors
    ///
    /// [`CatalogError::Invalid`] if a graph or entry is invalid,
    /// [`CatalogError::DuplicateGraph`] if two graphs share an ID, or
    /// [`CatalogError::Invalid`] if two entries of one tenant share a key.
    pub fn from_parts(
        graphs: impl IntoIterator<Item = CatalogGraph>,
        creations: impl IntoIterator<Item = CreationEntry>,
    ) -> Result<Self, CatalogError> {
        let mut catalog = Self::new();
        for graph in graphs {
            graph.validate()?;
            if catalog.graphs.contains_key(&graph.graph_id) {
                return Err(CatalogError::DuplicateGraph(graph.graph_id));
            }
            catalog.graphs.insert(graph.graph_id.clone(), graph);
        }
        for entry in creations {
            entry.validate()?;
            if catalog
                .find_creation(entry.tenant_id.as_deref(), &entry.key)
                .is_some()
            {
                return Err(invalid("duplicate creation key"));
            }
            catalog.creations.push(entry);
        }
        Ok(catalog)
    }

    /// The graphs, in `GraphId` order.
    pub fn graphs(&self) -> impl Iterator<Item = &CatalogGraph> {
        self.graphs.values()
    }

    /// The number of graphs, `deleting` ones included.
    #[must_use]
    pub fn len(&self) -> usize {
        self.graphs.len()
    }

    /// Whether the catalog has no graph.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.graphs.is_empty()
    }

    /// The graph `graph_id`, if catalogued.
    #[must_use]
    pub fn graph(&self, graph_id: &str) -> Option<&CatalogGraph> {
        self.graphs.get(graph_id)
    }

    /// The creation entries, in insertion order.
    #[must_use]
    pub fn creations(&self) -> &[CreationEntry] {
        &self.creations
    }

    /// The oldest catalog format version that can hold this catalog:
    /// [`CLUSTER_CATALOG_FORMAT_VERSION`] if a graph has an ownership stamp
    /// or is quarantined, else [`CATALOG_FORMAT_VERSION`].
    #[must_use]
    pub fn required_version(&self) -> u16 {
        if self.etcd_cluster.is_some()
            || self.graphs.values().any(CatalogGraph::needs_cluster_format)
        {
            CLUSTER_CATALOG_FORMAT_VERSION
        } else {
            CATALOG_FORMAT_VERSION
        }
    }

    /// The ID of the etcd cluster this data directory belongs to (cluster
    /// mode, new in 1.5.0, Experimental): recorded at the node's first
    /// join, and compared at every later one, so the ownership stamps are
    /// never read against another cluster's catalog. Only catalog format
    /// version 2 holds it.
    #[must_use]
    pub fn etcd_cluster_id(&self) -> Option<u64> {
        self.etcd_cluster
    }

    /// Records the etcd cluster ID ([`Self::etcd_cluster_id`]).
    ///
    /// # Errors
    ///
    /// [`CatalogError::Invalid`] if `id` is 0, which no etcd cluster has.
    pub fn set_etcd_cluster_id(&mut self, id: u64) -> Result<(), CatalogError> {
        if id == 0 {
            return Err(invalid("etcd cluster ID"));
        }
        self.etcd_cluster = Some(id);
        Ok(())
    }

    fn find_creation(&self, tenant_id: Option<&str>, key: &str) -> Option<&CreationEntry> {
        self.creations
            .iter()
            .find(|entry| entry.tenant_id.as_deref() == tenant_id && entry.key == key)
    }

    /// Decides a creation request of `tenant_id` with idempotency `key` and
    /// `request_digest` at wall-clock time `now_ms` (ADR 0022, decision 4).
    /// Entries outside their window are treated as absent. `O(entries)`.
    #[must_use]
    pub fn decide_creation(
        &self,
        tenant_id: Option<&str>,
        key: &str,
        request_digest: &[u8],
        now_ms: u64,
    ) -> CreationDecision {
        if let Some(entry) = self
            .find_creation(tenant_id, key)
            .filter(|entry| entry.is_live(now_ms))
        {
            let graph_id = entry.graph_id.clone();
            if entry.request_digest != request_digest {
                return CreationDecision::Reused { graph_id };
            }
            return match self.graphs.get(&graph_id) {
                Some(graph) if graph.lifecycle == GraphLifecycle::Active => {
                    CreationDecision::Replay { graph_id }
                }
                _ => CreationDecision::Deleted { graph_id },
            };
        }
        let live = self
            .creations
            .iter()
            .filter(|entry| entry.tenant_id.as_deref() == tenant_id && entry.is_live(now_ms))
            .count();
        if live >= MAX_CREATION_ENTRIES_PER_TENANT {
            CreationDecision::WindowFull
        } else {
            CreationDecision::New
        }
    }

    /// Removes every creation entry outside its window at `now_ms` and
    /// returns how many were removed.
    pub fn expire_creations(&mut self, now_ms: u64) -> usize {
        let before = self.creations.len();
        self.creations.retain(|entry| entry.is_live(now_ms));
        before - self.creations.len()
    }

    /// Adds a new graph and, if the request had an idempotency key, its
    /// creation entry, after removing the expired entries. Both go into the
    /// next publication together (ADR 0022, decision 4).
    ///
    /// # Errors
    ///
    /// Nothing changes on error:
    /// - [`CatalogError::Invalid`] if the graph or entry is invalid, or the
    ///   entry names another graph or tenant;
    /// - [`CatalogError::DuplicateGraph`] if the `GraphId` is catalogued;
    /// - [`CatalogError::CreationRefused`] if
    ///   [`decide_creation`](Self::decide_creation) does not answer
    ///   [`CreationDecision::New`] for the entry.
    pub fn create_graph(
        &mut self,
        graph: CatalogGraph,
        creation: Option<CreationEntry>,
        now_ms: u64,
    ) -> Result<(), CatalogError> {
        graph.validate()?;
        if self.graphs.contains_key(&graph.graph_id) {
            return Err(CatalogError::DuplicateGraph(graph.graph_id));
        }
        if let Some(entry) = &creation {
            entry.validate()?;
            if entry.graph_id != graph.graph_id || entry.tenant_id != graph.tenant_id {
                return Err(invalid("creation entry does not match the graph"));
            }
            let decision = self.decide_creation(
                entry.tenant_id.as_deref(),
                &entry.key,
                &entry.request_digest,
                now_ms,
            );
            if decision != CreationDecision::New {
                return Err(CatalogError::CreationRefused(decision));
            }
        }
        self.expire_creations(now_ms);
        self.graphs.insert(graph.graph_id.clone(), graph);
        if let Some(entry) = creation {
            self.creations.push(entry);
        }
        Ok(())
    }

    /// Replaces the record of an active graph (a record update).
    ///
    /// # Errors
    ///
    /// [`CatalogError::Invalid`]; [`CatalogError::UnknownGraph`] if it is not
    /// catalogued; [`CatalogError::GraphDeleting`] if it is being deleted or
    /// `graph` itself is marked `deleting` (use
    /// [`mark_deleting`](Self::mark_deleting));
    /// [`CatalogError::GraphQuarantined`] if it or `graph` is quarantined (use
    /// [`quarantine`](Self::quarantine)).
    pub fn update_graph(&mut self, graph: CatalogGraph) -> Result<(), CatalogError> {
        graph.validate()?;
        let Some(current) = self.graphs.get_mut(&graph.graph_id) else {
            return Err(CatalogError::UnknownGraph(graph.graph_id));
        };
        for lifecycle in [current.lifecycle, graph.lifecycle] {
            match lifecycle {
                GraphLifecycle::Active => {}
                GraphLifecycle::Deleting => {
                    return Err(CatalogError::GraphDeleting(graph.graph_id));
                }
                GraphLifecycle::Quarantined => {
                    return Err(CatalogError::GraphQuarantined(graph.graph_id));
                }
            }
        }
        *current = graph;
        Ok(())
    }

    /// Records `stamp` as the newest claim of the active graph `graph_id`
    /// (cluster mode, ADR 0026 decision 3).
    ///
    /// # Errors
    ///
    /// [`CatalogError::Invalid`] if the stamp is invalid; as
    /// [`update_graph`](Self::update_graph) otherwise.
    pub fn set_ownership(
        &mut self,
        graph_id: &str,
        stamp: OwnershipStamp,
    ) -> Result<(), CatalogError> {
        let mut graph = self
            .graphs
            .get(graph_id)
            .ok_or_else(|| CatalogError::UnknownGraph(graph_id.to_owned()))?
            .clone();
        graph.ownership = Some(stamp);
        self.update_graph(graph)
    }

    /// Quarantines the graph `graph_id` (cluster mode, ADR 0026 decision 5):
    /// from then on it is never loaded again. Quarantining a graph already
    /// quarantined changes nothing.
    ///
    /// # Errors
    ///
    /// [`CatalogError::UnknownGraph`] if it is not catalogued;
    /// [`CatalogError::GraphDeleting`] if it is being deleted.
    pub fn quarantine(&mut self, graph_id: &str) -> Result<(), CatalogError> {
        let graph = self
            .graphs
            .get_mut(graph_id)
            .ok_or_else(|| CatalogError::UnknownGraph(graph_id.to_owned()))?;
        if graph.lifecycle == GraphLifecycle::Deleting {
            return Err(CatalogError::GraphDeleting(graph_id.to_owned()));
        }
        graph.lifecycle = GraphLifecycle::Quarantined;
        Ok(())
    }

    /// Marks a graph `deleting`: the first step of a deletion, quarantined
    /// graphs included. Marking a graph already `deleting` changes nothing.
    ///
    /// # Errors
    ///
    /// [`CatalogError::UnknownGraph`] if it is not catalogued.
    pub fn mark_deleting(&mut self, graph_id: &str) -> Result<(), CatalogError> {
        let graph = self
            .graphs
            .get_mut(graph_id)
            .ok_or_else(|| CatalogError::UnknownGraph(graph_id.to_owned()))?;
        graph.lifecycle = GraphLifecycle::Deleting;
        Ok(())
    }

    /// Removes a `deleting` graph's entry once its files are removed: the
    /// last step of a deletion. Its creation entry, if any, stays until it
    /// expires.
    ///
    /// # Errors
    ///
    /// [`CatalogError::UnknownGraph`] if it is not catalogued;
    /// [`CatalogError::Invalid`] if it is not marked `deleting`.
    pub fn remove_graph(&mut self, graph_id: &str) -> Result<CatalogGraph, CatalogError> {
        let Some(graph) = self.graphs.remove(graph_id) else {
            return Err(CatalogError::UnknownGraph(graph_id.to_owned()));
        };
        if graph.lifecycle != GraphLifecycle::Deleting {
            self.graphs.insert(graph.graph_id.clone(), graph);
            return Err(invalid("only a deleting graph can be removed"));
        }
        Ok(graph)
    }
}

/// A place that keeps the catalog (integration specification, section 3).
///
/// Implementations publish the whole catalog atomically and durably (as a
/// checkpoint: temporary file, sync, rename, directory sync), so a reader
/// finds either the complete new catalog or the previous one, and a failed
/// publication leaves the previous one in place.
pub trait CatalogStore: Send + Sync + fmt::Debug {
    /// The catalog published last, or an empty catalog if none was ever
    /// published.
    ///
    /// # Errors
    ///
    /// [`CatalogError::Corrupt`], [`CatalogError::UnsupportedVersion`],
    /// [`CatalogError::LimitExceeded`] or [`CatalogError::Io`]: the server
    /// must then refuse to start rather than run without its catalog.
    fn load(&self) -> Result<Catalog, CatalogError>;

    /// Publishes `catalog` atomically and durably, replacing the previous
    /// one. The change it contains is durable once this returns.
    ///
    /// # Errors
    ///
    /// [`CatalogError::Io`] or [`CatalogError::LimitExceeded`]; the previous
    /// catalog stays published.
    fn publish(&self, catalog: &Catalog) -> Result<(), CatalogError>;
}

/// Error of the catalog or a [`CatalogStore`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogError {
    /// Another owner holds the data directory's lock.
    Locked,
    /// A file-system operation failed.
    Io {
        /// The operation.
        op: IoOp,
        /// The I/O error kind.
        kind: io::ErrorKind,
    },
    /// The stored catalog is invalid.
    Corrupt(CorruptKind),
    /// The catalog was written with a format version this build cannot read.
    UnsupportedVersion {
        /// The version found.
        found: u16,
    },
    /// The catalog has more graphs than the configured limit.
    LimitExceeded {
        /// The limit.
        limit: u64,
        /// The number of graphs found.
        found: u64,
    },
    /// A graph or creation entry breaks a rule; names the field or rule.
    Invalid(String),
    /// The `GraphId` is already catalogued.
    DuplicateGraph(String),
    /// The graph is not catalogued.
    UnknownGraph(String),
    /// The graph is being deleted.
    GraphDeleting(String),
    /// The graph's copy is quarantined (cluster mode, new in 1.5.0).
    GraphQuarantined(String),
    /// A creation with an idempotency key was refused; carries the decision.
    CreationRefused(CreationDecision),
    /// The data directory holds an interrupted storage format upgrade, which
    /// [`crate::upgrade::prepare_data_dir`] must finish before the catalog
    /// is opened (new in 1.5.0).
    UpgradeUnfinished,
    /// The data directory gave its inventory for a rebuild of the cluster's
    /// catalog and waits for `knotrel-server cluster repin`
    /// ([`LocalCatalogStore::open_for_rebuild`]; new in 1.9.0).
    AwaitingRepin,
}

impl fmt::Display for CatalogError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Locked => f.write_str("catalog is locked by another owner"),
            Self::Io { op, kind } => write!(f, "catalog {op} failed: {kind}"),
            Self::Corrupt(kind) => write!(f, "corrupt catalog: {kind}"),
            Self::UnsupportedVersion { found } => write!(
                f,
                "unsupported catalog format version {found}; this release reads {}",
                crate::formats::Format::Catalog.describe_readable()
            ),
            Self::LimitExceeded { limit, found } => {
                write!(f, "catalog has {found} graphs, limit is {limit}")
            }
            Self::Invalid(reason) => write!(f, "invalid catalog entry: {reason}"),
            Self::DuplicateGraph(id) => write!(f, "graph {id:?} is already catalogued"),
            Self::UnknownGraph(id) => write!(f, "graph {id:?} is not catalogued"),
            Self::GraphDeleting(id) => write!(f, "graph {id:?} is being deleted"),
            Self::GraphQuarantined(id) => write!(f, "graph {id:?} is quarantined"),
            Self::CreationRefused(decision) => write!(f, "creation refused: {decision:?}"),
            Self::UpgradeUnfinished => f.write_str(
                "an interrupted storage format upgrade of the data directory is unfinished; \
                 the release that started it finishes it at startup",
            ),
            Self::AwaitingRepin => f.write_str(
                "the data directory gave its inventory for a rebuild of the cluster's catalog: \
                 run `knotrel-server cluster repin` once the catalog is rebuilt, or \
                 `knotrel-server cluster inventory --cancel` to give the rebuild up",
            ),
        }
    }
}

impl std::error::Error for CatalogError {}

fn invalid(what: &str) -> CatalogError {
    CatalogError::Invalid(what.to_owned())
}

/// Checks an identifier: 1 to [`MAX_TEXT_BYTES`] bytes.
fn check_id(field: &str, value: &str) -> Result<(), CatalogError> {
    if value.is_empty() || value.len() > MAX_TEXT_BYTES {
        Err(invalid(field))
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests;
