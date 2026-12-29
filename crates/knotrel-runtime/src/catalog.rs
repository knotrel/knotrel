//! The persistent catalog of graphs in the runtime (ADR 0022).
//!
//! **Experimental, new in 1.4.0.** A [`GraphCatalog`] owns the data
//! directory (`KNOTREL_DATA_DIR`): it holds its lock, keeps the
//! [`Catalog`] of `knotrel-storage` in memory, and publishes it whole and
//! atomically on every change. It implements the durability points of
//! [ADR 0022](https://github.com/knotrel/knotrel/blob/main/docs/architecture/0022-persistent-catalog-and-idempotent-creation.md)
//! decision 2 and the startup rules of section 3 of the
//! [integration specification](https://github.com/knotrel/knotrel/blob/main/docs/design/v1.4-durable-storage-integration.md):
//!
//! - **Opening** ([`GraphCatalog::open`]) takes the lock, loads the catalog,
//!   finishes every deletion whose `deleting` mark was published (files
//!   first, then the entry), removes graph directories that have no catalog
//!   entry, and returns every active graph as a [`CataloguedGraph`]: its
//!   [`GraphId`], tenant, [`GraphKind`], [`Residency`], [`GraphRecord`] and
//!   [`GraphDirs`]. The embedder then registers each one with
//!   [`Runtime::register_catalogued`](crate::Runtime::register_catalogued)
//!   (or [`Runtime::register_unloaded`](crate::Runtime::register_unloaded))
//!   and builds its state from its directories: replaying the log of a
//!   `knotrel/wal` graph, restoring the newest snapshot of an
//!   `external/snapshot` graph, or starting an `external/none` graph
//!   uninitialized.
//! - **Every change** goes through a [`CatalogTxn`], which serializes
//!   creation, record updates and deletion, so a creation decision, the
//!   registry insertion and the publication happen as one step.
//!   - [`CatalogTxn::publish_creation`] creates the graph's directories,
//!     runs the embedder's preparation (for a durable graph: its empty log),
//!     then publishes the record together with its creation entry. Creation
//!     is durable once it returns.
//!   - [`CatalogTxn::publish_record`] makes a record update durable.
//!   - [`CatalogTxn::publish_deleting`] makes a deletion durable;
//!     [`CatalogTxn::finish_deletion`] then removes the files and the entry.
//!   - In cluster mode (new in 1.5.0, Experimental),
//!     [`CatalogTxn::publish_ownership`] records the epoch a node is about
//!     to claim, before it claims ([ADR 0026] decision 3);
//!     [`CatalogTxn::publish_ownerships`] (new in 1.6.0) records the epochs
//!     of many graphs in one publication, and
//!     [`CatalogTxn::publish_quarantine`] keeps a copy the cluster gave to
//!     another node out of every later startup (decision 5). A quarantined
//!     graph is reported in [`StartupReport::quarantined`], never in
//!     [`StartupReport::graphs`].
//!
//! `direct/none` graphs are never catalogued: they stay ephemeral.
//!
//! Every method that touches the file system blocks: call it on a worker
//! thread, as graph jobs.
//!
//! [ADR 0026]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0026-ownership-epochs-and-fencing.md

use std::fmt;
use std::io;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use knotrel_storage::catalog::{
    Catalog, CatalogError, CatalogGraph, CatalogStore, CreationDecision, CreationEntry,
    DEFAULT_MAX_CATALOG_GRAPHS, GraphLifecycle, LocalCatalogOptions, LocalCatalogStore,
    OwnershipStamp,
};
use parking_lot::{Mutex, MutexGuard};

use crate::{GraphId, GraphRecord, RecordPatch, Residency, TenantId};

/// Name of the directory that holds one directory per graph.
/// Suffix of the staging directory of a replace, `graphs/<graph_id>.replace`.
const REPLACE_SUFFIX: &str = ".replace";
/// Suffix of a replaced graph's previous files during a swap,
/// `graphs/<graph_id>.replaced`.
const REPLACED_SUFFIX: &str = ".replaced";
const GRAPHS_DIR: &str = "graphs";
/// Name of a graph's snapshot (and checkpoint) directory.
const SNAPSHOTS_DIR: &str = "snapshots";
/// Name of a graph's log directory.
const WAL_DIR: &str = "wal";

/// Who is authoritative for a graph's content (ADR 0019).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Authority {
    /// Clients change the graph directly, in memory only (`standalone`).
    Direct,
    /// A feeder replicates the graph from an external source
    /// (`source_managed`).
    External,
    /// Knotrel itself is authoritative and logs every mutation (`durable`).
    Knotrel,
}

impl Authority {
    /// The token stored in the catalog: `direct`, `external` or `knotrel`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Direct => "direct",
            Self::External => "external",
            Self::Knotrel => "knotrel",
        }
    }

    /// Parses a catalog token.
    pub fn parse(token: &str) -> Option<Self> {
        match token {
            "direct" => Some(Self::Direct),
            "external" => Some(Self::External),
            "knotrel" => Some(Self::Knotrel),
            _ => None,
        }
    }
}

/// How a graph's content survives a restart (ADR 0019, ADR 0022).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Persistence {
    /// Not at all: the content is rebuilt by its source, or lost.
    None,
    /// From the newest published snapshot, then feeder catch-up.
    Snapshot,
    /// From the newest checkpoint and the log of every acknowledged
    /// mutation.
    Wal,
}

impl Persistence {
    /// The token stored in the catalog: `none`, `snapshot` or `wal`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Snapshot => "snapshot",
            Self::Wal => "wal",
        }
    }

    /// Parses a catalog token.
    pub fn parse(token: &str) -> Option<Self> {
        match token {
            "none" => Some(Self::None),
            "snapshot" => Some(Self::Snapshot),
            "wal" => Some(Self::Wal),
            _ => None,
        }
    }
}

/// The authority and persistence of a graph: one of `direct/none`,
/// `external/none`, `external/snapshot` or `knotrel/wal`.
///
/// ```
/// use knotrel_runtime::{Authority, GraphKind, Persistence};
///
/// let kind = GraphKind::new(Authority::External, Persistence::Snapshot)?;
/// assert!(kind.is_catalogued());
/// assert_eq!(kind.mode(), "source_managed");
/// assert!(!GraphKind::new(Authority::Direct, Persistence::None)?.is_catalogued());
/// assert!(GraphKind::new(Authority::Knotrel, Persistence::Snapshot).is_err());
/// # Ok::<(), knotrel_runtime::KindError>(())
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct GraphKind {
    authority: Authority,
    persistence: Persistence,
}

/// The authority and persistence form no valid [`GraphKind`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KindError;

impl fmt::Display for KindError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(
            "authority and persistence must be direct/none, external/none, \
             external/snapshot or knotrel/wal",
        )
    }
}

impl std::error::Error for KindError {}

impl GraphKind {
    /// `direct/none`: a standalone graph, never catalogued.
    pub const STANDALONE: Self = Self {
        authority: Authority::Direct,
        persistence: Persistence::None,
    };

    /// The kind with this authority and persistence.
    ///
    /// # Errors
    ///
    /// [`KindError`] unless the pair is `direct/none`, `external/none`,
    /// `external/snapshot` or `knotrel/wal`.
    pub fn new(authority: Authority, persistence: Persistence) -> Result<Self, KindError> {
        let valid = matches!(
            (authority, persistence),
            (Authority::Direct, Persistence::None)
                | (
                    Authority::External,
                    Persistence::None | Persistence::Snapshot
                )
                | (Authority::Knotrel, Persistence::Wal)
        );
        if valid {
            Ok(Self {
                authority,
                persistence,
            })
        } else {
            Err(KindError)
        }
    }

    /// The authority.
    pub fn authority(self) -> Authority {
        self.authority
    }

    /// The persistence.
    pub fn persistence(self) -> Persistence {
        self.persistence
    }

    /// Whether a graph of this kind is catalogued when a data directory is
    /// configured: every kind except `direct/none` (ADR 0022 decision 1).
    pub fn is_catalogued(self) -> bool {
        self.authority != Authority::Direct
    }

    /// The API mode token: `standalone`, `source_managed` or `durable`.
    pub fn mode(self) -> &'static str {
        match self.authority {
            Authority::Direct => "standalone",
            Authority::External => "source_managed",
            Authority::Knotrel => "durable",
        }
    }
}

/// The residency token stored in the catalog.
fn residency_token(residency: Residency) -> &'static str {
    match residency {
        Residency::Resident => "resident",
        Residency::Bounded => "bounded",
    }
}

fn parse_residency(token: &str) -> Option<Residency> {
    match token {
        "resident" => Some(Residency::Resident),
        "bounded" => Some(Residency::Bounded),
        _ => None,
    }
}

/// The layout of a data directory (integration specification, section 1):
/// the catalog and `store.lock` at its root, and one directory per graph,
/// `graphs/<graph_id>/`, holding `snapshots/` and `wal/`. The default graph
/// uses `graphs/default/`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DataLayout {
    root: PathBuf,
}

impl DataLayout {
    /// The layout of the data directory `root`.
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    /// The data directory.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The directory that holds one directory per graph.
    pub fn graphs_dir(&self) -> PathBuf {
        self.root.join(GRAPHS_DIR)
    }

    /// The directories of graph `id`.
    ///
    /// ```
    /// use knotrel_runtime::{DataLayout, GraphId};
    /// use std::path::Path;
    ///
    /// let dirs = DataLayout::new("/data").graph(&GraphId::default_graph());
    /// assert_eq!(dirs.dir, Path::new("/data/graphs/default"));
    /// assert_eq!(dirs.snapshots, Path::new("/data/graphs/default/snapshots"));
    /// assert_eq!(dirs.wal, Path::new("/data/graphs/default/wal"));
    /// ```
    pub fn graph(&self, id: &GraphId) -> GraphDirs {
        let dir = self.graphs_dir().join(id.as_str());
        GraphDirs {
            snapshots: dir.join(SNAPSHOTS_DIR),
            wal: dir.join(WAL_DIR),
            dir,
        }
    }
}

impl DataLayout {
    /// The staging directories of a replace of graph `id` from a backup
    /// (ADR 0021, decision 6): `graphs/<graph_id>.replace/`, with the same
    /// `snapshots/` and `wal/` subdirectories as the graph's own. A replace
    /// writes the complete restored files there, then publishes them with
    /// [`Self::swap_replacement`].
    pub fn replace_staging(&self, id: &GraphId) -> GraphDirs {
        let dir = self
            .graphs_dir()
            .join(format!("{}{REPLACE_SUFFIX}", id.as_str()));
        GraphDirs {
            snapshots: dir.join(SNAPSHOTS_DIR),
            wal: dir.join(WAL_DIR),
            dir,
        }
    }

    /// `graphs/<graph_id>.replaced/`: where a replace moves the graph's
    /// previous files during [`Self::swap_replacement`].
    fn replaced_dir(&self, id: &str) -> PathBuf {
        self.graphs_dir().join(format!("{id}{REPLACED_SUFFIX}"))
    }

    /// Publishes the staged replace of graph `id`
    /// ([`Self::replace_staging`], complete and synced) in place of its
    /// files. Blocking. Close every file of the graph first: no store of
    /// the graph may stay open across the swap.
    ///
    /// 1. `graphs/<id>/` is renamed to `graphs/<id>.replaced/`, and
    ///    `graphs/` is synced;
    /// 2. `graphs/<id>.replace/` is renamed to `graphs/<id>/`, and `graphs/`
    ///    is synced. **This rename is the publication point**: from here on
    ///    the graph's files are the restored ones, even after a crash;
    /// 3. `graphs/<id>.replaced/` is removed (best effort).
    ///
    /// A crash between steps 1 and 2 leaves `graphs/<id>/` missing; the
    /// next [`GraphCatalog::open`] renames `graphs/<id>.replaced/` back,
    /// so the replace is not published. Any other leftover staging or
    /// replaced directory is removed at startup.
    ///
    /// # Errors
    ///
    /// The I/O error of the step that failed. A failure in step 1 leaves the
    /// graph's files in place; a failed rename in step 2 renames them back
    /// (if that also fails, startup does it), while a failed sync after it
    /// leaves the replace published but possibly not durable. The staging
    /// directory is left for the caller to remove.
    pub fn swap_replacement(&self, id: &GraphId) -> io::Result<()> {
        self.swap_with(id, &|from, to| std::fs::rename(from, to))
    }

    /// [`Self::swap_replacement`] with its renames done by `rename`, so a
    /// test can fail one of them.
    fn swap_with(
        &self,
        id: &GraphId,
        rename: &dyn Fn(&Path, &Path) -> io::Result<()>,
    ) -> io::Result<()> {
        let graphs = self.graphs_dir();
        let current = self.graph(id).dir;
        let staged = self.replace_staging(id).dir;
        let replaced = self.replaced_dir(id.as_str());
        if !staged.is_dir() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "no staged replace to publish",
            ));
        }
        remove_tree(&replaced)?;
        rename(&current, &replaced)?;
        sync_dir(&graphs)?;
        if let Err(error) = rename(&staged, &current) {
            let _ = rename(&replaced, &current).and_then(|()| sync_dir(&graphs));
            return Err(error);
        }
        sync_dir(&graphs)?;
        let _ = remove_tree(&replaced);
        Ok(())
    }

    /// Finishes or rolls back interrupted replaces at startup (see
    /// [`Self::swap_replacement`]): for every `graphs/<id>.replaced/`
    /// whose `graphs/<id>/` is missing, renames it back; then removes every
    /// remaining `.replace` and `.replaced` directory. Returns the graphs
    /// rolled back and the directories removed.
    fn recover_replacements(&self) -> Result<(Vec<String>, Vec<PathBuf>), CatalogOpenError> {
        let graphs = self.graphs_dir();
        let io_error = |op: &'static str, path: &Path| {
            let path = path.to_path_buf();
            move |e: io::Error| CatalogOpenError::Io {
                op,
                path,
                kind: e.kind(),
            }
        };
        let entries = list_dir(&graphs).map_err(io_error("list", &graphs))?;
        let mut rolled_back = Vec::new();
        let mut removed = Vec::new();
        let mut names: Vec<String> = entries
            .iter()
            .filter_map(|entry| entry.file_name().to_str().map(str::to_owned))
            .collect();
        names.sort();
        for name in &names {
            let Some(id) = name.strip_suffix(REPLACED_SUFFIX) else {
                continue;
            };
            if GraphId::parse(id).is_err() {
                continue;
            }
            let current = graphs.join(id);
            if !current.exists() {
                let replaced = graphs.join(name);
                std::fs::rename(&replaced, &current)
                    .and_then(|()| sync_dir(&graphs))
                    .map_err(io_error("roll back an interrupted replace", &replaced))?;
                rolled_back.push(id.to_owned());
            }
        }
        for name in &names {
            let leftover = [REPLACE_SUFFIX, REPLACED_SUFFIX]
                .iter()
                .filter_map(|suffix| name.strip_suffix(suffix))
                .any(|id| GraphId::parse(id).is_ok());
            let path = graphs.join(name);
            if leftover && path.exists() {
                remove_tree(&path).map_err(io_error("remove a replace leftover", &path))?;
                removed.push(path);
            }
        }
        Ok((rolled_back, removed))
    }
}

/// The directories of one graph. The directory's name is the graph's
/// `GraphId` (integration specification, section 2.1).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct GraphDirs {
    /// `graphs/<graph_id>/`.
    pub dir: PathBuf,
    /// `graphs/<graph_id>/snapshots/`: snapshots and checkpoints.
    pub snapshots: PathBuf,
    /// `graphs/<graph_id>/wal/`: the log of a `knotrel/wal` graph.
    pub wal: PathBuf,
}

impl GraphDirs {
    /// Creates the directories if missing and makes their entries durable
    /// (each new directory's parent is synced; a no-op on Windows, as in
    /// `knotrel-storage`).
    ///
    /// # Errors
    ///
    /// The I/O error of the first operation that failed.
    pub fn create(&self) -> io::Result<()> {
        std::fs::create_dir_all(&self.snapshots)?;
        std::fs::create_dir_all(&self.wal)?;
        // The graph's directory, `graphs/` and the data directory.
        for dir in self.dir.ancestors().take(3) {
            sync_dir(dir)?;
        }
        Ok(())
    }
}

/// Syncs a directory so that the entries created in it are durable.
fn sync_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        std::fs::File::open(path)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

/// Removes a directory tree; a missing directory is not an error.
fn remove_tree(path: &Path) -> io::Result<()> {
    match std::fs::remove_dir_all(path) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

/// The entries of a directory; a missing directory has none.
fn list_dir(path: &Path) -> io::Result<Vec<std::fs::DirEntry>> {
    match std::fs::read_dir(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        entries => entries?.collect(),
    }
}

/// A persisted graph as recorded in the catalog: what the embedder needs to
/// register it and build its state.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct CataloguedGraph {
    /// The graph's identifier. Never reused.
    pub id: GraphId,
    /// The owning tenant.
    pub tenant: TenantId,
    /// Authority and persistence. Never `direct/none`.
    pub kind: GraphKind,
    /// Whether the graph may be unloaded while inactive (ADR 0020).
    pub residency: Residency,
    /// The descriptive record, at its recorded revision. Its mode token is
    /// [`GraphKind::mode`] and its persistence token is the kind's.
    pub record: GraphRecord,
    /// The graph's directories.
    pub dirs: GraphDirs,
    /// The newest claim recorded for the graph in cluster mode (ADR 0026
    /// decision 3; new in 1.5.0, Experimental); `None` outside cluster
    /// mode.
    pub ownership: Option<OwnershipStamp>,
}

impl CataloguedGraph {
    /// Describes a new persisted graph `id` of `tenant` in the data
    /// directory `layout`. The record's mode and persistence tokens are set
    /// from `kind`.
    ///
    /// # Errors
    ///
    /// [`KindError`] if `kind` is `direct/none`, which is never catalogued.
    pub fn new(
        layout: &DataLayout,
        id: GraphId,
        tenant: TenantId,
        kind: GraphKind,
        residency: Residency,
        record: GraphRecord,
    ) -> Result<Self, KindError> {
        if !kind.is_catalogued() {
            return Err(KindError);
        }
        let record = record.with_kind_tokens(kind.mode(), kind.persistence().as_str());
        Ok(Self {
            dirs: layout.graph(&id),
            id,
            tenant,
            kind,
            residency,
            record,
            ownership: None,
        })
    }

    /// The graph with the ownership stamp `stamp`, recorded with its
    /// creation ([`CatalogTxn::publish_creation`]): the epoch its node
    /// claimed before creating it locally, in cluster mode (new in 1.5.0,
    /// Experimental).
    #[must_use]
    pub fn with_ownership(mut self, stamp: OwnershipStamp) -> Self {
        self.ownership = Some(stamp);
        self
    }

    /// The catalog entry of this graph, active.
    ///
    /// # Errors
    ///
    /// [`CatalogWriteError::Invalid`] if the record has no engine.
    pub fn to_entry(&self) -> Result<CatalogGraph, CatalogWriteError> {
        let engine = self
            .record
            .engine()
            .ok_or_else(|| CatalogWriteError::Invalid("the record has no engine".into()))?;
        Ok(CatalogGraph {
            graph_id: self.id.as_str().to_owned(),
            tenant_id: self.tenant.name().map(str::to_owned),
            created_at_ms: self.record.created_at().saturating_mul(1000),
            revision: self.record.revision(),
            engine: engine.to_owned(),
            authority: self.kind.authority.as_str().to_owned(),
            persistence: self.kind.persistence.as_str().to_owned(),
            residency: residency_token(self.residency).to_owned(),
            name: self.record.name().map(str::to_owned),
            description: self.record.description().map(str::to_owned),
            environment: self.record.environment().map(str::to_owned),
            metadata: self.record.metadata().clone(),
            lifecycle: GraphLifecycle::Active,
            ownership: self.ownership.clone(),
        })
    }

    /// Rebuilds a catalogued graph from its entry, checking every field.
    ///
    /// # Errors
    ///
    /// The field that this release cannot read, and why.
    pub fn from_entry(layout: &DataLayout, entry: &CatalogGraph) -> Result<Self, String> {
        let id = GraphId::parse(&entry.graph_id).map_err(|_| "malformed graph identifier")?;
        let tenant = match &entry.tenant_id {
            None => TenantId::local_default(),
            Some(name) => TenantId::new(name.clone()).map_err(|e| format!("tenant: {e}"))?,
        };
        let authority = Authority::parse(&entry.authority).ok_or("unknown authority")?;
        let persistence = Persistence::parse(&entry.persistence).ok_or("unknown persistence")?;
        let kind = GraphKind::new(authority, persistence).map_err(|e| e.to_string())?;
        if !kind.is_catalogued() {
            return Err("direct/none graphs are never catalogued".into());
        }
        let residency = parse_residency(&entry.residency).ok_or("unknown residency")?;
        let revision = NonZeroU64::new(entry.revision).ok_or("record revision 0")?;
        let patch = RecordPatch {
            name: entry.name.clone().map(Some),
            description: entry.description.clone().map(Some),
            environment: entry.environment.clone().map(Some),
            metadata: entry
                .metadata
                .iter()
                .map(|(key, value)| (key.clone(), Some(value.clone())))
                .collect(),
            clear_metadata: false,
        };
        let record = GraphRecord::new(entry.created_at_ms / 1000)
            .with_kind_tokens(kind.mode(), kind.persistence().as_str())
            .with_engine(entry.engine.clone())
            .and_then(|record| record.with_patch(&patch))
            .map_err(|e| format!("record: {e}"))?
            .with_revision(revision);
        Ok(Self {
            dirs: layout.graph(&id),
            id,
            tenant,
            kind,
            residency,
            record,
            ownership: entry.ownership.clone(),
        })
    }
}

/// Options of [`GraphCatalog::open`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct CatalogOptions {
    /// Process-wide maximum number of catalogued graphs, `deleting` ones
    /// included (`KNOTREL_MAX_GRAPHS`). Default
    /// [`CatalogOptions::DEFAULT_MAX_GRAPHS`].
    pub max_graphs: u64,
}

impl CatalogOptions {
    /// Default of [`Self::max_graphs`]: 10 000.
    pub const DEFAULT_MAX_GRAPHS: u64 = DEFAULT_MAX_CATALOG_GRAPHS;

    /// Options with `max_graphs`.
    pub fn with_max_graphs(mut self, max_graphs: u64) -> Self {
        self.max_graphs = max_graphs;
        self
    }
}

impl Default for CatalogOptions {
    fn default() -> Self {
        Self {
            max_graphs: Self::DEFAULT_MAX_GRAPHS,
        }
    }
}

/// The wall clock of creation entries, in milliseconds since the Unix
/// epoch. Replaceable for tests ([`GraphCatalog::with_clock`]).
pub type CatalogClock = Arc<dyn Fn() -> u64 + Send + Sync>;

fn unix_now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX)
        })
}

/// What [`GraphCatalog::open`] found and did at startup.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct StartupReport {
    /// Every active graph, in `GraphId` order. Register each one, then build
    /// its state from its directories.
    pub graphs: Vec<CataloguedGraph>,
    /// Every quarantined graph, in `GraphId` order (cluster mode, new in
    /// 1.5.0, Experimental): its files are kept for the operator; never
    /// load, serve or adopt it.
    pub quarantined: Vec<CataloguedGraph>,
    /// Graphs whose published deletion was finished (files and entry
    /// removed).
    pub finished_deletions: Vec<String>,
    /// Graph directories without a catalog entry, removed.
    pub removed_orphans: Vec<PathBuf>,
    /// Graphs whose replace from a backup was interrupted before its
    /// publication point: their previous files were put back (ADR 0021,
    /// decision 6, [`DataLayout::swap_replacement`]).
    pub rolled_back_replacements: Vec<String>,
    /// Staging and replaced directories of replaces, removed.
    pub removed_replace_leftovers: Vec<PathBuf>,
}

/// The catalog could not be opened: the server must refuse to start.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CatalogOpenError {
    /// The catalog store failed: another owner holds the lock
    /// ([`CatalogError::Locked`]), the catalog is corrupt, of an unknown
    /// version or over the limit, or an I/O operation failed.
    Catalog(CatalogError),
    /// A directory operation of the startup cleanup failed.
    Io {
        /// What was done.
        op: &'static str,
        /// On which path.
        path: PathBuf,
        /// The I/O error kind.
        kind: io::ErrorKind,
    },
    /// A catalogued graph is invalid for this runtime.
    InvalidGraph {
        /// The graph's identifier, as stored.
        graph_id: String,
        /// Which rule it breaks.
        reason: String,
    },
}

impl fmt::Display for CatalogOpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Catalog(error) => error.fmt(f),
            Self::Io { op, path, kind } => write!(f, "cannot {op} {}: {kind}", path.display()),
            Self::InvalidGraph { graph_id, reason } => {
                write!(f, "catalogued graph {graph_id:?} is invalid: {reason}")
            }
        }
    }
}

impl std::error::Error for CatalogOpenError {}

/// A change to the catalog was refused or failed. Nothing was published:
/// the previous catalog stays in force, in memory and on disk.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CatalogWriteError {
    /// The catalog already holds `KNOTREL_MAX_GRAPHS` graphs.
    Full {
        /// The limit.
        limit: u64,
    },
    /// The graph is not catalogued (or no longer: its deletion finished).
    NotCatalogued,
    /// The graph or its record is invalid for the catalog.
    Invalid(String),
    /// The embedder's preparation of a new graph's directories failed.
    Prepare(String),
    /// A directory operation failed.
    Io {
        /// What was done.
        op: &'static str,
        /// The I/O error kind.
        kind: io::ErrorKind,
    },
    /// The catalog store refused or failed the publication.
    Catalog(CatalogError),
}

impl fmt::Display for CatalogWriteError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Full { limit } => write!(f, "the catalog already holds {limit} graphs"),
            Self::NotCatalogued => f.write_str("the graph is not catalogued"),
            Self::Invalid(reason) => write!(f, "invalid catalog entry: {reason}"),
            Self::Prepare(reason) => write!(f, "cannot prepare the graph's files: {reason}"),
            Self::Io { op, kind } => write!(f, "cannot {op}: {kind}"),
            Self::Catalog(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for CatalogWriteError {}

impl From<CatalogError> for CatalogWriteError {
    fn from(error: CatalogError) -> Self {
        match error {
            CatalogError::UnknownGraph(_) => Self::NotCatalogued,
            CatalogError::LimitExceeded { limit, .. } => Self::Full { limit },
            CatalogError::Invalid(reason) => Self::Invalid(reason),
            CatalogError::GraphDeleting(_) => Self::Invalid("the graph is being deleted".into()),
            CatalogError::GraphQuarantined(_) => Self::Invalid("the graph is quarantined".into()),
            other => Self::Catalog(other),
        }
    }
}

/// The persistent catalog of a data directory, held for the life of the
/// process: the lock, the published catalog and every change to it.
pub struct GraphCatalog {
    layout: DataLayout,
    store: Box<dyn CatalogStore>,
    /// The catalog published last. The mutex serializes every change.
    published: Mutex<Catalog>,
    max_graphs: u64,
    clock: CatalogClock,
}

impl fmt::Debug for GraphCatalog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GraphCatalog")
            .field("layout", &self.layout)
            .field("graphs", &self.published.lock().len())
            .field("max_graphs", &self.max_graphs)
            .finish_non_exhaustive()
    }
}

impl GraphCatalog {
    /// Opens the data directory `root` (creating it if missing), takes its
    /// lock and runs the startup rules of ADR 0022 decision 2:
    ///
    /// 1. every graph marked `deleting` has its directory removed, then its
    ///    entry; the catalog is published once if any was removed;
    /// 2. a replace from a backup interrupted before its publication point
    ///    is rolled back, and the staging and replaced directories of
    ///    replaces are removed ([`DataLayout::swap_replacement`]);
    /// 3. every directory under `graphs/` named like a generated `GraphId`
    ///    that has no catalog entry is removed (a creation that crashed
    ///    before its publication, or a deletion that crashed after removing
    ///    the entry). `graphs/default/` and names that are not graph
    ///    identifiers are left alone.
    ///
    /// Blocking.
    ///
    /// # Errors
    ///
    /// [`CatalogOpenError`]: the lock is held by another owner, the catalog
    /// is unreadable, corrupt, of an unknown version or over `max_graphs`, a
    /// catalogued graph is invalid, or a cleanup step failed. The server
    /// must then refuse to start.
    pub fn open(
        root: impl Into<PathBuf>,
        options: CatalogOptions,
    ) -> Result<(Self, StartupReport), CatalogOpenError> {
        let layout = DataLayout::new(root);
        let store = LocalCatalogStore::open(
            layout.root(),
            LocalCatalogOptions {
                max_graphs: options.max_graphs,
            },
        )
        .map_err(CatalogOpenError::Catalog)?;
        Self::open_with_store(layout, Box::new(store), options)
    }

    /// [`Self::open`] with another catalog store, for example a
    /// [`MemoryCatalogStore`](knotrel_storage::catalog::MemoryCatalogStore)
    /// in tests. The graph directories are still under `layout`. The store
    /// must hold the data directory's lock, if it has one.
    ///
    /// # Errors
    ///
    /// As [`Self::open`].
    pub fn open_with_store(
        layout: DataLayout,
        store: Box<dyn CatalogStore>,
        options: CatalogOptions,
    ) -> Result<(Self, StartupReport), CatalogOpenError> {
        let mut catalog = store.load().map_err(CatalogOpenError::Catalog)?;
        let mut report = StartupReport::default();

        // 1. Finish published deletions: files first, then the entry.
        let deleting: Vec<String> = catalog
            .graphs()
            .filter(|graph| graph.lifecycle == GraphLifecycle::Deleting)
            .map(|graph| graph.graph_id.clone())
            .collect();
        for graph_id in &deleting {
            let dir = layout.graphs_dir().join(graph_id);
            remove_tree(&dir).map_err(|e| CatalogOpenError::Io {
                op: "remove the directory of deleted graph",
                path: dir.clone(),
                kind: e.kind(),
            })?;
            catalog
                .remove_graph(graph_id)
                .map_err(CatalogOpenError::Catalog)?;
        }
        if !deleting.is_empty() {
            store.publish(&catalog).map_err(CatalogOpenError::Catalog)?;
            report.finished_deletions = deleting;
        }

        // 2. Roll back interrupted replaces and remove their leftovers,
        //    before a graph's directory is looked at.
        let (rolled_back, leftovers) = layout.recover_replacements()?;
        report.rolled_back_replacements = rolled_back;
        report.removed_replace_leftovers = leftovers;

        // 3. Validate the active and quarantined graphs.
        for entry in catalog.graphs() {
            let graph = CataloguedGraph::from_entry(&layout, entry).map_err(|reason| {
                CatalogOpenError::InvalidGraph {
                    graph_id: entry.graph_id.clone(),
                    reason,
                }
            })?;
            if entry.lifecycle == GraphLifecycle::Quarantined {
                report.quarantined.push(graph);
            } else {
                report.graphs.push(graph);
            }
        }

        // 4. Remove orphan graph directories.
        let graphs_dir = layout.graphs_dir();
        let entries = list_dir(&graphs_dir).map_err(|e| CatalogOpenError::Io {
            op: "list",
            path: graphs_dir.clone(),
            kind: e.kind(),
        })?;
        for entry in entries {
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            let is_orphan = GraphId::parse(name)
                .is_ok_and(|id| !id.is_default() && catalog.graph(name).is_none());
            if is_orphan {
                let path = entry.path();
                remove_tree(&path).map_err(|e| CatalogOpenError::Io {
                    op: "remove orphan graph directory",
                    path: path.clone(),
                    kind: e.kind(),
                })?;
                report.removed_orphans.push(path);
            }
        }
        report.removed_orphans.sort();

        Ok((
            Self {
                layout,
                store,
                published: Mutex::new(catalog),
                max_graphs: options.max_graphs,
                clock: Arc::new(unix_now_ms),
            },
            report,
        ))
    }

    /// Replaces the wall clock of creation entries (milliseconds since the
    /// Unix epoch), for tests of the creation window.
    pub fn with_clock(mut self, clock: CatalogClock) -> Self {
        self.clock = clock;
        self
    }

    /// The data directory's layout.
    pub fn layout(&self) -> &DataLayout {
        &self.layout
    }

    /// The process-wide maximum number of catalogued graphs.
    pub fn max_graphs(&self) -> u64 {
        self.max_graphs
    }

    /// The number of catalogued graphs, `deleting` ones included.
    pub fn len(&self) -> usize {
        self.published.lock().len()
    }

    /// Whether no graph is catalogued.
    pub fn is_empty(&self) -> bool {
        self.published.lock().is_empty()
    }

    /// Whether graph `id` is catalogued and active.
    pub fn contains(&self, id: &GraphId) -> bool {
        self.published
            .lock()
            .graph(id.as_str())
            .is_some_and(|graph| graph.lifecycle == GraphLifecycle::Active)
    }

    /// A copy of the catalog published last.
    pub fn snapshot(&self) -> Catalog {
        self.published.lock().clone()
    }

    /// Starts a change. Changes are serialized: hold the transaction across
    /// the creation decision, the registry insertion and the publication, so
    /// a concurrent retry of the same creation sees its outcome.
    pub fn transaction(&self) -> CatalogTxn<'_> {
        CatalogTxn {
            catalog: self,
            published: self.published.lock(),
        }
    }
}

/// The idempotency key and request digest of a creation (ADR 0022
/// decision 4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CreationKey<'a> {
    /// The `Idempotency-Key`.
    pub key: &'a str,
    /// A digest of the creation request (for example SHA-256 of its
    /// canonical form), 1 to 32 bytes.
    pub request_digest: &'a [u8],
}

/// An exclusive change to a [`GraphCatalog`]. Every `publish_*` method
/// either publishes the whole new catalog durably or leaves the previous
/// one in force. Blocking.
pub struct CatalogTxn<'a> {
    catalog: &'a GraphCatalog,
    published: MutexGuard<'a, Catalog>,
}

impl fmt::Debug for CatalogTxn<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CatalogTxn")
            .field("graphs", &self.published.len())
            .finish_non_exhaustive()
    }
}

impl CatalogTxn<'_> {
    /// The current wall-clock time of creation entries.
    pub fn now_ms(&self) -> u64 {
        (self.catalog.clock)()
    }

    /// Decides a creation of `tenant` with `key` at the current time
    /// (ADR 0022 decision 4): [`CreationDecision::New`] when the key is new
    /// and the window has room; otherwise the outcome to return without
    /// creating anything. `O(entries)`.
    pub fn decide_creation(&self, tenant: &TenantId, key: CreationKey<'_>) -> CreationDecision {
        self.published
            .decide_creation(tenant.name(), key.key, key.request_digest, self.now_ms())
    }

    /// Whether one more graph fits under `KNOTREL_MAX_GRAPHS`.
    pub fn has_room(&self) -> bool {
        (self.published.len() as u64) < self.catalog.max_graphs
    }

    /// The catalog entry of `id`, if catalogued (`deleting` ones included).
    pub fn graph(&self, id: &GraphId) -> Option<&CatalogGraph> {
        self.published.graph(id.as_str())
    }

    /// Publishes `catalog` and makes it the published one.
    fn publish(&mut self, catalog: Catalog) -> Result<(), CatalogWriteError> {
        self.catalog.store.publish(&catalog)?;
        *self.published = catalog;
        Ok(())
    }

    /// Makes the creation of `graph` durable (ADR 0022 decision 2):
    ///
    /// 1. checks the creation key (if any) and the graph limit;
    /// 2. creates the graph's directories and syncs their entries;
    /// 3. runs `prepare` on them: for a `knotrel/wal` graph, the embedder
    ///    creates its empty log here, so it exists before the publication;
    /// 4. publishes the catalog with the graph's record and, with `creation`,
    ///    its creation entry, in one publication.
    ///
    /// On any failure the directories are removed (best effort; startup
    /// removes what is left) and nothing is published. Register the graph in
    /// the runtime as loading *before* calling this (so the tenant's quota
    /// is checked first), and install its state after.
    ///
    /// # Errors
    ///
    /// [`CatalogWriteError::Catalog`] with
    /// [`CatalogError::CreationRefused`] if the key's decision is not
    /// [`CreationDecision::New`] (check [`Self::decide_creation`] first);
    /// [`CatalogWriteError::Full`]; [`CatalogWriteError::Invalid`];
    /// [`CatalogWriteError::Io`]; [`CatalogWriteError::Prepare`];
    /// [`CatalogWriteError::Catalog`] if the publication failed.
    pub fn publish_creation(
        &mut self,
        graph: &CataloguedGraph,
        creation: Option<CreationKey<'_>>,
        prepare: impl FnOnce(&GraphDirs) -> Result<(), String>,
    ) -> Result<(), CatalogWriteError> {
        let now = self.now_ms();
        if let Some(key) = creation {
            let decision = self.decide_creation(&graph.tenant, key);
            if decision != CreationDecision::New {
                return Err(CatalogWriteError::Catalog(CatalogError::CreationRefused(
                    decision,
                )));
            }
        }
        if !self.has_room() {
            return Err(CatalogWriteError::Full {
                limit: self.catalog.max_graphs,
            });
        }
        let entry = graph.to_entry()?;
        let creation = creation.map(|key| CreationEntry {
            tenant_id: graph.tenant.name().map(str::to_owned),
            key: key.key.to_owned(),
            request_digest: key.request_digest.to_vec(),
            graph_id: graph.id.as_str().to_owned(),
            created_at_ms: now,
        });
        let mut next = self.published.clone();
        next.create_graph(entry, creation, now)?;
        let result = graph
            .dirs
            .create()
            .map_err(|e| CatalogWriteError::Io {
                op: "create the graph's directories",
                kind: e.kind(),
            })
            .and_then(|()| prepare(&graph.dirs).map_err(CatalogWriteError::Prepare))
            .and_then(|()| self.publish(next));
        if result.is_err() {
            let _ = remove_tree(&graph.dirs.dir);
        }
        result
    }

    /// Makes a record update of an active catalogued graph durable: `record`
    /// replaces the recorded one. Apply it in the runtime after this returns.
    ///
    /// # Errors
    ///
    /// [`CatalogWriteError::NotCatalogued`]; [`CatalogWriteError::Invalid`]
    /// if the graph is being deleted or the record does not fit;
    /// [`CatalogWriteError::Catalog`] if the publication failed.
    pub fn publish_record(
        &mut self,
        id: &GraphId,
        record: &GraphRecord,
    ) -> Result<(), CatalogWriteError> {
        let current = self
            .published
            .graph(id.as_str())
            .ok_or(CatalogWriteError::NotCatalogued)?;
        let mut entry = current.clone();
        entry.revision = record.revision();
        entry.name = record.name().map(str::to_owned);
        entry.description = record.description().map(str::to_owned);
        entry.environment = record.environment().map(str::to_owned);
        entry.metadata = record.metadata().clone();
        let mut next = self.published.clone();
        next.update_graph(entry)?;
        self.publish(next)
    }

    /// Records `stamp`, the epoch this node is about to claim and its node
    /// identifier, for the active graph `id`, before the claim (cluster
    /// mode, [ADR 0026] decision 3; new in 1.5.0, Experimental). The
    /// catalog is written in format version 2 from then on.
    ///
    /// # Errors
    ///
    /// [`CatalogWriteError::NotCatalogued`]; [`CatalogWriteError::Invalid`]
    /// if the stamp is invalid, or the graph is being deleted or
    /// quarantined; [`CatalogWriteError::Catalog`] if the publication
    /// failed.
    ///
    /// [ADR 0026]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0026-ownership-epochs-and-fencing.md
    pub fn publish_ownership(
        &mut self,
        id: &GraphId,
        stamp: OwnershipStamp,
    ) -> Result<(), CatalogWriteError> {
        let mut next = self.published.clone();
        next.set_ownership(id.as_str(), stamp)?;
        self.publish(next)
    }

    /// Records each of `stamps` as [`Self::publish_ownership`] does, in one
    /// publication: a node about to claim many graphs again, after a
    /// restart, records their epochs at once. Recording no stamp publishes
    /// nothing (cluster mode, Experimental, new in 1.6.0).
    ///
    /// # Errors
    ///
    /// As [`Self::publish_ownership`], for the first stamp refused; nothing
    /// is recorded then.
    pub fn publish_ownerships(
        &mut self,
        stamps: &[(GraphId, OwnershipStamp)],
    ) -> Result<(), CatalogWriteError> {
        if stamps.is_empty() {
            return Ok(());
        }
        let mut next = self.published.clone();
        for (id, stamp) in stamps {
            next.set_ownership(id.as_str(), stamp.clone())?;
        }
        self.publish(next)
    }

    /// The ID of the etcd cluster the data directory belongs to, if
    /// recorded ([`Catalog::etcd_cluster_id`]).
    #[must_use]
    pub fn etcd_cluster_id(&self) -> Option<u64> {
        self.published.etcd_cluster_id()
    }

    /// Records `id` as the etcd cluster the data directory belongs to, at
    /// the node's first join (cluster mode, new in 1.5.0, Experimental).
    /// The catalog is written in format version 2 from then on. Recording
    /// the ID already recorded publishes nothing.
    ///
    /// # Errors
    ///
    /// [`CatalogWriteError::Invalid`] if `id` is 0;
    /// [`CatalogWriteError::Catalog`] if the publication failed.
    pub fn publish_etcd_cluster_id(&mut self, id: u64) -> Result<(), CatalogWriteError> {
        if self.published.etcd_cluster_id() == Some(id) {
            return Ok(());
        }
        let mut next = self.published.clone();
        next.set_etcd_cluster_id(id)?;
        self.publish(next)
    }

    /// Quarantines the graph `id` durably (cluster mode, [ADR 0026]
    /// decision 5; new in 1.5.0, Experimental): its files stay, and no
    /// later startup loads it ([`StartupReport::quarantined`]). Quarantining
    /// a graph already quarantined publishes nothing.
    ///
    /// # Errors
    ///
    /// [`CatalogWriteError::NotCatalogued`]; [`CatalogWriteError::Invalid`]
    /// if the graph is being deleted; [`CatalogWriteError::Catalog`] if the
    /// publication failed.
    ///
    /// [ADR 0026]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0026-ownership-epochs-and-fencing.md
    pub fn publish_quarantine(&mut self, id: &GraphId) -> Result<(), CatalogWriteError> {
        let current = self
            .published
            .graph(id.as_str())
            .ok_or(CatalogWriteError::NotCatalogued)?;
        if current.lifecycle == GraphLifecycle::Quarantined {
            return Ok(());
        }
        let mut next = self.published.clone();
        next.quarantine(id.as_str())?;
        self.publish(next)
    }

    /// Makes the deletion of `id` durable: publishes the catalog with the
    /// graph marked `deleting` (ADR 0022 decision 2). From then on the graph
    /// is never loaded again, even after a crash. Marking a graph already
    /// `deleting` publishes nothing.
    ///
    /// # Errors
    ///
    /// [`CatalogWriteError::NotCatalogued`]; [`CatalogWriteError::Catalog`]
    /// if the publication failed.
    pub fn publish_deleting(&mut self, id: &GraphId) -> Result<(), CatalogWriteError> {
        let current = self
            .published
            .graph(id.as_str())
            .ok_or(CatalogWriteError::NotCatalogued)?;
        if current.lifecycle == GraphLifecycle::Deleting {
            return Ok(());
        }
        let mut next = self.published.clone();
        next.mark_deleting(id.as_str())?;
        self.publish(next)
    }

    /// Finishes the deletion of `id`, which must be marked `deleting` and no
    /// longer in use: removes its directory, then publishes the catalog
    /// without its entry. Its creation entry stays until it expires.
    ///
    /// # Errors
    ///
    /// [`CatalogWriteError::NotCatalogued`]; [`CatalogWriteError::Invalid`]
    /// if it is not marked `deleting`; [`CatalogWriteError::Io`] if the
    /// directory could not be removed (the entry stays; startup retries);
    /// [`CatalogWriteError::Catalog`] if the publication failed (startup
    /// finishes it).
    pub fn finish_deletion(&mut self, id: &GraphId) -> Result<(), CatalogWriteError> {
        let current = self
            .published
            .graph(id.as_str())
            .ok_or(CatalogWriteError::NotCatalogued)?;
        if current.lifecycle != GraphLifecycle::Deleting {
            return Err(CatalogWriteError::Invalid(
                "only a deleting graph can be removed".into(),
            ));
        }
        remove_tree(&self.catalog.layout.graph(id).dir).map_err(|e| CatalogWriteError::Io {
            op: "remove the graph's directory",
            kind: e.kind(),
        })?;
        let mut next = self.published.clone();
        next.remove_graph(id.as_str())?;
        self.publish(next)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A failed publication rename puts the graph's files back, and leaves
    /// the staging directory to the caller.
    #[test]
    fn a_failed_swap_puts_the_graph_files_back() {
        let root = std::env::temp_dir().join(format!(
            "knotrel-runtime-swap-rollback-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&root);
        let layout = DataLayout::new(&root);
        let id = GraphId::parse("g_0b9f3c52-7a41-4e8d-9c6f-2d1e5a7b8c90").unwrap();
        let current = layout.graph(&id).dir;
        let staged = layout.replace_staging(&id).dir;
        std::fs::create_dir_all(&current).unwrap();
        std::fs::write(current.join("old"), b"old").unwrap();
        std::fs::create_dir_all(&staged).unwrap();
        let calls = std::cell::Cell::new(0);
        let error = layout
            .swap_with(&id, &|from, to| {
                calls.set(calls.get() + 1);
                if calls.get() == 2 {
                    return Err(io::Error::other("injected"));
                }
                std::fs::rename(from, to)
            })
            .unwrap_err();
        assert_eq!(error.to_string(), "injected");
        assert_eq!(calls.get(), 3, "the files were renamed back");
        assert!(current.join("old").is_file());
        assert!(staged.is_dir());
        std::fs::remove_dir_all(&root).unwrap();
    }
}
