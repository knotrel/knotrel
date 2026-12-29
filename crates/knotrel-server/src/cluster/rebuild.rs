//! The node's half of rebuilding the catalog on a new etcd (ADR 0053, #343):
//! `knotrel-server cluster inventory` and `cluster repin`. Both work on the
//! data directory of a stopped server, under its lock.
//!
//! - `inventory` marks the directory, so no server starts on it, then
//!   writes what it holds: every copy with its state, its newest recorded
//!   claim and the position its verified files reach. It changes no graph.
//! - `repin` reads the finished rebuild from the new etcd with the node's
//!   own user, checks that it used the inventory the directory gives now,
//!   and publishes the local catalog once: the graphs this node owns become
//!   active at the catalog's epoch, the others are quarantined, and the
//!   directory belongs to the new etcd cluster. Then it removes the mark.
//!   The node claims its graphs at its next start, as after any restart.
//!
//! An interrupted command is completed by running it again: nothing of
//! `repin` counts before the publication, and after it the directory names
//! the new cluster.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::io::Write;
use std::path::{Path, PathBuf};

use knotrel_cluster::{
    CatalogEntry, CatalogRebuild, ClusterNodeId, ControlPlaneError, CopyContent, CopyPosition,
    Epoch, EtcdAuth, EtcdClusterId, EtcdConfig, InventoryCopy, InventoryState, NodeInventory,
    OperatorCommandError, OperatorErrorKind,
};
use knotrel_runtime::{
    Authority, CataloguedGraph, DataLayout, GraphDirs, GraphId, GraphKind, GraphRecord,
    Persistence, Residency,
};
use knotrel_storage::catalog::{
    Catalog, CatalogStore, GraphLifecycle, LocalCatalogOptions, LocalCatalogStore, OwnershipStamp,
};
use knotrel_storage::checkpoint::CheckpointStore;
use knotrel_storage::transfer::{CopyState, SNAPSHOTS_DIR, WAL_DIR, read_copy_mark};
use knotrel_storage::wal::{CommitPosition, LocalLogOptions, verify_log};
use knotrel_storage::{ImageHeader, LocalStore, LocalStoreOptions, SnapshotStore};

use crate::migration::transfer::{MIGRATIONS_DIR, copy_dir};

type Env<'a> = &'a (dyn Fn(&str) -> Option<String> + Sync);
type Done = Result<String, OperatorCommandError>;

fn refused(message: impl Into<String>) -> OperatorCommandError {
    OperatorCommandError::new(OperatorErrorKind::Refused, message)
}

fn usage(message: &str) -> OperatorCommandError {
    OperatorCommandError::new(
        OperatorErrorKind::Usage,
        format!("{message}; run `knotrel-server cluster help` for the commands"),
    )
}

/// A failed read or write of the data directory.
fn failed(what: &str) -> impl Fn(std::io::Error) -> OperatorCommandError + '_ {
    move |error| refused(format!("{what}: {}", error.kind()))
}

/// Runs `inventory` or `repin`; `None` for any other command.
pub(crate) async fn run(args: &[String], env: Env<'_>) -> Option<Done> {
    let words: Vec<&str> = args.iter().map(String::as_str).collect();
    match words.split_first()? {
        (&"inventory", rest) => Some(match rest {
            ["--cancel"] => cancel(env),
            ["--out", path] => inventory(env, Path::new(path)),
            _ => Err(usage("inventory takes --out <file> or --cancel")),
        }),
        (&"repin", rest) => Some(match rest {
            [id, "--yes"] => repin(env, id, true).await,
            [id, "--dry-run"] => repin(env, id, false).await,
            [_] => Err(usage(
                "repin changes the data directory: pass --yes to go ahead, or --dry-run to see \
                 what it would do",
            )),
            _ => Err(usage(
                "repin takes <etcd-cluster-id> and --yes or --dry-run",
            )),
        }),
        _ => None,
    }
}

/// The stopped node's data directory, open and locked.
struct Node {
    id: ClusterNodeId,
    root: PathBuf,
    store: LocalCatalogStore,
}

/// The value of a setting that must be set.
fn required(env: Env<'_>, name: &str) -> Result<String, OperatorCommandError> {
    env(name)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            refused(format!(
                "{name} is not set: run this with the node's settings"
            ))
        })
}

impl Node {
    fn open(env: Env<'_>) -> Result<Self, OperatorCommandError> {
        let root = PathBuf::from(required(env, "KNOTREL_DATA_DIR")?);
        let id = ClusterNodeId::new(required(env, "KNOTREL_CLUSTER_NODE_ID")?)
            .map_err(|error| refused(format!("KNOTREL_CLUSTER_NODE_ID: {error}")))?;
        let mut options = LocalCatalogOptions::default();
        if let Some(limit) = env("KNOTREL_MAX_GRAPHS") {
            options.max_graphs = limit
                .parse()
                .map_err(|_| refused("KNOTREL_MAX_GRAPHS is not a number"))?;
        }
        let store = LocalCatalogStore::open_for_rebuild(&root, options).map_err(|error| {
            let hint = match error {
                knotrel_storage::catalog::CatalogError::Locked => ": stop the server first",
                _ => "",
            };
            refused(format!(
                "KNOTREL_DATA_DIR {}: {error}{hint}",
                root.display()
            ))
        })?;
        Ok(Self { id, root, store })
    }

    fn catalog(&self) -> Result<Catalog, OperatorCommandError> {
        self.store
            .load()
            .map_err(|error| refused(format!("{}: {error}", self.root.display())))
    }
}

// ----- Reading the copies ----------------------------------------------------------

/// The generation and state version of a snapshot's header.
fn image_position(header: &ImageHeader) -> CopyContent {
    match header.progress.revision.parse() {
        Ok(position) => CopyContent::Verified(CopyPosition {
            generation: header.progress.generation,
            position,
        }),
        Err(_) => CopyContent::Unusable("the snapshot has no state version".to_owned()),
    }
}

/// The checkpoints or snapshots in `dir`, or why they cannot be read.
fn snapshots(dir: &Path) -> Result<LocalStore, String> {
    LocalStore::open(dir, LocalStoreOptions::default()).map_err(|error| error.to_string())
}

/// Whether directory `dir` is missing or holds no snapshot file.
fn holds_no_snapshot(dir: &Path) -> Result<bool, String> {
    match std::fs::read_dir(dir) {
        Ok(entries) => {
            for entry in entries {
                let name = entry.map_err(|error| error.kind().to_string())?.file_name();
                if name.to_string_lossy().ends_with(".knrs") {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(true),
        Err(error) => Err(error.kind().to_string()),
    }
}

/// Verifies the files of durable graph `id`: every log record's checksum
/// and position, and a checkpoint that recovery can start from
/// ([`knotrel_runtime::recover`]). Returns the position the log reaches and
/// the newest usable checkpoint's header. Does not replay the records.
fn verify_durable(
    id: &str,
    wal: &Path,
    checkpoints: &Path,
) -> Result<(CommitPosition, Option<ImageHeader>), String> {
    let log =
        verify_log(wal, id, &LocalLogOptions::default()).map_err(|error| error.to_string())?;
    let mut infos = if holds_no_snapshot(checkpoints)? {
        Vec::new()
    } else {
        snapshots(checkpoints)?
            .checkpoints()
            .map_err(|error| error.to_string())?
    };
    infos.sort_by_key(|info| std::cmp::Reverse(info.position));
    if let Some(info) = infos.first()
        && info.position > log.last
    {
        return Err(format!(
            "the log ends at position {} and a checkpoint is at {}",
            log.last, info.position
        ));
    }
    let start = infos
        .into_iter()
        .find(|info| info.position >= log.first && info.snapshot.header.identity.graph_id == id);
    if start.is_none() && log.first != CommitPosition::ZERO {
        return Err(format!(
            "no checkpoint verifies and the log starts at position {}",
            log.first
        ));
    }
    Ok((log.last, start.map(|info| info.snapshot.header)))
}

fn durable_position(position: CommitPosition) -> CopyContent {
    CopyContent::Verified(CopyPosition {
        generation: 0,
        position: position.get(),
    })
}

/// The newest snapshot that verifies in `dir`, of graph `id`.
fn newest_snapshot(id: &str, dir: &Path) -> Result<Option<ImageHeader>, String> {
    if holds_no_snapshot(dir)? {
        return Ok(None);
    }
    let newest = snapshots(dir)?
        .latest()
        .map_err(|error| error.to_string())?
        .ok_or("no snapshot verifies")?;
    if newest.header.identity.graph_id != id {
        return Err("the snapshot is of another graph".to_owned());
    }
    Ok(Some(newest.header))
}

/// What the files of a catalogued graph hold.
fn content(graph: &CataloguedGraph, dirs: &GraphDirs) -> CopyContent {
    let id = graph.id.as_str();
    let found = match graph.kind.persistence() {
        Persistence::Wal => {
            verify_durable(id, &dirs.wal, &dirs.snapshots).map(|(last, _)| durable_position(last))
        }
        Persistence::Snapshot => newest_snapshot(id, &dirs.snapshots).map(|newest| {
            newest.as_ref().map_or(
                // Never snapshotted: it restarts empty, before any position.
                CopyContent::Verified(CopyPosition {
                    generation: 0,
                    position: 0,
                }),
                image_position,
            )
        }),
        Persistence::None => Ok(CopyContent::None),
        other => Err(format!("unknown persistence {}", other.as_str())),
    };
    found.unwrap_or_else(CopyContent::Unusable)
}

/// The directories a graph's files are in: an interrupted replace leaves
/// them under another name, which the next start puts back.
fn found_dirs(layout: &DataLayout, id: &GraphId) -> GraphDirs {
    let mut dirs = layout.graph(id);
    let replaced = layout
        .graphs_dir()
        .join(format!("{}.replaced", id.as_str()));
    if !dirs.dir.exists() && replaced.exists() {
        dirs.wal = replaced.join(WAL_DIR);
        dirs.snapshots = replaced.join(SNAPSHOTS_DIR);
        dirs.dir = replaced;
    }
    dirs
}

fn cluster_id(id: &GraphId) -> knotrel_cluster::GraphId {
    super::cluster_graph(id)
}

/// The copy an unfinished move left in `dir`. Its descriptive record was
/// only in the lost catalog, so it is described from its image.
fn moving(id: &GraphId, dir: &Path) -> InventoryCopy {
    let verified = || -> Result<(CopyContent, ImageHeader, GraphKind), String> {
        let mark = read_copy_mark(dir)
            .map_err(|error| error.to_string())?
            .filter(|mark| mark.graph_id == id.as_str())
            .ok_or("it is not marked as a copy of the graph")?;
        let files = dir.join(SNAPSHOTS_DIR);
        match mark.state {
            CopyState::Receiving => Err("the copy is incomplete".to_owned()),
            CopyState::Published { final_position, .. } => {
                let (last, header) = verify_durable(id.as_str(), &dir.join(WAL_DIR), &files)?;
                if last != final_position {
                    return Err(format!("the log ends at {last}, not at {final_position}"));
                }
                let kind = GraphKind::new(Authority::Knotrel, Persistence::Wal);
                Ok((
                    durable_position(last),
                    header.ok_or("no checkpoint verifies")?,
                    kind.map_err(|error| error.to_string())?,
                ))
            }
            CopyState::Image { .. } => {
                let header = newest_snapshot(id.as_str(), &files)?.ok_or("it has no snapshot")?;
                let kind = GraphKind::new(Authority::External, Persistence::Snapshot);
                let kind = kind.map_err(|error| error.to_string())?;
                Ok((image_position(&header), header, kind))
            }
        }
    };
    let mut copy = InventoryCopy {
        graph: cluster_id(id),
        tenant: knotrel_cluster::TenantId::local_default(),
        record: String::new(),
        created_at_ms: 0,
        state: InventoryState::Moving,
        claim: None,
        content: CopyContent::None,
    };
    let described = verified().and_then(|(content, header, kind)| {
        let tenant = match header.identity.tenant_id {
            None => knotrel_cluster::TenantId::local_default(),
            Some(name) => {
                knotrel_cluster::TenantId::named(name).map_err(|error| error.to_string())?
            }
        };
        let record = GraphRecord::new(0)
            .with_engine(header.config.engine)
            .and_then(|record| record.with_mode(kind.mode()))
            .and_then(|record| record.with_persistence(kind.persistence().as_str()))
            .map_err(|error| error.to_string())?;
        Ok((
            content,
            tenant,
            super::encode_record(&record, Residency::Resident),
        ))
    });
    match described {
        Ok((content, tenant, record)) => {
            copy.content = content;
            copy.tenant = tenant;
            copy.record = record;
        }
        Err(why) => copy.content = CopyContent::Unusable(why),
    }
    copy
}

/// What the data directory holds (ADR 0053 decision 2). Verifies every
/// file: the time grows with the data.
fn take(node: &Node, catalog: &Catalog) -> Result<NodeInventory, OperatorCommandError> {
    let layout = DataLayout::new(&node.root);
    let mut copies = BTreeMap::new();
    for entry in catalog.graphs() {
        let described = |reason: String| refused(format!("graph {}: {reason}", entry.graph_id));
        let graph = CataloguedGraph::from_entry(&layout, entry).map_err(described)?;
        let claim = match &entry.ownership {
            None => None,
            Some(stamp) => Some((
                ClusterNodeId::new(stamp.node.clone())
                    .map_err(|error| described(error.to_string()))?,
                Epoch::new(stamp.epoch),
            )),
        };
        let copy = InventoryCopy {
            graph: cluster_id(&graph.id),
            tenant: super::cluster_tenant(&graph.tenant),
            record: super::encode_record(&graph.record, graph.residency),
            created_at_ms: entry.created_at_ms,
            state: match entry.lifecycle {
                GraphLifecycle::Active => InventoryState::Active,
                GraphLifecycle::Quarantined => InventoryState::Quarantined,
                GraphLifecycle::Deleting => InventoryState::Deleting,
            },
            claim,
            content: content(&graph, &found_dirs(&layout, &graph.id)),
        };
        copies.insert(copy.graph.clone(), copy);
    }
    let unreadable = failed("the copies of unfinished moves cannot be listed");
    match std::fs::read_dir(node.root.join(MIGRATIONS_DIR)) {
        Ok(entries) => {
            for entry in entries {
                let name = entry.map_err(&unreadable)?.file_name();
                // An installed move's copy is the catalogued graph; a move
                // to a node that has the graph is refused.
                if let Some(id) = name.to_str().and_then(crate::graphs::graph_id)
                    && !copies.contains_key(&cluster_id(&id))
                {
                    let copy = moving(&id, &copy_dir(&node.root, id.as_str()));
                    copies.insert(copy.graph.clone(), copy);
                }
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(unreadable(error)),
    }
    Ok(NodeInventory {
        node: node.id.clone(),
        etcd_cluster: catalog.etcd_cluster_id().and_then(EtcdClusterId::new),
        copies: copies.into_values().collect(),
    })
}

/// Creates the file `path`, readable by its owner only, with `text`, whole
/// or not at all: an interrupted run leaves at most `<path>.tmp`, which the
/// next one replaces.
fn write_new(path: &Path, text: &str) -> std::io::Result<()> {
    let mut temp = path.as_os_str().to_owned();
    temp.push(".tmp");
    let temp = PathBuf::from(temp);
    match std::fs::remove_file(&temp) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => return Err(error),
        _ => {}
    }
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(&temp)?;
    file.write_all(text.as_bytes())?;
    file.sync_all()?;
    drop(file);
    std::fs::rename(&temp, path)
}

/// `inventory --out <file>`.
fn inventory(env: Env<'_>, out: &Path) -> Done {
    let node = Node::open(env)?;
    let catalog = node.catalog()?;
    // First: from here on no server changes what the inventory describes.
    node.store
        .mark_for_rebuild()
        .map_err(|error| refused(format!("the data directory cannot be marked: {error}")))?;
    let inventory = take(&node, &catalog)?;
    let encoded = inventory.encode();
    if out.exists() {
        // An earlier run of this command may have written it.
        if std::fs::read_to_string(out).ok().as_ref() != Some(&encoded) {
            return Err(refused(format!(
                "{} exists and holds something else: inventory never replaces a file; choose a \
                 new path",
                out.display()
            )));
        }
    } else {
        write_new(out, &encoded).map_err(failed("the inventory cannot be written"))?;
    }
    let mut text = String::new();
    let unusable = inventory
        .copies
        .iter()
        .filter(|copy| matches!(copy.content, CopyContent::Unusable(_)));
    let _ = write!(
        text,
        "node: {}\netcd_cluster_id: {}\ncopies: {}\nunusable_copies: {}\ninventory_digest: {}\n\
         next: keep this node stopped; give the file to `cluster rebuild-catalog`, then run \
         `cluster repin` here (`cluster inventory --cancel` gives the rebuild up)\n",
        node.id,
        inventory
            .etcd_cluster
            .map_or_else(|| "none".to_owned(), |id| id.to_string()),
        inventory.copies.len(),
        unusable.count(),
        inventory.digest(),
    );
    Ok(text)
}

/// `inventory --cancel`.
fn cancel(env: Env<'_>) -> Done {
    let node = Node::open(env)?;
    let mark = |error| refused(format!("the mark cannot be removed: {error}"));
    let marked = node.store.is_marked_for_rebuild().map_err(mark)?;
    node.store.clear_rebuild_mark().map_err(mark)?;
    Ok(format!(
        "node: {}\nwas_marked: {marked}\nnext: the server starts again on this data directory, \
         tied to the etcd cluster it belonged to; its inventory is no longer valid once it does\n",
        node.id
    ))
}

// ----- Repin ------------------------------------------------------------------------

/// The connection of the node's own etcd user, as the server makes it on
/// control-plane layout 2.
fn connection(
    env: Env<'_>,
    node: &ClusterNodeId,
) -> Result<(EtcdConfig, EtcdAuth, usize), OperatorCommandError> {
    if env("KNOTREL_CLUSTER_ETCD_AUTH").as_deref() != Some("password") {
        return Err(refused(
            "KNOTREL_CLUSTER_ETCD_AUTH must be password: a rebuilt cluster uses control-plane \
             layout 2",
        ));
    }
    let endpoints = required(env, "KNOTREL_CLUSTER_ETCD_ENDPOINTS")?
        .split(',')
        .map(|endpoint| endpoint.trim().to_owned())
        .filter(|endpoint| !endpoint.is_empty())
        .collect();
    let config = EtcdConfig::new(
        endpoints,
        PathBuf::from(required(env, "KNOTREL_CLUSTER_ETCD_CA_FILE")?),
        PathBuf::from(required(env, "KNOTREL_CLUSTER_ETCD_CERT_FILE")?),
        PathBuf::from(required(env, "KNOTREL_CLUSTER_ETCD_KEY_FILE")?),
    );
    let auth = EtcdAuth::password(
        node.as_str(),
        PathBuf::from(required(env, "KNOTREL_CLUSTER_ETCD_PASSWORD_FILE")?),
    );
    let ops =
        knotrel_cluster::parse_max_txn_ops(env("KNOTREL_CLUSTER_ETCD_MAX_TXN_OPS").as_deref())
            .map_err(|error| refused(error.to_string()))?;
    Ok((config, auth, ops))
}

/// `repin <etcd-cluster-id>`.
async fn repin(env: Env<'_>, id: &str, apply: bool) -> Done {
    let target = u64::from_str_radix(id, 16)
        .ok()
        .and_then(EtcdClusterId::new)
        .ok_or_else(|| usage("an etcd cluster ID is a hexadecimal number"))?;
    let node = Node::open(env)?;
    let (config, auth, ops) = connection(env, &node.id)?;
    let (found, rebuild) = knotrel_cluster::read_catalog_rebuild(&config, &auth, &node.id, ops)
        .await
        .map_err(|error| {
            let kind = match error {
                ControlPlaneError::Unavailable(_) | ControlPlaneError::OutcomeUnknown(_) => {
                    OperatorErrorKind::Undecided
                }
                _ => OperatorErrorKind::Refused,
            };
            OperatorCommandError::new(kind, error.to_string())
        })?;
    if found != target {
        return Err(refused(format!(
            "KNOTREL_CLUSTER_ETCD_ENDPOINTS reach etcd cluster {found}, not {target}"
        )));
    }
    apply_repin(&node, target, rebuild, apply)
}

/// What a repin changes in the local catalog.
#[derive(Debug)]
struct Change {
    catalog: Catalog,
    active: Vec<String>,
    quarantined: Vec<String>,
    /// Chosen copies of unfinished moves, to link into the graph directory.
    moved: Vec<GraphId>,
}

/// The checks of ADR 0053 decision 6, then the change (`apply`).
fn apply_repin(
    node: &Node,
    target: EtcdClusterId,
    rebuild: Option<CatalogRebuild>,
    apply: bool,
) -> Done {
    let catalog = node.catalog()?;
    let unmarked = |node: &Node| {
        node.store
            .clear_rebuild_mark()
            .map_err(|error| refused(format!("the mark cannot be removed: {error}")))
    };
    if catalog.etcd_cluster_id() == Some(target.get()) {
        if apply {
            unmarked(node)?;
        }
        return Ok(format!(
            "node: {}\netcd_cluster_id: {target}\nalready_repinned: true\nnext: start the node\n",
            node.id
        ));
    }
    let rebuild = rebuild.ok_or_else(|| {
        refused(format!(
            "etcd cluster {target} holds no rebuilt catalog: run `cluster rebuild-catalog` first"
        ))
    })?;
    if !rebuild.finished {
        return Err(refused(
            "the rebuild of the catalog is not finished: run the same `cluster rebuild-catalog` \
             command again",
        ));
    }
    let Some(used) = &rebuild.inventory else {
        return Err(refused(format!(
            "the catalog was rebuilt without an inventory of node {}: this data directory \
             cannot join; start the node on a new one",
            node.id
        )));
    };
    let inventory = take(node, &catalog)?;
    if inventory
        .etcd_cluster
        .is_some_and(|recorded| recorded != rebuild.old_cluster)
    {
        return Err(refused(format!(
            "the data directory belongs to etcd cluster {}, and the rebuild replaces {}",
            inventory.etcd_cluster.map_or(0, EtcdClusterId::get),
            rebuild.old_cluster
        )));
    }
    if inventory.digest() != *used {
        return Err(refused(
            "the data directory changed after the inventory the rebuild used: the catalog may \
             name an older copy than another node's. Rebuild again on an empty etcd, from new \
             inventories",
        ));
    }
    let change = changed(node, &catalog, &inventory, target, &rebuild.owned)?;
    let mut text = String::new();
    if !apply {
        text.push_str("dry_run: true\n");
    }
    let _ = writeln!(text, "node: {}\netcd_cluster_id: {target}", node.id);
    for (name, graphs) in [
        ("active", &change.active),
        ("quarantined", &change.quarantined),
    ] {
        for graph in graphs {
            let _ = writeln!(text, "{name}: {graph}");
        }
        let _ = writeln!(text, "{name}_graphs: {}", graphs.len());
    }
    if !apply {
        text.push_str(
            "next: nothing was written; run the same command with --yes instead of --dry-run\n",
        );
        return Ok(text);
    }
    for id in &change.moved {
        link(node, id).map_err(failed("a moved copy cannot be installed"))?;
    }
    node.store
        .publish(&change.catalog)
        .map_err(|error| refused(format!("the local catalog cannot be published: {error}")))?;
    unmarked(node)?;
    text.push_str("next: start the node; it claims its graphs\n");
    Ok(text)
}

/// The local catalog after the repin: `owned` active at the catalog's
/// epoch, every other copy quarantined, a published deletion kept.
fn changed(
    node: &Node,
    catalog: &Catalog,
    inventory: &NodeInventory,
    target: EtcdClusterId,
    owned: &[CatalogEntry],
) -> Result<Change, OperatorCommandError> {
    let mut owned: BTreeMap<&str, &CatalogEntry> = owned
        .iter()
        .map(|entry| (entry.graph.as_str(), entry))
        .collect();
    let stamp = |entry: &CatalogEntry| OwnershipStamp {
        node: node.id.as_str().to_owned(),
        epoch: entry.epoch.get(),
    };
    let (mut active, mut quarantined, mut moved) = (Vec::new(), Vec::new(), Vec::new());
    let mut graphs = Vec::with_capacity(catalog.len());
    for graph in catalog.graphs() {
        let mut graph = graph.clone();
        let mine = owned.remove(graph.graph_id.as_str());
        match (graph.lifecycle, mine) {
            (GraphLifecycle::Deleting, Some(_)) => {
                return Err(refused(format!(
                    "the catalog names this node's copy of graph {}, which is being deleted",
                    graph.graph_id
                )));
            }
            (GraphLifecycle::Deleting, None) => {}
            (_, Some(entry)) => {
                graph.lifecycle = GraphLifecycle::Active;
                graph.ownership = Some(stamp(entry));
                active.push(graph.graph_id.clone());
            }
            (_, None) => {
                graph.lifecycle = GraphLifecycle::Quarantined;
                quarantined.push(graph.graph_id.clone());
            }
        }
        graphs.push(graph);
    }
    let layout = DataLayout::new(&node.root);
    for (name, entry) in owned {
        let has_copy = inventory
            .copies
            .iter()
            .any(|copy| copy.graph == entry.graph && copy.state == InventoryState::Moving);
        let id = crate::graphs::graph_id(name).filter(|_| has_copy);
        let (Some(id), Some(record)) = (id, super::decode_record(&entry.record)) else {
            return Err(refused(format!(
                "the catalog names this node as the owner of graph {name}, which it does not \
                 hold in a form this release reads"
            )));
        };
        let kind = match crate::migration::image::kind(&record.record) {
            Some(crate::migration::image::Kind::Log) => {
                GraphKind::new(Authority::Knotrel, Persistence::Wal)
            }
            Some(crate::migration::image::Kind::Image) => {
                GraphKind::new(Authority::External, Persistence::Snapshot)
            }
            None => return Err(refused(format!("graph {name} has a kind that never moves"))),
        }
        .map_err(|error| refused(error.to_string()))?;
        let residency = if record.bounded {
            Residency::Bounded
        } else {
            Residency::Resident
        };
        let tenant = super::runtime_tenant(&entry.tenant);
        let graph =
            CataloguedGraph::new(&layout, id.clone(), tenant, kind, residency, record.record)
                .map_err(|error| refused(error.to_string()))?
                .with_ownership(stamp(entry))
                .to_entry()
                .map_err(|error| refused(format!("graph {name}: {error}")))?;
        active.push(graph.graph_id.clone());
        graphs.push(graph);
        moved.push(id);
    }
    active.sort();
    let mut catalog = Catalog::from_parts(graphs, catalog.creations().to_vec())
        .map_err(|error| refused(error.to_string()))?;
    catalog
        .set_etcd_cluster_id(target.get())
        .map_err(|error| refused(error.to_string()))?;
    Ok(Change {
        catalog,
        active,
        quarantined,
        moved,
    })
}

/// Links the files of the move's copy of `id` into its graph directory,
/// which no catalog names yet: an earlier run's links are replaced. The
/// copy stays until the started server ends the move.
fn link(node: &Node, id: &GraphId) -> std::io::Result<()> {
    use crate::migration::destination::link_files;
    let dirs = DataLayout::new(&node.root).graph(id);
    if dirs.dir.exists() {
        std::fs::remove_dir_all(&dirs.dir)?;
    }
    dirs.create()?;
    let copy = copy_dir(&node.root, id.as_str());
    if copy.join(WAL_DIR).exists() {
        link_files(&copy.join(WAL_DIR), &dirs.wal)?;
    }
    link_files(&copy.join(SNAPSHOTS_DIR), &dirs.snapshots)
}

#[cfg(test)]
mod tests;
