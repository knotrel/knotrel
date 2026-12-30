//! Rebuilding the catalog on a new etcd (ADR 0053, #343): what each node's
//! data directory holds ([`NodeInventory`]), and which copy of each graph
//! becomes the graph again ([`plan`]).
//!
//! Nothing here reads a data directory or etcd. The server writes the
//! inventories (`knotrel-server cluster inventory`), and
//! `cluster rebuild-catalog` writes the plan to etcd
//! (`etcd::layout2::upgrade::rebuild`).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use ring::digest::{Context, SHA256, digest};
use serde::{Deserialize, Serialize};

use crate::error::ControlPlaneError;
use crate::ids::{ClusterNodeId, Epoch, EtcdClusterId, GraphId, TenantId};
use crate::model::{CatalogEntry, GraphState, MAX_RECORD_BYTES};
use crate::plane::ControlPlaneResult;

/// The version of the inventory format this release writes and reads.
const VERSION: u32 = 1;

/// What starts the last line of an inventory.
const TRAILER: &str = "sha256: ";

/// The state of a copy in its node's data directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InventoryState {
    /// The node serves the graph, or would after a restart.
    Active,
    /// Kept without being served (ADR 0026 decision 5).
    Quarantined,
    /// Its deletion was recorded; its files may be partly gone.
    Deleting,
    /// Received by a planned move that did not finish here.
    Moving,
}

impl InventoryState {
    /// The state's name in an inventory and in the tool's output.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Quarantined => "quarantined",
            Self::Deleting => "deleting",
            Self::Moving => "moving",
        }
    }
}

/// How far a copy's content reaches. A durable graph's is its log position
/// (generation 0), which compares between copies. A `source_managed`
/// graph's is its snapshot's generation, then its state version: a restart
/// counts both anew, so between two copies a higher one is a warning, not a
/// proof, that it is newer. Whichever is chosen, the graph is not ready until
/// its feeder synchronized it with the source again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct CopyPosition {
    /// The generation of a `source_managed` graph; 0 for a durable one.
    pub generation: u64,
    /// The log position, or the state version within the generation.
    pub position: u64,
}

impl fmt::Display for CopyPosition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.generation == 0 {
            write!(f, "{}", self.position)
        } else {
            write!(f, "{}.{}", self.generation, self.position)
        }
    }
}

/// What verifying a copy's files found.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CopyContent {
    /// The files verify, up to this position.
    Verified(CopyPosition),
    /// The files do not verify: why.
    Unusable(String),
    /// The graph keeps no files.
    None,
}

/// One copy of a graph in a node's data directory.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InventoryCopy {
    /// The graph.
    pub graph: GraphId,
    /// The tenant that owns it.
    pub tenant: TenantId,
    /// The graph's record as a catalog entry stores it
    /// ([`CatalogEntry::record`]).
    pub record: String,
    /// The graph's creation time, in milliseconds since the Unix epoch.
    pub created_at_ms: u64,
    /// The copy's state.
    pub state: InventoryState,
    /// The node and epoch of the newest claim recorded with the copy.
    pub claim: Option<(ClusterNodeId, Epoch)>,
    /// What verifying its files found.
    pub content: CopyContent,
}

/// What a node's data directory holds (ADR 0053 decision 2). It contains no
/// time and no path, so an unchanged directory always gives the same bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeInventory {
    /// The node.
    pub node: ClusterNodeId,
    /// The etcd cluster recorded in the directory; `None` when the node
    /// never joined one.
    pub etcd_cluster: Option<EtcdClusterId>,
    /// Every copy, in graph order.
    pub copies: Vec<InventoryCopy>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CopyDoc {
    graph: String,
    tenant: Option<String>,
    record: String,
    created_at_ms: u64,
    state: InventoryState,
    claimed_by: Option<String>,
    epoch: Option<u64>,
    content: CopyContent,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct InventoryDoc {
    knotrel_inventory: u32,
    node: String,
    etcd_cluster: Option<String>,
    copies: Vec<CopyDoc>,
}

fn hex(bytes: &[u8]) -> String {
    crate::etcd::codec::hex(bytes)
}

fn invalid(message: impl Into<String>) -> ControlPlaneError {
    ControlPlaneError::Invalid(message.into())
}

impl NodeInventory {
    /// The inventory's file: a JSON document, then a line with its SHA-256.
    pub fn encode(&self) -> String {
        let doc = InventoryDoc {
            knotrel_inventory: VERSION,
            node: self.node.as_str().to_owned(),
            etcd_cluster: self.etcd_cluster.map(|id| id.to_string()),
            copies: self
                .copies
                .iter()
                .map(|copy| CopyDoc {
                    graph: copy.graph.as_str().to_owned(),
                    tenant: copy.tenant.name().map(str::to_owned),
                    record: copy.record.clone(),
                    created_at_ms: copy.created_at_ms,
                    state: copy.state,
                    claimed_by: copy
                        .claim
                        .as_ref()
                        .map(|(node, _)| node.as_str().to_owned()),
                    epoch: copy.claim.as_ref().map(|(_, epoch)| epoch.get()),
                    content: copy.content.clone(),
                })
                .collect(),
        };
        let mut text = serde_json::to_string_pretty(&doc).expect("an inventory always encodes");
        text.push('\n');
        let sum = hex(digest(&SHA256, text.as_bytes()).as_ref());
        text.push_str(TRAILER);
        text.push_str(&sum);
        text.push('\n');
        text
    }

    /// The SHA-256 the file of [`Self::encode`] ends with, in lowercase
    /// hexadecimal.
    pub fn digest(&self) -> String {
        let text = self.encode();
        text.trim_end()
            .rsplit(TRAILER)
            .next()
            .unwrap_or_default()
            .to_owned()
    }

    /// Reads the file [`Self::encode`] wrote.
    ///
    /// # Errors
    ///
    /// [`ControlPlaneError::Invalid`] when the text is not a complete,
    /// unchanged inventory of a version this release reads.
    pub fn parse(text: &str) -> ControlPlaneResult<Self> {
        let (body, sum) = text
            .strip_suffix('\n')
            .and_then(|text| text.rsplit_once('\n'))
            .and_then(|(body, last)| Some((body, last.strip_prefix(TRAILER)?)))
            .ok_or_else(|| invalid("the inventory is incomplete: it has no checksum line"))?;
        let body = format!("{body}\n");
        if hex(digest(&SHA256, body.as_bytes()).as_ref()) != sum {
            return Err(invalid("the inventory was changed: its checksum is wrong"));
        }
        let bad = |what: &str| invalid(format!("the inventory does not decode: {what}"));
        let version = serde_json::from_str::<serde_json::Value>(&body)
            .ok()
            .and_then(|doc| doc.get("knotrel_inventory")?.as_u64())
            .ok_or_else(|| bad("it is no inventory"))?;
        if version != u64::from(VERSION) {
            return Err(invalid(format!(
                "the inventory has version {version}; this release reads version {VERSION}"
            )));
        }
        let doc: InventoryDoc =
            serde_json::from_str(&body).map_err(|error| bad(&error.to_string()))?;
        let etcd_cluster = match doc.etcd_cluster {
            None => None,
            Some(text) => Some(
                u64::from_str_radix(&text, 16)
                    .ok()
                    .and_then(EtcdClusterId::new)
                    .ok_or_else(|| bad("the etcd cluster ID"))?,
            ),
        };
        let mut copies: Vec<InventoryCopy> = Vec::with_capacity(doc.copies.len());
        for copy in doc.copies {
            let claim = match (copy.claimed_by, copy.epoch) {
                (None, None) => None,
                (Some(node), Some(epoch)) => Some((ClusterNodeId::new(node)?, Epoch::new(epoch))),
                _ => return Err(bad("a claim without its node or epoch")),
            };
            if copy.record.len() > MAX_RECORD_BYTES {
                return Err(bad("a record is too long"));
            }
            let graph = GraphId::new(copy.graph)?;
            if copies.last().is_some_and(|last| last.graph >= graph) {
                return Err(bad("its copies are not in graph order"));
            }
            copies.push(InventoryCopy {
                graph,
                tenant: match copy.tenant {
                    None => TenantId::local_default(),
                    Some(name) => TenantId::named(name)?,
                },
                record: copy.record,
                created_at_ms: copy.created_at_ms,
                state: copy.state,
                claim,
                content: copy.content,
            });
        }
        Ok(Self {
            node: ClusterNodeId::new(doc.node)?,
            etcd_cluster,
            copies,
        })
    }
}

// ----- The plan -----------------------------------------------------------------

/// What the operator says about the nodes and the graphs.
#[derive(Clone, Debug, Default)]
pub(crate) struct Decisions {
    /// Every node of the old cluster.
    pub(crate) nodes: BTreeSet<ClusterNodeId>,
    /// Nodes that cannot give an inventory.
    pub(crate) without: BTreeSet<ClusterNodeId>,
    /// Nodes whose data directory was lost and replaced.
    pub(crate) disk_lost: BTreeSet<ClusterNodeId>,
    /// Graphs with the node whose copy to take, or `None` to leave out.
    pub(crate) graphs: BTreeMap<GraphId, Option<ClusterNodeId>>,
}

/// A graph the rebuilt catalog holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Planned {
    pub(crate) entry: CatalogEntry,
    pub(crate) position: CopyPosition,
    /// The operator picked the copy.
    pub(crate) by_operator: bool,
}

/// A graph the operator must decide.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Undecided {
    pub(crate) reason: String,
    /// Each copy, described for the operator.
    pub(crate) copies: Vec<String>,
}

/// What a rebuild writes (ADR 0053 decisions 3 to 5).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Plan {
    pub(crate) old_cluster: EtcdClusterId,
    /// Every node of the old cluster with its inventory's digest, `None`
    /// for one left out.
    pub(crate) nodes: BTreeMap<ClusterNodeId, Option<String>>,
    pub(crate) graphs: BTreeMap<GraphId, Planned>,
    pub(crate) undecided: BTreeMap<GraphId, Undecided>,
    /// Graphs the operator left out.
    pub(crate) left_out: BTreeSet<GraphId>,
    /// Graphs that keep no files: their users create them again.
    pub(crate) without_files: BTreeSet<GraphId>,
}

impl Plan {
    /// The SHA-256 that identifies the plan: the nodes, their inventories
    /// and every decision, so an interrupted rebuild is completed only by
    /// the same one.
    pub(crate) fn digest(&self) -> String {
        let mut c = Context::new(&SHA256);
        let mut put = |text: &str| {
            c.update(&(text.len() as u64).to_be_bytes());
            c.update(text.as_bytes());
        };
        put("knotrel/v1/rebuild-plan");
        put(&self.old_cluster.to_string());
        for (node, inventory) in &self.nodes {
            put("node");
            put(node.as_str());
            put(inventory.as_deref().unwrap_or("without"));
        }
        for (graph, planned) in &self.graphs {
            put("graph");
            put(graph.as_str());
            put(planned.entry.owner.as_str());
            put(&planned.entry.epoch.to_string());
        }
        for graph in &self.left_out {
            put("left out");
            put(graph.as_str());
        }
        hex(c.finish().as_ref())
    }
}

type Held<'a> = (&'a ClusterNodeId, &'a InventoryCopy);

fn describe((node, copy): Held<'_>) -> String {
    let claim = copy.claim.as_ref().map_or_else(
        || "no recorded claim".to_owned(),
        |(by, epoch)| format!("epoch {epoch} recorded by {by}"),
    );
    let content = match &copy.content {
        CopyContent::Verified(position) => format!("position {position}"),
        CopyContent::Unusable(why) => format!("unusable: {}", why.escape_debug()),
        CopyContent::None => "no files".to_owned(),
    };
    format!("on {node}: {}, {claim}, {content}", copy.state.as_str())
}

fn epoch_of(copy: &InventoryCopy) -> Epoch {
    copy.claim.as_ref().map_or(Epoch::ZERO, |(_, epoch)| *epoch)
}

/// The copy that wins without the operator, or why none does (ADR 0053
/// decision 3). `copies` is not empty.
fn choose<'a>(copies: &[Held<'a>]) -> Result<(Held<'a>, CopyPosition), String> {
    let top = copies
        .iter()
        .map(|(_, copy)| epoch_of(copy))
        .max()
        .unwrap_or(Epoch::ZERO);
    let mut best = copies.iter().filter(|(_, copy)| epoch_of(copy) == top);
    let (Some(&(node, copy)), None) = (best.next(), best.next()) else {
        return Err(format!("more than one copy at the highest epoch, {top}"));
    };
    match copy.state {
        InventoryState::Active => {}
        InventoryState::Quarantined => return Err("the best copy is quarantined".into()),
        InventoryState::Deleting => return Err("the best copy is being deleted".into()),
        InventoryState::Moving => return Err("only an unfinished move's copy is left".into()),
    }
    match &copy.claim {
        None => return Err("the best copy has no recorded claim".into()),
        Some((by, _)) if by != node => {
            return Err(format!("the best copy was recorded by another node, {by}"));
        }
        Some(_) => {}
    }
    let CopyContent::Verified(position) = copy.content else {
        return Err("the best copy does not verify".into());
    };
    for (other, copy) in copies {
        match &copy.content {
            CopyContent::Verified(found) if *found > position => {
                return Err(format!(
                    "the copy on {other} has an older epoch and a higher position"
                ));
            }
            // A deletion removes files: a damaged copy says nothing then.
            CopyContent::Unusable(_) if copy.state != InventoryState::Deleting => {
                return Err(format!(
                    "the copy on {other} does not verify, so it may be newer"
                ));
            }
            _ => {}
        }
    }
    Ok(((node, copy), position))
}

/// The copy the operator picked, checked.
fn picked<'a>(
    graph: &GraphId,
    node: &ClusterNodeId,
    copies: &[Held<'a>],
) -> ControlPlaneResult<(Held<'a>, CopyPosition)> {
    let Some(&held) = copies.iter().find(|(at, _)| *at == node) else {
        return Err(invalid(format!("node {node} has no copy of graph {graph}")));
    };
    match (&held.1.content, held.1.state) {
        (_, InventoryState::Deleting) => Err(invalid(format!(
            "the copy of graph {graph} on {node} is being deleted: pick another one or leave \
             the graph out"
        ))),
        (CopyContent::Verified(position), _) => Ok((held, *position)),
        _ => Err(invalid(format!(
            "the copy of graph {graph} on {node} does not verify: pick another one or leave \
             the graph out"
        ))),
    }
}

/// The nodes of the plan, with their inventories' digests, and the etcd
/// cluster the inventories name.
fn check_nodes(
    inventories: &[NodeInventory],
    decisions: &Decisions,
) -> ControlPlaneResult<(EtcdClusterId, BTreeMap<ClusterNodeId, Option<String>>)> {
    let mut nodes: BTreeMap<ClusterNodeId, Option<String>> = BTreeMap::new();
    let mut cluster: Option<(EtcdClusterId, &ClusterNodeId)> = None;
    for inventory in inventories {
        let node = &inventory.node;
        if !decisions.nodes.contains(node) {
            return Err(invalid(format!(
                "node {node} has an inventory and is not in --nodes"
            )));
        }
        if decisions.without.contains(node) {
            return Err(invalid(format!(
                "node {node} has an inventory and is in --without"
            )));
        }
        if nodes
            .insert(node.clone(), Some(inventory.digest()))
            .is_some()
        {
            return Err(invalid(format!("node {node} has two inventories")));
        }
        match (inventory.etcd_cluster, cluster) {
            (None, _) if decisions.disk_lost.contains(node) && inventory.copies.is_empty() => {}
            (None, _) => {
                return Err(invalid(format!(
                    "the data directory of node {node} never joined an etcd cluster: if it \
                     replaced a lost one, say so with --disk-lost {node}"
                )));
            }
            (Some(id), None) => cluster = Some((id, node)),
            (Some(id), Some((other, by))) if id != other => {
                return Err(invalid(format!(
                    "the inventories name different etcd clusters: {other} on {by}, {id} on {node}"
                )));
            }
            _ => {}
        }
        for copy in &inventory.copies {
            if let Some((by, _)) = &copy.claim
                && !decisions.nodes.contains(by)
            {
                return Err(invalid(format!(
                    "node {by} recorded a claim on graph {} and is not in --nodes: list every \
                     node of the old cluster",
                    copy.graph
                )));
            }
        }
    }
    for node in decisions.without.iter().chain(&decisions.disk_lost) {
        if !decisions.nodes.contains(node) {
            return Err(invalid(format!("node {node} is not in --nodes")));
        }
    }
    for node in &decisions.nodes {
        if decisions.without.contains(node) {
            nodes.insert(node.clone(), None);
        } else if !nodes.contains_key(node) {
            return Err(invalid(format!(
                "node {node} has no inventory: it may hold the newest copy of a graph. Give its \
                 inventory, or --without {node} with --accept-data-loss"
            )));
        }
    }
    let (cluster, _) =
        cluster.ok_or_else(|| invalid("no inventory names the etcd cluster that was lost"))?;
    Ok((cluster, nodes))
}

/// Decides the owner of every graph (ADR 0053 decisions 3 and 4). Graphs
/// the operator must decide are in [`Plan::undecided`]. Cost:
/// O(copies · log copies).
///
/// # Errors
///
/// [`ControlPlaneError::Invalid`] when a node is not accounted for, the
/// inventories do not belong together, or a decision names a graph or a
/// copy that does not exist or cannot be used.
pub(crate) fn plan(
    inventories: &[NodeInventory],
    decisions: &Decisions,
) -> ControlPlaneResult<Plan> {
    let (old_cluster, nodes) = check_nodes(inventories, decisions)?;
    let mut copies: BTreeMap<&GraphId, Vec<Held<'_>>> = BTreeMap::new();
    let mut without_files = BTreeSet::new();
    for inventory in inventories {
        for copy in &inventory.copies {
            if copy.content == CopyContent::None {
                without_files.insert(copy.graph.clone());
            } else {
                let held = (&inventory.node, copy);
                copies.entry(&copy.graph).or_default().push(held);
            }
        }
    }
    without_files.retain(|graph| !copies.contains_key(graph));
    if let Some(graph) = decisions.graphs.keys().find(|g| !copies.contains_key(g)) {
        return Err(invalid(format!(
            "no inventory has a copy with files of graph {graph}"
        )));
    }
    let mut plan = Plan {
        old_cluster,
        nodes,
        graphs: BTreeMap::new(),
        undecided: BTreeMap::new(),
        left_out: BTreeSet::new(),
        without_files,
    };
    for (graph, mut copies) in copies {
        copies.sort_by_key(|(node, _)| *node);
        let chosen = match decisions.graphs.get(graph) {
            Some(None) => {
                plan.left_out.insert(graph.clone());
                continue;
            }
            Some(Some(node)) => Ok(picked(graph, node, &copies)?),
            None => choose(&copies),
        };
        match chosen {
            Ok(((owner, copy), position)) => {
                // A move's copy has no record of its own: the newest
                // catalogued copy's describes the graph better.
                let described = copies
                    .iter()
                    .map(|(_, copy)| *copy)
                    .filter(|copy| copy.state != InventoryState::Moving)
                    .max_by_key(|copy| epoch_of(copy))
                    .filter(|_| copy.state == InventoryState::Moving)
                    .unwrap_or(copy);
                let epoch = copies.iter().map(|(_, copy)| epoch_of(copy)).max();
                let entry = CatalogEntry {
                    graph: graph.clone(),
                    tenant: described.tenant.clone(),
                    record: described.record.clone(),
                    owner: owner.clone(),
                    epoch: epoch.unwrap_or(Epoch::ZERO).max(Epoch::new(1)),
                    state: GraphState::Active,
                    created_at_ms: described.created_at_ms,
                    replica_set: None,
                };
                let by_operator = decisions.graphs.contains_key(graph);
                plan.graphs.insert(
                    graph.clone(),
                    Planned {
                        entry,
                        position,
                        by_operator,
                    },
                );
            }
            Err(reason) => {
                let copies = copies.into_iter().map(describe).collect();
                plan.undecided
                    .insert(graph.clone(), Undecided { reason, copies });
            }
        }
    }
    Ok(plan)
}

#[cfg(test)]
#[path = "rebuild_tests.rs"]
mod tests;
