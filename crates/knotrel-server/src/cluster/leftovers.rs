//! Removal of the `standalone` graphs a restart lost ([ADR 0031] decision
//! 5).
//!
//! The content of a `standalone` graph lives in its owner's process only,
//! and nothing in the owner's data directory records the graph. When the
//! owner restarts, the graph is gone but its catalog entry still names the
//! node. Once a started node has a lease, [`Leftovers`] reads the whole
//! catalog once, every tenant's entries, and removes each entry an earlier
//! process of this node left behind.
//!
//! # What is a leftover
//!
//! An entry is left behind by an earlier process when all of these hold:
//!
//! - it names this node as the owner;
//! - its record says mode `standalone`, persistence `none`. A record this
//!   release cannot read is left alone;
//! - it is not a creation that nobody claimed yet (`loading` at epoch 0):
//!   the creation path finishes or abandons those
//!   ([`crate::graphs::finish_cluster_creation`]);
//! - this process never claimed it ([`ClusterNode::recorded`]) and has no
//!   such graph. A creation records its claim before it sends it, and a
//!   lost lease drops the claims but not their record, so neither a graph
//!   being created here nor one waiting to be claimed again is a leftover.
//!   The record is read after the catalog, so a graph created meanwhile is
//!   not mistaken for one.
//!
//! One complete reading is enough: an entry created later is this
//! process's own.
//!
//! # How it is removed
//!
//! With the transitions of any owner: the node claims the graph at the next
//! epoch, marks its entry `deleting` and removes it with the claim, as
//! `DELETE /v1/graphs/{graph_id}` does. The claim requires the epoch that
//! was read, the marking requires the revision read after the claim, and
//! the removal the revision of the marking, so an entry that changed in
//! between is read again instead of removed. On control-plane layout 2 each
//! step writes only this node's keys, and the removal leaves the tombstone
//! of ADR 0045 decision 6.
//!
//! A step that fails, or whose outcome is unknown, is settled by the next
//! round, which reads the entry again: it finds the claim already this
//! node's, the entry already `deleting`, or no entry. After a crash the
//! next process finds the entry again, or `deleting`, and ends the removal.
//!
//! A graph with an unfinished move is left to the move: the entry is read
//! again in later rounds, and removed if the move ended without the graph
//! leaving this node. `standalone` graphs cannot move, so this is a
//! safeguard.
//!
//! The rounds run in a task of their own: joining, recovery and
//! `GET /ready/cluster` do not wait for them.
//!
//! # Cost
//!
//! O(graphs in the cluster) entries read once per start, in pages of
//! [`PAGE`]; then a few control-plane requests per leftover.
//!
//! [ADR 0031]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0031-owner-loss-and-catalog-cleanup.md

use std::time::Duration;

use knotrel_cluster::{
    CatalogEntry, Conflict, ControlPlaneError, Epoch, GraphId, GraphState, MigrationState,
    MoveRequestState,
};

use super::ClusterNode;
use crate::ServerMode;
use crate::service::Service;

/// The entries read per page.
const PAGE: usize = 500;

/// The pause before the first round while the node has no lease yet, and
/// after the first round that leaves work.
const RETRY_EVERY: Duration = Duration::from_millis(250);

/// The longest pause between two rounds: each round that leaves work
/// doubles the pause up to this.
const RETRY_MAX: Duration = Duration::from_secs(30);

/// How far the reading of the catalog got.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Scan {
    /// The next page starts after this graph (at the beginning if `None`).
    After(Option<GraphId>),
    /// Every page was read.
    Done,
}

/// The `standalone` graphs of earlier processes of this node still to be
/// removed from the catalog.
#[derive(Debug)]
pub(crate) struct Leftovers {
    scan: Scan,
    page: usize,
    /// Leftovers found and not settled yet.
    found: Vec<GraphId>,
}

impl Leftovers {
    /// Nothing read yet.
    pub(crate) fn new() -> Self {
        Self {
            scan: Scan::After(None),
            page: PAGE,
            found: Vec::new(),
        }
    }

    /// Reads what is left of the catalog, then tries once to remove each
    /// leftover, and returns whether nothing is left. The node must hold a
    /// lease. A failure leaves the rest of the reading, or that one
    /// leftover, to the next round.
    pub(crate) async fn round(&mut self, service: &Service) -> bool {
        let cluster = service.cluster().expect("leftovers are of a cluster node");
        while let Scan::After(after) = &self.scan {
            let page = match cluster.plane().all_graphs(after.clone(), self.page).await {
                Ok(page) => page,
                Err(error) => {
                    tracing::debug!(%error, "the catalog cannot be read for lost standalone graphs");
                    break;
                }
            };
            // This process's own graphs are looked up after the page was
            // read (see the module documentation).
            let found = page.entries.into_iter().map(|entry| entry.value);
            self.found.extend(
                found
                    .filter(|entry| {
                        is_leftover(cluster, entry) && !cluster.recorded(entry.graph.as_str())
                    })
                    .map(|entry| entry.graph),
            );
            self.scan = page
                .next_after
                .map_or(Scan::Done, |last| Scan::After(Some(last)));
        }
        for graph in std::mem::take(&mut self.found) {
            match settle(service, cluster, &graph).await {
                Ok(true) => {}
                Ok(false) => self.found.push(graph),
                Err(error) => {
                    tracing::debug!(%graph, %error, "removing a lost standalone graph is tried again");
                    self.found.push(graph);
                }
            }
        }
        self.scan == Scan::Done && self.found.is_empty()
    }
}

/// Starts removing the leftovers of `service`'s node in the background, in
/// cluster mode when the node runs background tasks inside a Tokio runtime.
/// The task waits for a lease, runs [`Leftovers::round`] until nothing is
/// left, and ends early with the service.
pub(crate) fn start(service: &Service) {
    let background = service.cluster().is_some_and(ClusterNode::runs_background);
    if !background {
        return;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let weak = service.downgrade();
    handle.spawn(async move {
        let mut leftovers = Leftovers::new();
        let mut pause = RETRY_EVERY;
        while let Some(service) = weak.upgrade() {
            let ready = service.cluster().is_some_and(ClusterNode::has_valid_lease);
            if ready && leftovers.round(&service).await {
                return;
            }
            drop(service);
            tokio::time::sleep(pause).await;
            if ready {
                pause = (pause * 2).min(RETRY_MAX);
            }
        }
    });
}

/// Whether `entry` is a claimed `standalone` graph of this node: a leftover
/// unless it is this process's.
fn is_leftover(cluster: &ClusterNode, entry: &CatalogEntry) -> bool {
    let unclaimed_creation = entry.state == GraphState::Loading && entry.epoch == Epoch::ZERO;
    cluster.owns_entry(entry)
        && !unclaimed_creation
        && super::decode_record(&entry.record).is_some_and(|decoded| {
            decoded.record.mode() == Some(ServerMode::Standalone.as_str())
                && decoded.record.persistence() == Some("none")
        })
}

/// Whether a move of `entry`'s graph is unfinished: requested, under way,
/// or committed to this node, which has not claimed the graph yet.
async fn moving(cluster: &ClusterNode, entry: &CatalogEntry) -> Result<bool, ControlPlaneError> {
    let record = cluster.plane().migration(entry.graph.clone()).await?;
    let open = record.is_some_and(|record| match record.value.state {
        MigrationState::Copying | MigrationState::Cutover { .. } => true,
        MigrationState::Committed { .. } => entry.epoch <= record.value.epoch,
        MigrationState::Aborted => false,
    });
    if open {
        return Ok(true);
    }
    let request = cluster.plane().move_request(entry.graph.clone()).await?;
    Ok(request.is_some_and(|request| request.value.state == MoveRequestState::Pending))
}

/// Takes the leftover `graph` as far as it goes now; whether it is settled:
/// removed, or no longer a leftover.
///
/// # Errors
///
/// The control plane's error; the next round reads the entry again.
async fn settle(
    service: &Service,
    cluster: &ClusterNode,
    graph: &GraphId,
) -> Result<bool, ControlPlaneError> {
    let Some(entry) = current(service, cluster, graph).await? else {
        return Ok(true);
    };
    if entry.value.state == GraphState::Deleting {
        return remove(cluster, graph, entry.revision).await;
    }
    if moving(cluster, &entry.value).await? {
        tracing::debug!(%graph, "a lost standalone graph has an unfinished move; left to the move");
        return Ok(false);
    }
    let tenant = super::runtime_tenant(&entry.value.tenant);
    match cluster.claim(&tenant, graph, entry.value.epoch).await {
        Ok(_) => {}
        // An earlier round's claim. A claim naming this node is always of
        // this process: the node registered only once the lease of the
        // earlier process, and its claims with it, had ended.
        Err(ControlPlaneError::Conflict(Conflict::ClaimHeld { owner, .. }))
            if owner == *cluster.node_id() => {}
        Err(error) => return Err(error),
    }
    let Some(entry) = current(service, cluster, graph).await? else {
        return Ok(true);
    };
    let marked = cluster.mark_deleting(graph.clone(), entry.revision).await?;
    remove(cluster, graph, marked.revision).await
}

/// `graph`'s entry, if it still is a leftover; otherwise forgets the claim
/// an earlier round may have made.
async fn current(
    service: &Service,
    cluster: &ClusterNode,
    graph: &GraphId,
) -> Result<Option<knotrel_cluster::Versioned<CatalogEntry>>, ControlPlaneError> {
    let entry = cluster.entry(graph.clone()).await?;
    let served = |entry: &CatalogEntry| {
        let tenant = super::runtime_tenant(&entry.tenant);
        crate::graphs::graph_id(graph.as_str())
            .is_some_and(|id| service.runtime().get(&tenant, &id).is_ok())
    };
    // Never expected: identifiers are not reused.
    if entry.as_ref().is_some_and(|entry| served(&entry.value)) {
        return Ok(None);
    }
    let entry = entry.filter(|entry| is_leftover(cluster, &entry.value));
    if entry.is_none() {
        cluster.forget(graph.as_str());
    }
    Ok(entry)
}

/// Removes the entry marked `deleting` at `revision`, with this node's
/// claim. The deletion task may have removed it first.
async fn remove(
    cluster: &ClusterNode,
    graph: &GraphId,
    revision: knotrel_cluster::Revision,
) -> Result<bool, ControlPlaneError> {
    match cluster.remove(graph.clone(), revision).await {
        Ok(()) | Err(ControlPlaneError::Conflict(Conflict::GraphNotFound)) => {
            cluster.forget(graph.as_str());
            tracing::info!(
                event = "graph_deleted",
                graph_id = graph.as_str(),
                "a standalone graph lost in a restart is removed from the catalog"
            );
            Ok(true)
        }
        Err(error) => Err(error),
    }
}

#[cfg(test)]
#[path = "leftovers_tests.rs"]
mod tests;
