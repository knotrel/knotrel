//! Recovery of planned moves after a restart ([ADR 0028] decision 6).
//!
//! A restarted node finds the moves it took part in, and resolves each with
//! the coordinator:
//!
//! - as a destination, every move it may have opened: those with an intent
//!   file or a copy in the migrations directory
//!   ([`super::transfer::intent_file`]). A move that did not commit is
//!   aborted and its copy deleted: a copy is never resumed. A committed move
//!   is installed from its published copy, unless the local catalog has the
//!   graph already, then claimed at e + 1 once the source's claim is gone
//!   ([`super::destination::recover`]);
//! - as a source, every catalogued local graph whose migration record names
//!   it: a move still copying is aborted, a cutover aborts once the bound
//!   passed again (unless the destination commits first), and after a
//!   commit the local copy is deleted once the destination claimed the
//!   graph ([`super::source::follow_recovered`]). A copy the previous
//!   process quarantined is deleted too when the record still holds that
//!   commit, once the same claim is made; any other record leaves it
//!   quarantined.
//!
//! Then each local graph is adopted ([`ClusterNode::adopt_read`], ADR 0026
//! decision 5), once its own move, if any, was read: the node claims it
//! again when the catalog names this node at the epoch recorded in the
//! local catalog, or one less, quarantines it when the catalog names
//! another owner or epoch (a committed move included) or has no entry for
//! it, and deletes it only when the catalog marks it for deletion on this
//! node ([ADR 0031] decision 4). A local graph without a
//! recorded epoch is not adopted: a destination's installed copy is claimed
//! by the move's recovery, and a graph the cluster catalog does not have is
//! reported and not served.
//!
//! A move whose outcome cannot be read yet, and an adoption that cannot be
//! settled yet (the previous claim is still alive, a move is in cutover),
//! are tried again in the next round, from [`RECOVER_EVERY`] up to
//! [`RECOVER_MAX`] apart, until
//! nothing is left.
//!
//! # Cost
//!
//! The first round reads one migration record per catalogued local graph and
//! one per move found as a destination; later rounds only those left. That is
//! O(graphs on this node) control plane reads, nothing proportional to the
//! cluster. The epochs a round claims are recorded in one publication of
//! the local catalog ([`ClusterNode::record_all`]), not one per graph: each
//! publication rewrites and syncs the whole catalog.
//!
//! [ADR 0028]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md
//! [ADR 0031]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0031-owner-loss-and-catalog-cleanup.md

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use knotrel_cluster::{MigrationState, SourceMove};
use knotrel_runtime::{GraphId, TenantId};
use knotrel_storage::catalog::{GraphLifecycle, OwnershipStamp};

use super::source::{bound, follow_recovered, warn_failed};
use super::transfer::{INTENT_SUFFIX, MIGRATIONS_DIR};
use crate::cluster::{Adoption, ClusterNode};
use crate::graphs::Graphs;
use crate::service::Service;

/// The pause between two rounds, and before the first while the node has no
/// lease yet.
const RECOVER_EVERY: Duration = Duration::from_millis(250);

/// The longest pause between two rounds: from [`RECOVER_EVERY`], each round
/// that leaves work doubles the pause up to this, so a move that keeps
/// failing is tried, and warned about, at most this often.
const RECOVER_MAX: Duration = Duration::from_secs(2);

/// The moves a restarted node still has to resolve.
#[derive(Debug, Default)]
pub(crate) struct Recovery {
    /// Catalogued local graphs whose record was not read yet, and whether
    /// each is a quarantined copy.
    sources: Vec<(GraphId, TenantId, bool)>,
    /// Moves to this node, by graph identifier, not resolved yet.
    destinations: BTreeSet<String>,
    /// Active local graphs not adopted yet, with their recorded epoch.
    adoptions: Vec<(GraphId, TenantId, Option<OwnershipStamp>)>,
}

impl Recovery {
    /// What a node restarted on the data directory of `graphs` has to
    /// resolve. Reads the local catalog and the migrations directory.
    pub(crate) fn scan(graphs: &Graphs) -> Self {
        let Some(data_dir) = &graphs.data_dir else {
            return Self::default();
        };
        let local = |graph: &knotrel_storage::catalog::CatalogGraph| {
            let tenant = graph
                .tenant_id
                .as_deref()
                .map_or(Ok(TenantId::local_default()), TenantId::new);
            Some((crate::graphs::graph_id(&graph.graph_id)?, tenant.ok()?))
        };
        let catalog = data_dir.catalog().snapshot();
        // Quarantined copies are not adopted: only a committed move of
        // theirs is read, which deletes them.
        let adoptions: Vec<_> = catalog
            .graphs()
            .filter(|graph| graph.lifecycle == GraphLifecycle::Active)
            .filter_map(|graph| {
                let (id, tenant) = local(graph)?;
                Some((id, tenant, graph.ownership.clone()))
            })
            .collect();
        let kept = catalog
            .graphs()
            .filter(|graph| graph.lifecycle == GraphLifecycle::Quarantined)
            .filter_map(|graph| local(graph).map(|(id, tenant)| (id, tenant, true)));
        Self {
            sources: adoptions
                .iter()
                .map(|(id, tenant, _)| (id.clone(), tenant.clone(), false))
                .chain(kept)
                .collect(),
            destinations: moves_in(data_dir.catalog().layout().root()),
            adoptions,
        }
    }

    /// Whether nothing is left to resolve.
    pub(crate) fn is_done(&self) -> bool {
        self.sources.is_empty() && self.destinations.is_empty() && self.adoptions.is_empty()
    }

    /// Whether every move was resolved; adoptions may be left.
    #[cfg(test)]
    pub(crate) fn moves_resolved(&self) -> bool {
        self.sources.is_empty() && self.destinations.is_empty()
    }

    /// Tries once to resolve every move left, on `service` with `graphs`,
    /// and returns whether nothing is left, which it then records on the
    /// node for `GET /ready/cluster` ([`ClusterNode::claims_settled`]). The
    /// node must hold a lease for a committed move to be claimed.
    pub(crate) async fn round(&mut self, service: &Service, graphs: &Graphs) -> bool {
        for (id, tenant, kept) in std::mem::take(&mut self.sources) {
            if !recover_source(service, &id, &tenant, kept).await {
                self.sources.push((id, tenant, kept));
            }
        }
        for name in std::mem::take(&mut self.destinations) {
            let id = crate::graphs::graph_id(&name).expect("scanned names are graph identifiers");
            if !super::destination::recover(service, graphs, id).await {
                self.destinations.insert(name);
            }
        }
        let cluster = service.cluster().expect("recovery runs in cluster mode");
        // Each catalog entry is read first, and the epochs the node claims
        // are recorded at once: one publication of the local catalog for
        // all the graphs, not one per graph.
        let mut read = Vec::with_capacity(self.adoptions.len());
        let mut epochs = Vec::new();
        for (id, tenant, _) in std::mem::take(&mut self.adoptions) {
            // As it is now: meanwhile the graph may have become a replica of
            // another node's, or been promoted here at a later epoch.
            let local = cluster.local_graph(id.as_str());
            let Some(local) = local.filter(|graph| graph.lifecycle == GraphLifecycle::Active)
            else {
                continue;
            };
            let stamp = local.ownership;
            // A graph whose move was not read yet waits for it.
            let pending = self.sources.iter().any(|(source, ..)| *source == id);
            let entry = match (&stamp, pending) {
                (Some(stamp), false) => {
                    let graph = crate::cluster::cluster_graph(&id);
                    let entry = cluster.entry(graph.clone()).await;
                    if let Ok(Some(entry)) = &entry
                        && let Some(epoch) = cluster.readoption_epoch(stamp, &entry.value)
                    {
                        epochs.push((tenant.clone(), graph, epoch));
                    }
                    Some(entry)
                }
                _ => None,
            };
            read.push((id, tenant, stamp, entry));
        }
        cluster.record_all(epochs).await;
        for (id, tenant, stamp, entry) in read {
            let adopted = match (stamp.as_ref(), entry) {
                (Some(stamp), Some(entry)) => {
                    adopt(service, graphs, &id, &tenant, Some((stamp, entry))).await
                }
                (None, _) => adopt(service, graphs, &id, &tenant, None).await,
                // A graph whose move was not read yet waits for it.
                (Some(_), None) => false,
            };
            if !adopted {
                self.adoptions.push((id, tenant, stamp));
            }
        }
        let done = self.is_done();
        if done {
            cluster.claims_settled();
        }
        done
    }
}

/// Starts recovering the moves of a restarted node in the background, in
/// cluster mode when the node runs background tasks inside a Tokio runtime.
/// The task waits for a lease, runs [`Recovery::round`] until nothing is
/// left, and ends early with the service.
pub(crate) fn start(service: &Service, graphs: &Arc<Graphs>) {
    let background = service.cluster().is_some_and(ClusterNode::runs_background);
    if !background {
        return;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let mut recovery = Recovery::scan(graphs);
    let (weak, graphs) = (service.downgrade(), Arc::clone(graphs));
    handle.spawn(async move {
        let mut pause = RECOVER_EVERY;
        while let Some(service) = weak.upgrade() {
            let ready = service.cluster().is_some_and(ClusterNode::has_valid_lease);
            if ready && recovery.round(&service, &graphs).await {
                return;
            }
            drop(service);
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(RECOVER_MAX);
        }
    });
}

/// Resolves the migration record of local graph `id`, if it names this
/// node as the source, and returns whether it was read. For a quarantined
/// copy (`kept`), only a record holding the commit is followed, which
/// deletes the copy; the record is not otherwise changed.
async fn recover_source(service: &Service, id: &GraphId, tenant: &TenantId, kept: bool) -> bool {
    let cluster = service.cluster().expect("recovery runs in cluster mode");
    if kept {
        let record = cluster
            .plane()
            .migration(crate::cluster::cluster_graph(id))
            .await;
        match record {
            Ok(Some(record))
                if record.value.source == *cluster.node_id()
                    && matches!(record.value.state, MigrationState::Committed { .. }) => {}
            Ok(_) => return true,
            Err(error) => {
                warn_failed(
                    id.as_str(),
                    "reading the move's record",
                    Err::<(), _>(error),
                );
                return false;
            }
        }
    }
    let recovered = SourceMove::recover(
        cluster.plane().as_ref(),
        crate::cluster::cluster_graph(id),
        cluster.node_id(),
        bound(cluster),
        cluster.now(),
    )
    .await;
    match recovered {
        Ok(found) => {
            if let Some(source) = found {
                follow_recovered(service, tenant.clone(), source).await;
            }
            true
        }
        Err(error) => {
            warn_failed(
                id.as_str(),
                "reading the move's record",
                Err::<(), _>(error),
            );
            false
        }
    }
}

/// A graph's catalog entry as read, or the error reading it.
type ReadEntry = Result<
    Option<knotrel_cluster::Versioned<knotrel_cluster::CatalogEntry>>,
    knotrel_cluster::ControlPlaneError,
>;

/// Adopts the local graph `id` of `tenant`, recorded with a stamp whose
/// catalog entry was read already (`stamped`, the stamp and the entry or
/// the error reading it; [`ClusterNode::adopt_read`]), and returns whether
/// that is settled.
async fn adopt(
    service: &Service,
    graphs: &Graphs,
    id: &GraphId,
    tenant: &TenantId,
    stamped: Option<(&OwnershipStamp, ReadEntry)>,
) -> bool {
    let cluster = service.cluster().expect("recovery runs in cluster mode");
    let graph = crate::cluster::cluster_graph(id);
    let Some((stamp, entry)) = stamped else {
        // Never claimed here: a move's installed copy (its recovery claims
        // it), or a graph created before the node joined a cluster.
        if let Ok(None) = cluster.entry(graph).await {
            tracing::warn!(graph = %id.as_str(), "the local graph is not in the cluster catalog; it is not served");
        }
        return true;
    };
    match cluster.adopt_read(tenant, &graph, stamp, entry).await {
        Adoption::Retry => false,
        Adoption::Deleting(entry) => {
            crate::graphs::complete_cluster_deletion(service, graphs, &entry).await;
            true
        }
        Adoption::Claimed(_) | Adoption::Quarantined | Adoption::Foreign => true,
    }
}

/// The graphs with an intent file or a copy in the migrations directory of
/// data directory `root`. Other names are ignored.
fn moves_in(root: &Path) -> BTreeSet<String> {
    let Ok(entries) = std::fs::read_dir(root.join(MIGRATIONS_DIR)) else {
        return BTreeSet::new();
    };
    entries
        .filter_map(|entry| {
            let name = entry.ok()?.file_name().into_string().ok()?;
            let id = name.strip_suffix(INTENT_SUFFIX).unwrap_or(&name);
            crate::graphs::graph_id(id).map(|_| id.to_owned())
        })
        .collect()
}

#[cfg(test)]
#[path = "recovery_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "adoption_tests.rs"]
mod adoption_tests;
