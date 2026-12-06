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
//!   commit the local copy is quarantined
//!   ([`super::source::follow_recovered`]).
//!
//! A move whose outcome cannot be read yet is tried again in the next round,
//! every [`RECOVER_EVERY`], until nothing is left.
//!
//! Recovery does not claim this node's own graphs again: a restarted node
//! holds no claim, and its graphs answer 503 `graph_owner_unavailable` until
//! the planned join and adoption (#161). A source therefore resumes no write
//! after an abort found here.
//!
//! # Cost
//!
//! The first round reads one migration record per catalogued local graph and
//! one per move found as a destination; later rounds only those left. That is
//! O(graphs on this node) control plane reads, nothing proportional to the
//! cluster.
//!
//! [ADR 0028]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use knotrel_cluster::SourceMove;
use knotrel_runtime::{GraphId, TenantId};

use super::source::{bound, follow_recovered, warn_failed};
use super::transfer::{INTENT_SUFFIX, MIGRATIONS_DIR};
use crate::cluster::ClusterNode;
use crate::graphs::Graphs;
use crate::service::Service;

/// The pause between two rounds, and before the first while the node has no
/// lease yet.
const RECOVER_EVERY: Duration = Duration::from_millis(250);

/// The moves a restarted node still has to resolve.
#[derive(Debug, Default)]
pub(crate) struct Recovery {
    /// Catalogued local graphs whose record was not read yet.
    sources: Vec<(GraphId, TenantId)>,
    /// Moves to this node, by graph identifier, not resolved yet.
    destinations: BTreeSet<String>,
}

impl Recovery {
    /// What a node restarted on the data directory of `graphs` has to
    /// resolve. Reads the local catalog and the migrations directory.
    pub(crate) fn scan(graphs: &Graphs) -> Self {
        let Some(data_dir) = &graphs.data_dir else {
            return Self::default();
        };
        let sources = data_dir
            .catalog()
            .snapshot()
            .graphs()
            .filter_map(|graph| {
                let tenant = graph
                    .tenant_id
                    .as_deref()
                    .map_or(Ok(TenantId::local_default()), TenantId::new);
                Some((crate::graphs::graph_id(&graph.graph_id)?, tenant.ok()?))
            })
            .collect();
        Self {
            sources,
            destinations: moves_in(data_dir.catalog().layout().root()),
        }
    }

    /// Whether nothing is left to resolve.
    pub(crate) fn is_done(&self) -> bool {
        self.sources.is_empty() && self.destinations.is_empty()
    }

    /// Tries once to resolve every move left, on `service` with `graphs`,
    /// and returns whether nothing is left. The node must hold a lease for
    /// a committed move to be claimed.
    pub(crate) async fn round(&mut self, service: &Service, graphs: &Graphs) -> bool {
        let cluster = service.cluster().expect("recovery runs in cluster mode");
        for (id, tenant) in std::mem::take(&mut self.sources) {
            if !recover_source(cluster, &id, &tenant).await {
                self.sources.push((id, tenant));
            }
        }
        for name in std::mem::take(&mut self.destinations) {
            let id = crate::graphs::graph_id(&name).expect("scanned names are graph identifiers");
            if !super::destination::recover(service, graphs, id).await {
                self.destinations.insert(name);
            }
        }
        self.is_done()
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
        while let Some(service) = weak.upgrade() {
            let ready = service.cluster().is_some_and(ClusterNode::has_valid_lease);
            if ready && recovery.round(&service, &graphs).await {
                return;
            }
            drop(service);
            tokio::time::sleep(RECOVER_EVERY).await;
        }
    });
}

/// Resolves the migration record of local graph `id`, if it names this
/// node as the source, and returns whether it was read.
async fn recover_source(cluster: &ClusterNode, id: &GraphId, tenant: &TenantId) -> bool {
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
                follow_recovered(cluster, tenant.clone(), source).await;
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
