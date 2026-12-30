//! The replicas on drained nodes ([ADR 0041] decision 9): the leader puts
//! another node in the place of each, and removes the drained one only once
//! every replica that stays is in sync, so a drain never lowers the number of
//! copies in sync.
//!
//! A node that leaves is written to the catalog together with its replacement
//! ([`ReplicaSet::leaving`]), so any later leader goes on from there.
//!
//! [ADR 0041]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0041-replica-lifecycle-and-placement.md

use std::collections::{BTreeSet, HashSet};
use std::sync::Arc;
use std::time::Duration;

use knotrel_cluster::{ClusterNodeId, GraphId, GraphState as CatalogState, ReplicaSet};

use super::members::take_in;
use super::serve::Led;
use super::setting::{self, Refused, kept, place};
use crate::cluster::ClusterNode;
use crate::service::Service;

/// The pause between two rounds.
const EVERY: Duration = Duration::from_secs(5);

/// Starts replacing the replicas on drained nodes, in cluster mode with
/// background tasks.
pub(crate) fn start(service: &Service) {
    if !service.cluster().is_some_and(ClusterNode::runs_background) {
        return;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let weak = service.downgrade();
    handle.spawn(async move {
        // The graphs whose replicas cannot be replaced, reported once.
        let mut stuck = HashSet::new();
        while let Some(service) = weak.upgrade() {
            round(&service, &mut stuck).await;
            drop(service);
            tokio::time::sleep(EVERY).await;
        }
    });
}

/// Replaces what it can on the graphs that this node leads. Without one, it
/// reads nothing.
pub(super) async fn round(service: &Service, stuck: &mut HashSet<GraphId>) {
    let cluster = service.cluster().expect("only a cluster has replicas");
    let led = cluster.leading().led();
    stuck.retain(|graph| led.iter().any(|(led, _)| led == graph));
    if led.is_empty() || !cluster.has_valid_lease() {
        return;
    }
    let draining: BTreeSet<_> = match cluster.draining().await {
        Ok(draining) => draining.into_iter().collect(),
        Err(error) => {
            tracing::debug!(%error, "the drains cannot be read");
            return;
        }
    };
    for (graph, led) in led {
        if led.leaving().is_empty() && led.replicas().is_disjoint(&draining) {
            stuck.remove(&graph);
            continue;
        }
        match replace(service, cluster, &graph, &led, &draining).await {
            Ok(()) => {
                stuck.remove(&graph);
            }
            Err(Refused::NoPlace(reason)) => {
                if stuck.insert(graph.clone()) {
                    tracing::warn!(
                        graph_id = graph.as_str(),
                        %reason,
                        "a replica stays on a node that is being drained"
                    );
                }
            }
            // Changed, moving, or without etcd: the next round looks again.
            Err(reason) => {
                tracing::debug!(
                    graph_id = graph.as_str(),
                    ?reason,
                    "no replica was replaced"
                );
            }
        }
    }
}

async fn replace(
    service: &Service,
    cluster: &ClusterNode,
    graph: &GraphId,
    led: &Arc<Led>,
    draining: &BTreeSet<ClusterNodeId>,
) -> Result<(), Refused> {
    let _one = cluster.leading().setting().await;
    let _turn = led.change().await;
    if !cluster.leading().leads_through(graph, led) {
        return Err(Refused::NotOwner);
    }
    let entry = cluster.entry(graph.clone()).await?;
    let entry = entry.ok_or(Refused::NotFound)?;
    let ours = cluster.owns_entry(&entry.value) && entry.value.epoch == led.commits().epoch();
    if !ours || entry.value.state != CatalogState::Active {
        return Err(Refused::NotOwner);
    }
    let Some(before) = entry.value.replica_set.clone() else {
        return Ok(());
    };
    let mut set = without_replaced(before.clone());
    let stay = kept(&set);
    let going: BTreeSet<_> = stay.intersection(draining).cloned().collect();
    let mut placed = Ok(());
    if !going.is_empty() {
        let nodes = cluster.plane().nodes().await?;
        let stay = &stay - &going;
        let passed: Vec<_> = draining.union(&set.leaving).cloned().collect();
        match place(
            service,
            cluster,
            &entry.value,
            &stay,
            going.len(),
            &nodes,
            &passed,
        ) {
            Ok(new) => {
                set.leaving.extend(going);
                set.replicas.extend(new);
            }
            Err(reason) => placed = Err(Refused::NoPlace(reason)),
        }
    }
    if set != before {
        set.epoch = entry.value.epoch;
        let written = setting::write(cluster, &entry, Some(set)).await?;
        setting::audited(cluster, &written, Some(&before));
        take_in(led, &written).await;
    }
    placed
}

/// `set` without the nodes that leave, once every other replica is in sync.
fn without_replaced(mut set: ReplicaSet) -> ReplicaSet {
    if kept(&set).is_subset(&set.in_sync) {
        for node in std::mem::take(&mut set.leaving) {
            set.replicas.remove(&node);
            set.in_sync.remove(&node);
        }
    }
    set
}
