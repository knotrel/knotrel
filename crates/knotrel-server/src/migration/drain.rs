//! The drained node's side of a drain (cluster mode, experimental, new in
//! 1.5).
//!
//! `POST /v1/cluster/nodes/{node}/drain` records a drain marker for a node
//! in the control plane ([`crate::cluster::admin`]). While it stands, no
//! creation or move is placed on the node, and the node itself, every
//! [`DRAIN_EVERY`], requests the move of each graph it owns to the other
//! node with the most room for the graph's tenant, its tenant quota
//! `KNOTREL_TENANT_MAX_GRAPHS` counted ([`crate::cluster::placement::choose`]; with
//! `KNOTREL_CLUSTER_ANTI_AFFINITY=tenant`, the node with room holding the
//! fewest of the tenant's graphs first); the
//! destinations carry the moves out ([`super::requests`]). A graph that
//! cannot move (`in_memory`, or `source_managed` without snapshots) stays,
//! which keeps the drain from finishing, unless the drain was requested
//! with `force`: then such a graph is deleted.
//!
//! A graph whose move is requested (pending or failed) or under way is
//! left alone: a failed request stays until an operator withdraws it, and
//! the next round requests the move again. The node advertises its
//! capacity each round, so its graph count shows the drain's progress. The
//! marker stays once the node is empty, until an operator removes it.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use knotrel_cluster::{
    ClusterNodeId, Conflict, ControlPlaneError, Drain, GraphId, GraphState, NewMoveRequest,
    NodeRegistration, ReservationRequest, Room, TenantId, Versioned,
};

use crate::cluster::ClusterNode;
use crate::cluster::admin::movable;
use crate::cluster::placement::{Capacity, Choice, TenantGraphs, choose, wall_clock_ms};
use crate::cluster::telemetry::{Placed, Placing};
use crate::service::Service;

/// The pause between two rounds of a drain.
const DRAIN_EVERY: Duration = Duration::from_secs(5);

/// The destinations tried for one graph in a round.
const ATTEMPTS: usize = 3;

/// Starts draining this node whenever a drain marker names it, in cluster
/// mode with background tasks.
pub(crate) fn start(service: &Service) {
    let background = service.cluster().is_some_and(ClusterNode::runs_background);
    if !background {
        return;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let weak = service.downgrade();
    handle.spawn(async move { while tick(weak.upgrade()).await {} });
}

/// One round once the node has a valid lease, then the pause before the
/// next; `false` once the service is gone, which ends the task.
async fn tick(service: Option<Service>) -> bool {
    let Some(cluster) = service.as_ref().and_then(Service::cluster).cloned() else {
        return false;
    };
    drop(service);
    if cluster.has_valid_lease() {
        round(&cluster).await;
    }
    drop(cluster);
    tokio::time::sleep(DRAIN_EVERY).await;
    true
}

/// When a drain marker names this node: advertises its capacity, then
/// requests the move of each graph it owns (or deletes it, under `force`,
/// when it cannot move).
pub(crate) async fn round(cluster: &ClusterNode) {
    let drain = cluster.plane().drain(cluster.node_id().clone()).await;
    let Some(drain) = logged(drain, "the drain marker cannot be read").flatten() else {
        return;
    };
    logged(cluster.advertise().await, "the capacity was not advertised");
    let mut targets = Targets::default();
    for graph in cluster
        .held()
        .iter()
        .filter_map(|graph| GraphId::new(&**graph).ok())
    {
        empty(cluster, &drain.value, graph, &mut targets).await;
    }
}

/// The registrations read in a round, the nodes found full, and each
/// tenant's graphs per node: as catalogued when first counted in the round,
/// and with the moves requested in the round.
#[derive(Default)]
struct Targets {
    nodes: Option<Vec<Versioned<NodeRegistration>>>,
    full: Vec<ClusterNodeId>,
    tenants: BTreeMap<TenantId, Counted>,
}

/// One tenant's graphs per node: `catalogued` as read from the catalog,
/// `placing` with the moves requested in the round added.
struct Counted {
    catalogued: TenantGraphs,
    placing: TenantGraphs,
}

/// The room a move to `node` reserves in: `node`'s advertised room for a
/// tenant with `catalogued` graphs there, or `chosen` when its
/// advertisement cannot be read.
///
/// The moves requested earlier in the round each hold a reservation on
/// their destination, which the control plane counts against this room;
/// counting them in the tenant's graphs too would count each twice, and
/// refuse a node that still has room.
fn reservation_room(
    nodes: &[Versioned<NodeRegistration>],
    node: &ClusterNodeId,
    catalogued: u64,
    chosen: Room,
) -> Room {
    nodes
        .iter()
        .find(|registration| registration.value.node == *node)
        .and_then(|registration| Capacity::decode(&registration.value.advertised))
        .map_or(chosen, |capacity| capacity.room_for(catalogued))
}

/// Requests the move of `graph` away from this node, or deletes it under a
/// forced drain when it cannot move; leaves it when it is not active here
/// or a move of it is requested.
async fn empty(cluster: &ClusterNode, drain: &Drain, graph: GraphId, targets: &mut Targets) {
    let read = async {
        let entry = cluster.entry(graph.clone()).await?;
        let request = cluster.plane().move_request(graph.clone()).await?;
        Ok((entry, request))
    };
    let Some((Some(entry), None)) = logged(read.await, "a drained graph cannot be read") else {
        return;
    };
    if entry.value.state != GraphState::Active || !cluster.owns_entry(&entry.value) {
        return;
    }
    if movable(&entry.value) {
        let in_sync = entry.value.replica_set.map(|set| set.in_sync);
        return request(cluster, graph, &entry.value.tenant, in_sync, targets).await;
    }
    if drain.force {
        tracing::info!(graph_id = graph.as_str(), "a forced drain deletes a graph");
        let marked = cluster.mark_deleting(graph, entry.revision).await;
        logged(marked, "a graph of a forced drain was not marked deleting");
    }
}

/// Requests the move of `graph` of `tenant` to the node with the most room
/// for the tenant, its tenant quota counted (under tenant anti-affinity,
/// the node with room holding the fewest of the tenant's graphs first),
/// trying another when the chosen one turns out full or changed. A replicated
/// graph goes only to one of the nodes in `in_sync` (ADR 0041 decision 9).
async fn request(
    cluster: &ClusterNode,
    graph: GraphId,
    tenant: &TenantId,
    in_sync: Option<BTreeSet<ClusterNodeId>>,
    targets: &mut Targets,
) {
    let count = |placed| cluster.telemetry().placement(Placing::Drain, placed);
    if !targets.tenants.contains_key(tenant) {
        let counted = cluster.tenant_graphs(tenant).await;
        let Some(counted) = logged(counted, "the tenant's graphs cannot be counted") else {
            count(Placed::Error);
            return;
        };
        let counted = Counted {
            placing: counted.clone(),
            catalogued: counted,
        };
        targets.tenants.insert(tenant.clone(), counted);
    }
    for _ in 0..ATTEMPTS {
        if targets.nodes.is_none() {
            let nodes = logged(cluster.plane().nodes().await, "the nodes cannot be read");
            let draining = logged(cluster.draining().await, "the drains cannot be read");
            let (Some(nodes), Some(draining)) = (nodes, draining) else {
                count(Placed::Error);
                return;
            };
            targets.full.extend(draining);
            // A move needs the same internal TLS setting on both nodes
            // (ADR 0034 decision 4): the others are no destination.
            let nodes = nodes
                .into_iter()
                .filter(|node| cluster.same_internal_tls(&node.value.internal_url))
                .collect();
            targets.nodes = Some(nodes);
        }
        let nodes = targets.nodes.as_deref().unwrap_or_default();
        let replicas: Vec<_> = in_sync
            .iter()
            .flat_map(|in_sync| {
                let replica =
                    |node: &&Versioned<NodeRegistration>| in_sync.contains(&node.value.node);
                nodes.iter().filter(replica).cloned()
            })
            .collect();
        let nodes = if in_sync.is_some() {
            &replicas[..]
        } else {
            nodes
        };
        // This node, being drained, has no room.
        let here = Capacity::new(1, 1, None);
        let this = cluster.node_id();
        let choice = choose(
            this,
            here,
            nodes,
            &targets.full,
            0,
            &targets.tenants[tenant].placing,
        );
        let (node, registration, room) = match choice {
            Choice::On {
                node,
                registration,
                room,
            } => (node, registration, room),
            // Not chosen without room here.
            Choice::Here => return,
            Choice::NoRoom { tenant_quota } => {
                let id = graph.as_str();
                tracing::warn!(graph_id = id, "no node can take a drained graph");
                return count(Placed::no_room(tenant_quota));
            }
        };
        let request = NewMoveRequest {
            graph: graph.clone(),
            destination: node.clone(),
            reservation: ReservationRequest {
                bytes: 0,
                registration,
                room: reservation_room(
                    nodes,
                    &node,
                    targets.tenants[tenant].catalogued.on(&node),
                    room,
                ),
            },
            now_ms: wall_clock_ms(),
        };
        let requested = cluster.plane().request_move(request).await;
        if let Err(error) = &requested {
            cluster.telemetry().reservation_refused(error);
        }
        match requested {
            Err(ControlPlaneError::Conflict(Conflict::CapacityExceeded { .. })) => {
                targets.full.push(node);
            }
            Err(ControlPlaneError::Conflict(Conflict::RevisionMismatch { .. })) => {
                targets.nodes = None;
            }
            result => {
                let requested = logged(result, "a drained graph's move was not requested");
                count(requested.as_ref().map_or(Placed::Error, |_| Placed::Remote));
                if let Some(counted) = targets
                    .tenants
                    .get_mut(tenant)
                    .filter(|_| requested.is_some())
                {
                    counted.placing.add(node);
                }
                return;
            }
        }
    }
    count(Placed::Fallback);
}

/// `result`'s value, or `None` after logging its error with `what`; the
/// next round tries again.
fn logged<T>(result: Result<T, ControlPlaneError>, what: &str) -> Option<T> {
    result
        .inspect_err(|error| tracing::debug!(%error, "{what}"))
        .ok()
}

#[cfg(test)]
#[path = "drain_tests.rs"]
mod tests;
