//! The destination's side of an operator's move request (cluster mode,
//! experimental, new in 1.5).
//!
//! `POST /v1/cluster/graphs/{graph_id}/move` records a move request in the
//! control plane, with room reserved on the destination, on whichever node
//! receives it ([`crate::cluster::admin`]). Each node carries out the
//! requests naming it, one at a time, every [`REQUESTS_EVERY`]: it moves the
//! graph here ([`super::destination::migrate`]), advertises its new
//! capacity, then removes the request, which ends its reservation. A move
//! that fails marks the request failed with the reason, which also ends the
//! reservation; the graph stays with its owner. A node that cannot hold
//! one more graph of the tenant (`KNOTREL_TENANT_MAX_GRAPHS`) fails the
//! request so, before the source stops its writes.
//!
//! After the commit a move only goes forward: a copy that cannot be
//! installed yet is tried again, with a warning, and a commit whose answer
//! was lost is taken over here, until this node claims the graph.
//!
//! A move that is under way (an open migration record, after a restart
//! too) is left to finish: its own recovery settles it, and the next round
//! finds the graph here or the record closed. A request whose graph is
//! already here (the move committed, then the node stopped before removing
//! it) is removed.

use std::sync::Arc;
use std::time::Duration;

use knotrel_cluster::{
    ControlPlaneError, MAX_MOVE_REASON_BYTES, MoveRequest, MoveRequestState, Versioned,
};

use super::destination::{MoveError, migrate};
use crate::cluster::ClusterNode;
use crate::graphs::Graphs;
use crate::service::Service;

/// The pause between two reads of the requests naming this node.
const REQUESTS_EVERY: Duration = Duration::from_secs(1);

/// The first pause before taking over again a committed move that is not
/// taken over yet ([`take_over_committed`]).
const TAKE_OVER_EVERY: Duration = Duration::from_millis(100);

/// The longest such pause.
const TAKE_OVER_MAX: Duration = Duration::from_secs(30);

/// Starts carrying out the move requests naming this node, in cluster mode
/// with background tasks.
pub(crate) fn start(service: &Service, graphs: &Arc<Graphs>) {
    let background = service.cluster().is_some_and(ClusterNode::runs_background);
    if !background {
        return;
    }
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        return;
    };
    let (weak, graphs) = (service.downgrade(), Arc::clone(graphs));
    handle.spawn(async move { while tick(weak.upgrade(), &graphs).await {} });
}

/// One round once the node has a valid lease, then the pause before the
/// next; `false` once the service is gone, which ends the task.
async fn tick(service: Option<Service>, graphs: &Graphs) -> bool {
    let Some(service) = service else {
        return false;
    };
    if service.cluster().is_some_and(ClusterNode::has_valid_lease) {
        round(&service, graphs).await;
    }
    drop(service);
    tokio::time::sleep(REQUESTS_EVERY).await;
    true
}

/// Carries out every pending move request naming this node, one after the
/// other.
pub(crate) async fn round(service: &Service, graphs: &Graphs) {
    let cluster = service
        .cluster()
        .expect("move requests exist in cluster mode");
    let requests = cluster
        .plane()
        .move_requests(cluster.node_id().clone())
        .await;
    for request in logged(requests, "the move requests cannot be read").unwrap_or_default() {
        if request.value.state == MoveRequestState::Pending {
            carry_out(service, graphs, cluster, request).await;
        }
    }
}

/// Moves the graph of `request` here, unless a move of it is under way,
/// and settles the request.
async fn carry_out(
    service: &Service,
    graphs: &Graphs,
    cluster: &ClusterNode,
    request: Versioned<MoveRequest>,
) {
    let graph = request.value.graph.clone();
    let read = async {
        let entry = cluster.entry(graph.clone()).await?;
        let migration = cluster.plane().migration(graph.clone()).await?;
        Ok((entry, migration))
    };
    // A graph removed meanwhile took its request with it.
    let Some((Some(entry), migration)) = logged(read.await, "a move request cannot be read") else {
        return;
    };
    if cluster.owns_entry(&entry.value) {
        return finish(cluster, &request).await;
    }
    if migration.is_some_and(|record| !record.value.state.is_terminal()) {
        return;
    }
    let Err(error) = migrate(service, graphs, graph.as_str()).await else {
        return finish(cluster, &request).await;
    };
    // An unsettled move is left for its reconciliation, and a committed one
    // only goes forward: the next round sees how either ended. Any other
    // failure left the graph with its owner.
    let here = cluster.entry(graph.clone()).await;
    let committed = matches!(&here, Ok(Some(entry)) if cluster.owns_entry(&entry.value));
    if committed {
        if matches!(error, MoveError::Unsettled) {
            // The commit's answer was lost: the move goes on here.
            return take_over_committed(service, graphs, graph.as_str()).await;
        }
        tracing::warn!(%error, graph_id = graph.as_str(), "a committed move did not finish here");
        return;
    }
    if matches!(error, MoveError::Unsettled) {
        return;
    }
    tracing::warn!(%error, graph_id = graph.as_str(), "a requested move failed");
    let failed = cluster
        .plane()
        .fail_move(graph, request.revision, reason(&error))
        .await;
    logged(failed, "a failed move request was not marked");
}

/// Takes over graph `graph_id`, whose move to this node committed although
/// the commit's answer was lost ([`super::destination::recover`]), trying
/// again after each failure, from [`TAKE_OVER_EVERY`] doubling up to
/// [`TAKE_OVER_MAX`].
async fn take_over_committed(service: &Service, graphs: &Graphs, graph_id: &str) {
    let Some(id) = crate::graphs::graph_id(graph_id) else {
        return;
    };
    let mut pause = TAKE_OVER_EVERY;
    while !super::destination::recover(service, graphs, id.clone()).await {
        tokio::time::sleep(pause).await;
        pause = (pause * 2).min(TAKE_OVER_MAX);
    }
}

/// Ends a request whose graph is here: advertises this node's new
/// capacity first (so the room the graph took is counted before its
/// reservation ends), then removes the request.
async fn finish(cluster: &ClusterNode, request: &Versioned<MoveRequest>) {
    logged(cluster.advertise().await, "the capacity was not advertised");
    let removed = cluster
        .plane()
        .remove_move(request.value.graph.clone(), request.revision)
        .await;
    logged(removed, "a completed move request was not removed");
}

/// The reason a failed request keeps: the error's text, cut to
/// [`MAX_MOVE_REASON_BYTES`] at a character boundary.
fn reason(error: &MoveError) -> String {
    let mut text = error.to_string();
    text.truncate(text.floor_char_boundary(MAX_MOVE_REASON_BYTES));
    text
}

/// `result`'s value, or `None` after logging its error with `what`; the
/// next round tries again.
fn logged<T>(result: Result<T, ControlPlaneError>, what: &str) -> Option<T> {
    result
        .inspect_err(|error| tracing::debug!(%error, "{what}"))
        .ok()
}

#[cfg(test)]
#[path = "requests_tests.rs"]
mod tests;
