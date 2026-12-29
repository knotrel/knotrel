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
//! installed yet, or a source claim that stays, is left to a task of its
//! own that takes the graph over, with a warning per failed attempt, until
//! this node claims it; a commit whose answer was lost is resolved the same
//! way. Such a move never holds up the other requests.
//!
//! A move that is under way (an open migration record, after a restart
//! too) is left to finish: its own recovery settles it, and the next round
//! finds the graph here or the record closed. An earlier move of the graph
//! that ended (its source aborted it after a restart, for example) may have
//! left its copy here: it is settled first, and never while the new move
//! runs ([`ClusterNode::hold_move`]); a copy that cannot be deleted fails
//! the request. A request whose graph is
//! already here (the move committed, then the node stopped before removing
//! it) is removed. A request naming a graph identifier that is not a
//! local one is failed, with a warning, and the other requests go on.

use std::sync::Arc;
use std::time::Duration;

use knotrel_cluster::{
    ControlPlaneError, MAX_MOVE_REASON_BYTES, MoveRequest, MoveRequestState, Versioned,
};

use super::destination::{MoveError, Settled, migrate, recover_held, unfinished};
use crate::cluster::ClusterNode;
use crate::cluster::telemetry::MoveOutcome;
use crate::graphs::Graphs;
use crate::service::Service;

/// The pause between two reads of the requests naming this node.
const REQUESTS_EVERY: Duration = Duration::from_secs(1);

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
    let Some(id) = local_id(cluster, &request).await else {
        return;
    };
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
    let moved = {
        // Another task is settling an earlier move of the graph.
        let Some(held) = cluster.hold_move(&id) else {
            return;
        };
        let earlier = if unfinished(graphs, &id) {
            recover_held(service, graphs, cluster, id.clone()).await
        } else {
            Settled::Done
        };
        match earlier {
            Settled::Done => {
                held.settled();
                migrate(service, graphs, id.as_str()).await
            }
            Settled::Later => return,
            Settled::Kept => Err(MoveError::Refused(
                "what an earlier move left on this node cannot be deleted; its log has the reason"
                    .to_owned(),
            )),
        }
    };
    let Err(error) = moved else {
        return finish(cluster, &request).await;
    };
    failed(service, graphs, &request, error).await;
}

/// The local identifier of the graph of `request`. The catalog holds any
/// valid cluster identifier, so a request may name one that no node
/// creates: it is failed, with a warning naming the identifier, and `None`
/// is returned, so the task goes on with the other requests.
async fn local_id(
    cluster: &ClusterNode,
    request: &Versioned<MoveRequest>,
) -> Option<knotrel_runtime::GraphId> {
    let graph = &request.value.graph;
    let id = crate::graphs::graph_id(graph.as_str());
    if id.is_none() {
        tracing::warn!(
            graph_id = graph.as_str(),
            "a move request names a graph identifier that is not a local one; the request is failed"
        );
        let failed = cluster
            .plane()
            .fail_move(graph.clone(), request.revision, NOT_LOCAL.to_owned())
            .await;
        if logged(failed, "a failed move request was not marked").is_some() {
            cluster.telemetry().move_ended(MoveOutcome::Refused);
        }
    }
    id
}

/// The reason a request naming a graph identifier that is not a local one
/// fails with.
const NOT_LOCAL: &str = "not a graph identifier";

/// Settles the request of a move that failed with `error`. A committed move
/// only goes forward, and one whose outcome is unknown is resolved: both
/// are left to a task of their own ([`settle_later`]), which takes the
/// graph over, or ends the move, without holding up this node's other
/// requests; the next round finds the graph here or the record closed. Any
/// other failure left the graph with its owner: the request fails with the
/// reason.
pub(super) async fn failed(
    service: &Service,
    graphs: &Graphs,
    request: &Versioned<MoveRequest>,
    error: MoveError,
) {
    let cluster = service
        .cluster()
        .expect("move requests exist in cluster mode");
    let Some(id) = local_id(cluster, request).await else {
        return;
    };
    let graph = request.value.graph.clone();
    let here = cluster.entry(graph.clone()).await;
    let committed = matches!(&here, Ok(Some(entry)) if cluster.owns_entry(&entry.value));
    if committed || here.is_err() || matches!(error, MoveError::Unsettled) {
        tracing::warn!(%error, graph_id = graph.as_str(), "a move is not settled yet; it is settled in the background");
        return settle_later(service, graphs, id);
    }
    tracing::warn!(%error, graph_id = graph.as_str(), "a requested move failed");
    let failed = cluster
        .plane()
        .fail_move(graph, request.revision, reason(&error))
        .await;
    if logged(failed, "a failed move request was not marked").is_some() {
        cluster.telemetry().move_ended(match error {
            MoveError::Refused(_) => MoveOutcome::Refused,
            MoveError::Ended => MoveOutcome::Aborted,
            MoveError::Copy(_) => MoveOutcome::CopyFailed,
            MoveError::ControlPlane(_) | MoveError::Unsettled | MoveError::Install(_) => {
                MoveOutcome::Error
            }
        });
    }
}

/// Resolves, in a task of its own, the move of graph `id` to this
/// node as a restarted node does ([`super::destination::take_over_committed`]):
/// takes the graph over if the move committed, else ends the move.
fn settle_later(service: &Service, graphs: &Graphs, id: knotrel_runtime::GraphId) {
    drop(super::destination::take_over_committed(
        service,
        &graphs.config,
        id,
    ));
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
    if logged(removed, "a completed move request was not removed").is_some() {
        cluster.telemetry().move_ended(MoveOutcome::Completed);
    }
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
