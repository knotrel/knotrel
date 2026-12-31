//! The manual promotion of a replica on this node ([ADR 0042] decisions 1 to
//! 3 and 8).
//!
//! `POST /v1/cluster/graphs/{graph_id}/promote`, sent to the node that is to
//! lead the graph, hands a [`Request`] to the task that follows the graph
//! ([`super::follow`]), because that task owns the copy. The task then:
//!
//! 1. makes a graph of this node from the copy, without publishing it: the
//!    copy's files are linked, never moved, so a refusal costs nothing;
//! 2. records the epoch that it is about to claim in the data directory;
//! 3. sends the transaction that makes this node the owner and the claim's
//!    holder;
//! 4. publishes the graph in the local catalog, and leads it. It answers
//!    nothing until its whole log is committed ([`super::members`]).
//!
//! After a crash between the third step and the fourth, the cluster catalog
//! names this node and the epoch is recorded next to the copy: [`resume`]
//! does the fourth step.
//!
//! [ADR 0042]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0042-promotion-and-fencing.md

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use axum::Extension;
use axum::Json;
use axum::extract::{Path as UrlPath, State};
use axum::http::StatusCode;
use axum::response::Response;
use knotrel_cluster::{
    CatalogEntry, ClusterNodeId, Conflict, ControlPlaneError, Epoch, GraphId, Versioned,
};
use knotrel_runtime::{
    Authority, CataloguedGraph, GraphKind, LoadingGraph, Persistence, Residency,
};
use knotrel_storage::catalog::OwnershipStamp;
use knotrel_storage::transfer::{SNAPSHOTS_DIR, WAL_DIR, delete_replica_copy};
use knotrel_storage::wal::CommitPosition;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::{oneshot, watch};

use crate::ServerConfig;
use crate::api::{ErrorCode, error_response};
use crate::cluster::ClusterNode;
use crate::cluster::audit::{Event, Kind};
use crate::migration::destination::{link_files, sync_dir};
use crate::service::{GraphState, Service};

/// How long a request waits for the task that has the copy. The task may be
/// writing an answer of the old leader to disk.
const PICK_UP: Duration = Duration::from_secs(15);

/// The suffix of the file, next to a copy, that records the epoch which this
/// node is about to claim. Graph identifiers hold no dot.
const EPOCH_SUFFIX: &str = ".promote";

/// What the operator asks for.
#[derive(Debug)]
pub(super) struct Request {
    pub(super) expected: Epoch,
    pub(super) accept_data_loss: bool,
    pub(super) answer: oneshot::Sender<Result<Promoted, Refused>>,
}

/// A promotion that was applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Promoted {
    pub(super) epoch: Epoch,
    /// The end of the copy's log, where the graph goes on.
    pub(super) position: CommitPosition,
}

/// Why a promotion was not applied.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Refused {
    /// Nothing was changed.
    Because(String),
    /// The control plane's answer, whose outcome may be unknown.
    Plane(ControlPlaneError),
}

/// The promotions asked for, for the tasks that have the copies.
#[derive(Debug, Default)]
pub(super) struct Promotions {
    asked: Mutex<HashMap<GraphId, Request>>,
    news: watch::Sender<()>,
}

impl Promotions {
    fn ask(&self, graph: &GraphId, request: Request) {
        // An earlier request that nobody took is answered by its end.
        self.asked.lock().insert(graph.clone(), request);
        self.news.send_replace(());
    }

    pub(super) fn is_asked(&self, graph: &GraphId) -> bool {
        self.asked.lock().contains_key(graph)
    }

    pub(super) fn take(&self, graph: &GraphId) -> Option<Request> {
        self.asked.lock().remove(graph)
    }

    /// Waits until a promotion of `graph` is asked for.
    pub(super) async fn asked(&self, graph: &GraphId) {
        let mut news = self.news.subscribe();
        while !self.is_asked(graph) {
            // The sender is `self`: it cannot be gone.
            let _ = news.changed().await;
        }
    }
}

// ----- The recorded epoch ----------------------------------------------------

fn epoch_file(copy: &Path) -> PathBuf {
    copy.with_extension(&EPOCH_SUFFIX[1..])
}

/// Records durably that this node is about to claim `epoch` of the graph
/// whose copy is in `copy`.
pub(super) fn record_epoch(copy: &Path, epoch: Epoch) -> std::io::Result<()> {
    use std::io::Write as _;
    let mut file = std::fs::File::create(epoch_file(copy))?;
    file.write_all(epoch.get().to_string().as_bytes())?;
    file.sync_all()?;
    copy.parent().map_or(Ok(()), sync_dir)
}

fn recorded_epoch(copy: &Path) -> Option<Epoch> {
    let text = std::fs::read_to_string(epoch_file(copy)).ok()?;
    text.parse().ok().map(Epoch::new)
}

/// Forgets that the replica in `copy` was about to take its graph over at the
/// end of the leader's epoch `epoch`: the move was aborted.
pub(super) fn forget_epoch_of(copy: &Path, epoch: Epoch) {
    if recorded_epoch(copy) == Some(epoch) {
        forget_epoch(copy);
    }
}

pub(super) fn forget_epoch(copy: &Path) {
    let removed = std::fs::remove_file(epoch_file(copy));
    if let Err(error) = removed
        && error.kind() != std::io::ErrorKind::NotFound
    {
        tracing::warn!(%error, "the record of a promotion could not be removed");
    }
}

// ----- From the copy to a graph of this node ----------------------------------

/// The graph of a copy, opened and not published. Dropped, it leaves the copy
/// as it was.
pub(super) struct Prepared {
    graph: CataloguedGraph,
    /// Taken when the graph is published.
    parts: Option<(LoadingGraph<GraphState>, GraphState)>,
}

impl Drop for Prepared {
    fn drop(&mut self) {
        if let Some((loading, state)) = self.parts.take() {
            // The files are closed first.
            drop(state);
            drop(loading);
            let _ = std::fs::remove_dir_all(&self.graph.dirs.dir);
        }
    }
}

/// Opens the graph of `entry` from the complete copy in `copy`, which must
/// not be open. It is in the registry, and refuses work. Blocking.
///
/// # Errors
///
/// The reason. Nothing is left of it then.
pub(super) fn prepare(
    service: &Service,
    config: &ServerConfig,
    entry: &CatalogEntry,
    copy: &Path,
) -> Result<Prepared, String> {
    let text = |error: &dyn std::fmt::Display| error.to_string();
    let data_dir = config.persistence().ok_or("there is no data directory")?;
    let id = crate::graphs::graph_id(entry.graph.as_str());
    let id = id.ok_or("the graph's identifier is not valid here")?;
    if data_dir.catalog().transaction().graph(&id).is_some() {
        return Err(
            "this node keeps an older copy of the graph (GET /v1/cluster/copies): remove it first"
                .into(),
        );
    }
    let record = crate::cluster::decode_record(&entry.record);
    let record = record.ok_or("the graph's record cannot be read")?;
    let residency = if record.bounded {
        Residency::Bounded
    } else {
        Residency::Resident
    };
    let graph = CataloguedGraph::new(
        data_dir.catalog().layout(),
        id,
        crate::cluster::runtime_tenant(&entry.tenant),
        GraphKind::new(Authority::Knotrel, Persistence::Wal).expect("the kind of a durable graph"),
        residency,
        record.record,
    )
    .map_err(|error| text(&error))?;
    let limits = crate::graphs::admission_limits(config);
    let loading = service.runtime().register_catalogued(&graph, limits);
    let loading = loading.map_err(|error| text(&error))?;
    let open = || -> Result<GraphState, String> {
        let dirs = &graph.dirs;
        // What an attempt that was interrupted linked: never published.
        if dirs.dir.exists() {
            std::fs::remove_dir_all(&dirs.dir).map_err(|error| text(&error))?;
        }
        link_files(&copy.join(WAL_DIR), &dirs.wal).map_err(|error| text(&error))?;
        link_files(&copy.join(SNAPSHOTS_DIR), &dirs.snapshots).map_err(|error| text(&error))?;
        let settings = crate::persistence::settings(config, &graph)?;
        crate::durable::open(&graph, &settings, config).map_err(|error| text(&error))
    };
    match open() {
        Ok(state) => Ok(Prepared {
            graph,
            parts: Some((loading, state)),
        }),
        Err(reason) => {
            let _ = std::fs::remove_dir_all(&graph.dirs.dir);
            Err(reason)
        }
    }
}

impl Prepared {
    /// Publishes the graph in the local catalog as claimed at the epoch of
    /// `stamp`, and installs it. It is withheld until this node leads it.
    /// Blocking.
    ///
    /// # Errors
    ///
    /// The reason; the graph is not published then.
    pub(super) fn publish(
        mut self,
        service: &Service,
        config: &ServerConfig,
        graph: &GraphId,
        stamp: OwnershipStamp,
    ) -> Result<(), String> {
        let data_dir = config.persistence().ok_or("there is no data directory")?;
        let stamped = self.graph.clone().with_ownership(stamp);
        // It fails without removing what is not its own: only the directory
        // of this graph, whose copy stays.
        data_dir
            .catalog()
            .transaction()
            .publish_creation(&stamped, None, |_| Ok(()))
            .map_err(|error| error.to_string())?;
        let (loading, state) = self.parts.take().expect("published once");
        if let Some(cluster) = service.cluster() {
            cluster.leading().withhold(graph, &loading.handle());
        }
        loading.finish(state).map_err(|error| error.to_string())?;
        if self.graph.residency == Residency::Bounded
            && let Some(loader) = &service.loader
        {
            loader.track(self.graph.clone());
        }
        Ok(())
    }
}

/// What [`resume`] found.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Resumed {
    /// The graph is in the local catalog already: whoever recovers the graphs
    /// of this node claims it.
    Installed,
    /// It is there now, and must be claimed.
    Published,
    /// The copy is not of a promotion of this node: it is kept.
    Foreign,
}

/// Ends, up to the claim, a promotion that the cluster catalog has and this
/// node did not finish before it stopped: `entry` names this node as the
/// owner, and `copy` still has the graph. Blocking.
///
/// # Errors
///
/// The reason; try again.
pub(super) fn resume(
    service: &Service,
    config: &ServerConfig,
    entry: &CatalogEntry,
    copy: &Path,
) -> Result<Resumed, String> {
    let cluster = service.cluster().ok_or("not a cluster")?;
    let data_dir = config.persistence().ok_or("there is no data directory")?;
    let id = crate::graphs::graph_id(entry.graph.as_str());
    let id = id.ok_or("the graph's identifier is not valid here")?;
    if data_dir.catalog().contains(&id) {
        return Ok(Resumed::Installed);
    }
    // Without the record this copy is of another time: the graph went on
    // elsewhere, perhaps on a disk that this node had before.
    if !recorded_epoch(copy).is_some_and(|epoch| epoch <= entry.epoch) {
        return Ok(Resumed::Foreign);
    }
    let prepared = prepare(service, config, entry, copy)?;
    prepared.publish(service, config, &entry.graph, cluster.stamp(entry.epoch))?;
    Ok(Resumed::Published)
}

/// Deletes the copy of a graph that this node has in its catalog now.
/// Blocking.
pub(super) fn discard(copy: &Path) -> Result<(), String> {
    if copy.exists() {
        delete_replica_copy(copy).map_err(|error| error.to_string())?;
    }
    forget_epoch(copy);
    Ok(())
}

// ----- The route ---------------------------------------------------------------

/// The body of `POST /v1/cluster/graphs/{graph_id}/promote`.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Body {
    node: String,
    /// A decimal string, as `GET /v1/cluster/graphs/{graph_id}` shows it.
    expected_epoch: String,
    #[serde(default)]
    accept_data_loss: bool,
}

/// The wire form of a promotion that was applied.
#[derive(Debug, Serialize)]
struct Answer {
    id: String,
    owner: String,
    /// The claimed epoch, as a decimal string.
    epoch: String,
    /// The end of the promoted copy's log, as a decimal string.
    position: String,
    /// Whether acknowledged writes may be lost.
    data_loss_possible: bool,
}

fn refused(message: String) -> Response {
    error_response(StatusCode::CONFLICT, ErrorCode::PromotionRefused, message)
}

/// Why `conflict` prevents the promotion of node `node`.
fn why(conflict: &Conflict, node: &ClusterNodeId) -> String {
    match conflict {
        Conflict::ClaimHeld { owner, .. } => format!(
            "node {owner} still holds the graph: it runs, or its lease has not expired yet; wait \
             for that, or stop it first"
        ),
        Conflict::EpochMismatch { current } => format!(
            "the graph is at epoch {}, not at expected_epoch: read it again",
            current.get()
        ),
        Conflict::NotAReplica => format!("node {node} has no replica of the graph"),
        Conflict::NotInSync => format!(
            "node {node} may lack acknowledged writes; accept_data_loss: true promotes it all the \
             same"
        ),
        Conflict::GraphState { .. } => "the graph is being created or deleted".into(),
        Conflict::MigrationInCutover => "a move of the graph is in cutover".into(),
        _ => "the cluster changed meanwhile; read the graph again and retry".into(),
    }
}

/// What makes the promotion fail before anything is prepared: the conflicts
/// of [`ControlPlane::promote`](knotrel_cluster::ControlPlane::promote) that
/// can be read.
async fn check(
    cluster: &ClusterNode,
    entry: &Versioned<CatalogEntry>,
    expected: Epoch,
    accept_data_loss: bool,
) -> Result<(), ControlPlaneError> {
    let (entry, node) = (&entry.value, cluster.node_id());
    let conflict = if entry.epoch != expected {
        Conflict::EpochMismatch {
            current: entry.epoch,
        }
    } else if entry.state != knotrel_cluster::GraphState::Active {
        Conflict::GraphState { state: entry.state }
    } else {
        let set = entry.replica_set.as_ref();
        match set.filter(|set| set.replicas.contains(node)) {
            None => Conflict::NotAReplica,
            Some(set) if !accept_data_loss && !set.has_every_acknowledged_write(node) => {
                Conflict::NotInSync
            }
            Some(_) => match cluster.plane().claim_of(entry.graph.clone()).await? {
                Some(claim) => Conflict::ClaimHeld {
                    owner: claim.value.owner,
                    epoch: claim.value.epoch,
                },
                None => return Ok(()),
            },
        }
    };
    Err(ControlPlaneError::Conflict(conflict))
}

/// `POST /v1/cluster/graphs/{graph_id}/promote`, sent to the node that is to
/// lead the graph: makes this node, which has a replica, the owner of a graph
/// whose leader is gone.
pub(crate) async fn promote(
    State(service): State<Service>,
    Extension(cluster): Extension<ClusterNode>,
    UrlPath(id): UrlPath<String>,
    body: Result<Json<Body>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let Some(id) = crate::graphs::graph_id(&id) else {
        return crate::graphs::not_found();
    };
    let Ok(Json(body)) = body else {
        return crate::graphs::invalid(
            "the body must be a JSON object with node, expected_epoch and, if data may be lost, \
             accept_data_loss",
        );
    };
    let Ok(node) = ClusterNodeId::new(body.node) else {
        return crate::graphs::invalid("node must be a node identifier");
    };
    let Ok(expected) = body.expected_epoch.parse().map(Epoch::new) else {
        return crate::graphs::invalid("expected_epoch must be a decimal string");
    };
    let this = cluster.node_id();
    if node != *this {
        return refused(format!(
            "a node promotes only its own replica: send this request to node {node}; this is \
             node {this}"
        ));
    }
    if !cluster.is_listening_internally() {
        return refused(format!(
            "the internal listener of node {this} is not open, so no replica could follow the \
             graph here: free the address of KNOTREL_CLUSTER_INTERNAL_LISTEN (see this node's \
             log), or promote another replica; nothing was changed"
        ));
    }
    let graph = GraphId::new(id.as_str()).expect("a graph identifier of this server");
    let accept_data_loss = body.accept_data_loss;
    let event = |kind, epoch| Event::new(kind, &cluster).graph(&graph).epoch(epoch);
    let entry = match cluster.entry(graph.clone()).await {
        Ok(Some(entry)) => entry,
        Ok(None) => return crate::graphs::not_found(),
        Err(error) => return crate::cluster::admin::unavailable(&error),
    };
    let set = entry.value.replica_set.as_ref();
    let certain = set.is_some_and(|set| set.has_every_acknowledged_write(this));
    if let Err(error) = check(&cluster, &entry, expected, accept_data_loss).await {
        event(Kind::PromotionRequest, expected).failed(&error);
        return failure(&cluster, &error);
    }
    event(Kind::PromotionRequest, expected).applied(&format!(
        "an operator asks for a promotion with accept_data_loss={accept_data_loss}"
    ));
    let (answer, answered) = oneshot::channel();
    let promotions = &cluster.leading().promotions;
    let request = Request {
        expected,
        accept_data_loss,
        answer,
    };
    promotions.ask(&graph, request);
    let mut answered = std::pin::pin!(answered);
    let outcome = tokio::select! {
        outcome = &mut answered => outcome,
        () = tokio::time::sleep(PICK_UP) => {
            // Taken back, unless the task has just taken it.
            drop(promotions.take(&graph));
            answered.await
        }
    };
    drop(service);
    match outcome {
        Ok(Ok(promoted)) => crate::cluster::admin::fresh(Answer {
            id: id.as_str().to_owned(),
            owner: this.as_str().to_owned(),
            epoch: promoted.epoch.get().to_string(),
            position: promoted.position.get().to_string(),
            data_loss_possible: !certain,
        }),
        Ok(Err(Refused::Plane(error))) => failure(&cluster, &error),
        Ok(Err(Refused::Because(reason))) => refused(reason),
        Err(_) => refused(
            "the replica on this node cannot be promoted now: it is not complete, or it stopped \
             (see this node's log)"
                .into(),
        ),
    }
}

/// The answer to a promotion that the control plane did not apply.
fn failure(cluster: &ClusterNode, error: &ControlPlaneError) -> Response {
    let node = cluster.node_id();
    match error {
        ControlPlaneError::Conflict(Conflict::GraphNotFound) => crate::graphs::not_found(),
        // The transaction compares the operator's record (ADR 0042 decision
        // 6), and writes nothing if it does not name this node.
        ControlPlaneError::Conflict(Conflict::NotOwner { .. }) => error_response(
            StatusCode::CONFLICT,
            ErrorCode::PromotionNotAssigned,
            format!(
                "the operator has not assigned this promotion to node {node}: assign it with \
                 `knotrel-server cluster assign-promotion`, then send this again; nothing was \
                 changed"
            ),
        ),
        ControlPlaneError::Conflict(conflict) => refused(why(conflict, node)),
        error if !error.may_have_applied() => crate::cluster::admin::unavailable(error),
        error => {
            tracing::warn!(%error, "a promotion's outcome is unknown");
            crate::graphs::unavailable(
                "the outcome is unknown; read the graph to learn whether this node owns it, or \
                 retry",
            )
        }
    }
}
