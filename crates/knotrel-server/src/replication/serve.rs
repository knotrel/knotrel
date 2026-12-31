//! The leader's routes for the replicas of the graphs this node leads
//! ([ADR 0038] decisions 4 and 8, [ADR 0056]).
//!
//! Both work only with internal mutual TLS. Before anything about the graph
//! is read, the client certificate must identify the node that the request
//! names, that node must be one of the graph's replicas, and the request must
//! be of the epoch in which this node holds the graph's claim.
//!
//! These checks read no etcd: a fetch confirms a commit, so its writer waits
//! for them. The leader alone writes the graph's replicas, and it knows them.
//! The registrations that a certificate is checked against are at most
//! [`REGISTRATIONS_FOR`] old.
//!
//! [ADR 0038]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0038-per-graph-replication-protocol.md
//! [ADR 0056]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0056-replicated-commits-and-the-turn.md

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Extension, Path, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use knotrel_cluster::{ClusterNodeId, ControlPlaneError, Epoch, GraphId, ReplicaAck, ReplicaSet};
use knotrel_runtime::{GraphHandle, GraphStatus};
use knotrel_storage::checkpoint::CheckpointStore;
use knotrel_storage::transfer::{TransferError, TransferSource, write_record_chunk};
use knotrel_storage::wal::{CommitPosition, HoldId, LogStore};
use parking_lot::Mutex;

use super::commit::{Commits, Status};
use super::leader::FetchDecision;
use super::wire::{CopyBody, FetchBody, Head};
use crate::cluster::ClusterNode;
use crate::cluster::telemetry::TlsSide;
use crate::internal::{PeerChain, identity};
use crate::migration::transfer::CHUNK_BYTES;
use crate::service::{GraphState, ScopedGraph, Service, Target};

/// The route a replica fetches from, and confirms with.
pub(super) const FETCH_ROUTE: &str = "/internal/v1/replicas/{graph_id}/fetch";
/// The route a replica starts a copy from.
pub(super) const COPY_ROUTE: &str = "/internal/v1/replicas/{graph_id}/copy";

/// How long a fetch with nothing to send waits: well under the lag timeout
/// (5 s), so an idle replica is still heard from.
pub(super) const WAIT: Duration = Duration::from_secs(1);

/// The largest request body: a fetch names one epoch per change of leader.
const MAX_BODY: usize = 1 << 20;

/// How old the registrations may be that a certificate is checked against.
const REGISTRATIONS_FOR: Duration = Duration::from_secs(1);

/// How often a creation checks whether its graph is led.
const LED_EVERY: Duration = Duration::from_millis(10);

/// The replicated graphs that this node leads.
#[derive(Debug, Default)]
pub(crate) struct Leading {
    graphs: Mutex<HashMap<GraphId, Arc<Led>>>,
    /// The graphs with replicas that this node claims and does not lead yet.
    /// They are withheld; who serves one again holds this lock.
    claims: Mutex<HashMap<GraphId, Claimed>>,
    /// Signalled when there is a new claim.
    news: tokio::sync::Notify,
    /// The registrations last read, and when. The lock is held for the read,
    /// so requests that come together share one.
    registered: tokio::sync::Mutex<Option<(Instant, Arc<[identity::Registered]>)>>,
    /// One copy is sent at a time: its checkpoint is in memory.
    copying: tokio::sync::Mutex<()>,
    /// One `replication` setting is applied at a time ([`super::setting`]).
    setting: tokio::sync::Mutex<()>,
    /// The promotions asked of this node.
    pub(super) promotions: super::promote::Promotions,
    /// The graphs whose replica copy here had no catalog entry when the whole
    /// catalog was last read.
    pub(crate) orphans: Mutex<Vec<String>>,
    /// The planned switchovers to this node's replicas.
    pub(crate) switchovers: super::switchover::Switchovers,
}

/// A claimed graph that waits to be led ([`super::members`]).
#[derive(Debug, Default, Clone, Copy)]
struct Claimed {
    /// Whether another claim is on its way, or was: a refusal is not noted.
    coming: bool,
    /// The last claim that this node got and does not lead yet.
    epoch: Option<Epoch>,
    /// Whether leading it failed.
    failed: bool,
    /// Up to where this node, a replica until its promotion, had learned that
    /// the log is committed.
    known: Option<CommitPosition>,
}

impl Leading {
    /// Withholds `graph`, which has replicas, before this node claims it:
    /// it answers nothing until it is led in the new epoch. A claim that this
    /// node has already stays: this one may be refused because of it.
    pub(crate) fn withhold(&self, graph: &GraphId, handle: &GraphHandle<GraphState>) {
        let mut claims = self.claims.lock();
        claims.entry(graph.clone()).or_default().coming = true;
        handle.withhold(true);
    }

    /// Notes that this node holds the claim of a withheld graph. `known`: up to
    /// where it had learned, as a replica, that the log is committed.
    pub(crate) fn claimed_knowing(
        &self,
        graph: &GraphId,
        epoch: Epoch,
        known: Option<CommitPosition>,
    ) {
        let claimed = Claimed {
            coming: false,
            epoch: Some(epoch),
            failed: false,
            known,
        };
        self.claims.lock().insert(graph.clone(), claimed);
        self.news.notify_one();
    }

    /// Notes that a withheld graph was not created here.
    pub(crate) fn not_created(&self, graph: &GraphId) {
        self.claims.lock().remove(graph);
    }

    /// Waits, at most `wait`, until this node leads `graph`, which it claimed.
    pub(crate) async fn is_led(&self, graph: &GraphId, wait: Duration) {
        let deadline = Instant::now() + wait;
        while self.is_waiting(graph) && Instant::now() < deadline {
            tokio::time::sleep(LED_EVERY).await;
        }
    }

    /// The claimed graphs to lead, with the epoch of the claim and the commit
    /// position that a promoted replica had learned.
    pub(super) fn to_lead(&self) -> Vec<(GraphId, Epoch, Option<CommitPosition>)> {
        let claims = self.claims.lock();
        let claimed = claims.iter();
        claimed
            .filter_map(|(graph, claimed)| Some((graph.clone(), claimed.epoch?, claimed.known)))
            .collect()
    }

    /// Waits for a new claim.
    pub(super) async fn news(&self) {
        self.news.notified().await;
    }

    /// Notes that nothing is left to do for the claim of `epoch`.
    pub(super) fn settled(&self, graph: &GraphId, epoch: Epoch) {
        let mut claims = self.claims.lock();
        if let Some(claimed) = claims.get_mut(graph).filter(|c| c.epoch == Some(epoch)) {
            if claimed.coming {
                claimed.epoch = None;
            } else {
                claims.remove(graph);
            }
        }
    }

    /// Notes that leading the claim of `epoch` failed. Returns whether it is
    /// the first time.
    pub(super) fn failed(&self, graph: &GraphId, epoch: Epoch) -> bool {
        let mut claims = self.claims.lock();
        let claimed = claims.get_mut(graph).filter(|c| c.epoch == Some(epoch));
        claimed.is_some_and(|claimed| !std::mem::replace(&mut claimed.failed, true))
    }

    /// Serves `graph` if its whole log is committed, unless a later claim is
    /// on its way.
    ///
    /// While this node holds the claim that `led` commits under, with a valid
    /// lease, the control plane refuses any other claim: one on its way does
    /// not count then. It cannot be granted later either: it is asked for
    /// under the lease that was valid before [`Self::withhold`], so it ends
    /// with the claim of `led`, and a claim under the next lease withholds the
    /// graph again.
    pub(super) fn serve(&self, cluster: &ClusterNode, graph: &GraphId, led: &Led) {
        let mut claims = self.claims.lock();
        let epoch = Some(led.commits.epoch());
        if let Some(claimed) = claims.get_mut(graph)
            && claimed.coming
            && leads(cluster, led)
        {
            claimed.coming = false;
            if claimed.epoch.is_none() {
                claims.remove(graph);
            }
        }
        let later = claims
            .get(graph)
            .is_some_and(|claimed| claimed.coming || claimed.epoch != epoch);
        if !later && !led.commits.has_ended() && !led.commits.in_doubt() {
            led.handle.withhold(false);
        }
    }

    /// Serves the replicas of `graph` through `led` from now on.
    pub(super) fn insert(&self, graph: GraphId, led: Arc<Led>) {
        let replaced = self.graphs.lock().insert(graph, led);
        if let Some(replaced) = replaced {
            replaced.commits.end();
        }
    }

    /// Stops leading `graph`: its replicas are refused, and no more of its
    /// writes commit. Returns the commit position, if this node knew it.
    pub(super) fn remove(&self, graph: &GraphId) -> Option<CommitPosition> {
        let removed = self.graphs.lock().remove(graph)?;
        removed.commits.end();
        removed.commits.progress().borrow().commit
    }

    /// Whether `graph` is led through `led` and not through a later one.
    pub(super) fn leads_through(&self, graph: &GraphId, led: &Arc<Led>) -> bool {
        let graphs = self.graphs.lock();
        graphs.get(graph).is_some_and(|now| Arc::ptr_eq(now, led))
    }

    /// Whether the replicas of the local graph `id` lag too much for a write
    /// (ADR 0039 decision 6).
    pub(crate) fn is_lagging(&self, id: &knotrel_runtime::GraphId) -> bool {
        let led = {
            let graphs = self.graphs.lock();
            if graphs.is_empty() {
                return false;
            }
            GraphId::new(id.as_str())
                .ok()
                .and_then(|id| graphs.get(&id).cloned())
        };
        led.is_some_and(|led| led.commits.refuses_for_lag())
    }

    /// Whether the writes of the local graph `id` wait for replicas.
    pub(crate) fn waits_for_replicas(&self, id: &knotrel_runtime::GraphId) -> bool {
        let graphs = self.graphs.lock();
        !graphs.is_empty() && GraphId::new(id.as_str()).is_ok_and(|id| graphs.contains_key(&id))
    }

    /// The graphs that this node leads.
    pub(super) fn led(&self) -> Vec<(GraphId, Arc<Led>)> {
        let graphs = self.graphs.lock();
        let led = graphs.iter();
        led.map(|(graph, led)| (graph.clone(), Arc::clone(led)))
            .collect()
    }

    /// Waits for its turn to apply a `replication` setting.
    pub(super) async fn setting(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.setting.lock().await
    }

    /// Whether this node claims `graph` and does not lead it yet.
    pub(super) fn is_waiting(&self, graph: &GraphId) -> bool {
        self.claims.lock().contains_key(graph)
    }

    /// Counts the graphs led here, and their replicas.
    pub(crate) fn counts(&self) -> Counts {
        let graphs: Vec<_> = self.graphs.lock().values().cloned().collect();
        let mut counts = Counts::default();
        for led in graphs {
            let status = led.commits.status();
            let accepts = u64::from(status.accepts_writes);
            counts.accepting += accepts;
            counts.refusing += 1 - accepts;
            let replicas = led.replicas.lock();
            let behind = led.commits.behind(&replicas.nodes);
            counts.furthest.records = counts.furthest.records.max(behind.records);
            counts.furthest.time = counts.furthest.time.max(behind.time);
            counts.blocked += u64::from(led.commits.is_blocked());
            for node in &replicas.nodes {
                let member = u64::from(status.in_sync.contains(node));
                counts.in_sync += member;
                counts.behind += 1 - member;
            }
        }
        counts
    }

    pub(crate) fn get(&self, graph: &GraphId) -> Option<Arc<Led>> {
        self.graphs.lock().get(graph).cloned()
    }

    /// The live registrations, read again if older than `at_most`.
    async fn registered(
        &self,
        cluster: &ClusterNode,
        at_most: Duration,
    ) -> Result<Arc<[identity::Registered]>, ControlPlaneError> {
        let mut known = self.registered.lock().await;
        if let Some((read, registered)) = &*known
            && read.elapsed() <= at_most
        {
            return Ok(Arc::clone(registered));
        }
        let read = Instant::now();
        let registrations = cluster.plane().nodes_with_creation().await?;
        let registered: Arc<[_]> = identity::registered(registrations).into();
        *known = Some((read, Arc::clone(&registered)));
        Ok(registered)
    }
}

/// One graph that this node leads, with what its replicas need.
///
/// It keeps the graph's handle, so the graph stays in memory: unloading it
/// would lose the gate that its writes commit through.
pub(crate) struct Led {
    commits: Arc<Commits>,
    handle: GraphHandle<GraphState>,
    log: Arc<dyn LogStore>,
    checkpoints: Arc<dyn CheckpointStore + Send + Sync>,
    replicas: Mutex<Replicas>,
    /// How much of the log is kept for a replica.
    max_retained: u64,
    /// Held while the graph's replica set is changed in etcd and taken in, so
    /// that its changes happen one after the other.
    changing: tokio::sync::Mutex<()>,
}

/// The graph's replicas, and up to where each has the log. The log keeps the
/// records after that position.
#[derive(Debug, Default)]
struct Replicas {
    nodes: BTreeSet<ClusterNodeId>,
    /// Those of `nodes` that are being replaced.
    leaving: BTreeSet<ClusterNodeId>,
    /// `None` without replicas.
    ack: Option<ReplicaAck>,
    holds: BTreeMap<ClusterNodeId, (HoldId, CommitPosition)>,
    /// Up to where each has the graph in memory, as it last said.
    applied: BTreeMap<ClusterNodeId, Option<CommitPosition>>,
}

/// How many graphs this node leads with replicas, and of these replicas.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Counts {
    pub(crate) accepting: u64,
    pub(crate) refusing: u64,
    pub(crate) in_sync: u64,
    pub(crate) behind: u64,
    /// The replica that is furthest behind, by records and by time.
    pub(crate) furthest: super::commit::Behind,
    /// The graphs with a write that waits for its commit with too few nodes in
    /// sync.
    pub(crate) blocked: u64,
}

impl std::fmt::Debug for Led {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Led")
            .field("commits", &self.commits)
            .field("replicas", &*self.replicas.lock())
            .finish_non_exhaustive()
    }
}

impl Led {
    /// The graph `handle` with its stores, whose writes commit through
    /// `commits` already.
    pub(super) fn new(
        commits: Arc<Commits>,
        handle: GraphHandle<GraphState>,
        (log, checkpoints): (Arc<dyn LogStore>, Arc<dyn CheckpointStore + Send + Sync>),
        max_retained: u64,
    ) -> Self {
        Self {
            commits,
            handle,
            log,
            checkpoints,
            replicas: Mutex::default(),
            max_retained,
            changing: tokio::sync::Mutex::default(),
        }
    }

    /// Takes in the graph's replicas, as this leader wrote them to etcd. The
    /// log no longer waits for the others. Blocking: it may remove segments.
    pub(super) fn set_replicas(&self, set: Option<&ReplicaSet>) {
        let nodes = set.map(|set| set.replicas.clone()).unwrap_or_default();
        let mut replicas = self.replicas.lock();
        replicas.ack = set.map(|set| set.ack);
        let gone = replicas
            .holds
            .extract_if(.., |node, _| !nodes.contains(node));
        for (_, (hold, _)) in gone {
            let _ = self.log.release_hold(hold);
        }
        replicas.applied.retain(|node, _| nodes.contains(node));
        replicas.nodes = nodes;
        replicas.leaving = set.map(|set| set.leaving.clone()).unwrap_or_default();
    }

    /// What the leader knows of its replicas, and up to where each has the
    /// graph in memory.
    pub(crate) fn status(&self) -> (Status, BTreeMap<ClusterNodeId, Option<CommitPosition>>) {
        let applied = self.replicas.lock().applied.clone();
        (self.commits.status(), applied)
    }

    /// Notes what `node` says to have in memory.
    fn has_applied(&self, node: &ClusterNodeId, applied: Option<u64>) {
        let mut replicas = self.replicas.lock();
        if replicas.nodes.contains(node) {
            let applied = applied.map(CommitPosition::new);
            replicas.applied.insert(node.clone(), applied);
        }
    }

    /// When the graph's writes are acknowledged; `None` once it has no
    /// replicas any more.
    pub(super) fn ack(&self) -> Option<ReplicaAck> {
        self.replicas.lock().ack
    }

    /// Waits for its turn to change the graph's replica set.
    pub(super) async fn change(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.changing.lock().await
    }

    pub(super) fn handle(&self) -> &GraphHandle<GraphState> {
        &self.handle
    }

    pub(super) fn commits(&self) -> &Commits {
        &self.commits
    }

    pub(super) fn replicas(&self) -> BTreeSet<ClusterNodeId> {
        self.replicas.lock().nodes.clone()
    }

    pub(super) fn leaving(&self) -> BTreeSet<ClusterNodeId> {
        self.replicas.lock().leaving.clone()
    }

    /// Whether the graph is being deleted or was quarantined. Its handle must
    /// go then: a deletion waits for it.
    pub(super) fn is_gone(&self) -> bool {
        matches!(
            self.handle.status(),
            GraphStatus::Deleting | GraphStatus::Quarantined
        )
    }

    /// Whether the graph failed on this node.
    pub(super) fn is_failed(&self) -> bool {
        self.handle.status() == GraphStatus::Failed
    }

    /// Whether the log after `position` is more than is kept for a replica.
    fn is_past_limit(&self, position: CommitPosition) -> bool {
        super::lag::retained(self.log.as_ref(), position) > self.max_retained
    }

    /// Lets go of the log that a replica needs once it is more than the limit
    /// (ADR 0041 decision 6): the replica starts a new copy if the records
    /// after its position are removed. Blocking.
    pub(super) fn limit_retained(&self) {
        let mut replicas = self.replicas.lock();
        let holds = &mut replicas.holds;
        let past = holds.extract_if(.., |_, (_, at)| self.is_past_limit(*at));
        for (node, (hold, at)) in past {
            tracing::warn!(
                graph_id = self.log.graph_id(),
                node = node.as_str(),
                position = at.get(),
                "a replica is too far behind: its part of the log is no longer kept"
            );
            let _ = self.log.release_hold(hold);
        }
    }

    fn has_replica(&self, node: &ClusterNodeId) -> bool {
        self.replicas.lock().nodes.contains(node)
    }

    /// Keeps the records after `position` for `node`, and no longer those
    /// before. Does nothing for a node that is no replica now. Blocking.
    fn hold(&self, node: &ClusterNodeId, position: CommitPosition) {
        let mut replicas = self.replicas.lock();
        let held = replicas.holds.get(node).copied();
        if !replicas.nodes.contains(node) || held.is_some_and(|(_, at)| at == position) {
            return;
        }
        // The new one first: nothing after `position` is ever unprotected.
        // Without one, a replica that falls behind starts a new copy.
        if !self.is_past_limit(position)
            && let Ok(hold) = self.log.place_hold(position)
        {
            replicas.holds.insert(node.clone(), (hold, position));
            if let Some((hold, _)) = held {
                let _ = self.log.release_hold(hold);
            }
        }
    }

    /// The newest checkpoint and the epoch at its position, as the body of
    /// an answer. The records after it are kept for `node`. Blocking.
    fn copy_for(&self, node: &ClusterNodeId) -> Result<Vec<u8>, TransferError> {
        let graph_id = self.log.graph_id();
        let checkpoints = Arc::clone(&self.checkpoints);
        let mut source = TransferSource::open(graph_id, checkpoints, Arc::clone(&self.log))?;
        let position = source.checkpoint().position;
        self.hold(node, position);
        let mut body = Head::Checkpoint {
            position: position.get(),
            epoch: self.log.epochs().epoch_at(position),
        }
        .line();
        source.write_checkpoint(&mut body)?;
        Ok(body)
    }
}

impl Drop for Led {
    fn drop(&mut self) {
        for (hold, _) in self.replicas.get_mut().holds.values() {
            let _ = self.log.release_hold(*hold);
        }
    }
}

/// The routes of this module, for the internal listener.
pub(crate) fn internal_routes(service: Service) -> Router {
    Router::new()
        .route(FETCH_ROUTE, post(fetch))
        .route(COPY_ROUTE, post(copy))
        .layer(DefaultBodyLimit::max(MAX_BODY))
        .with_state(service)
}

/// A refusal: its status, code and message.
#[derive(Debug)]
struct Refusal(StatusCode, &'static str, String);

impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        let error = serde_json::json!({"code": self.1, "message": self.2});
        (self.0, axum::Json(serde_json::json!({"error": error}))).into_response()
    }
}

fn invalid(what: &str) -> Refusal {
    let message = format!("invalid {what}");
    Refusal(StatusCode::BAD_REQUEST, "invalid_replica_request", message)
}

fn unavailable(reason: impl std::fmt::Display) -> Refusal {
    let reason = reason.to_string();
    Refusal(
        StatusCode::SERVICE_UNAVAILABLE,
        "replica_unavailable",
        reason,
    )
}

/// Whatever the reason, the replica reads the catalog again.
fn not_leading() -> Refusal {
    Refusal(
        StatusCode::CONFLICT,
        "not_leading",
        "this node does not lead the graph in the request's epoch".into(),
    )
}

/// The graph that a request of `node` in `epoch` may read.
async fn admitted(
    service: &Service,
    peer: Option<&PeerChain>,
    graph: &GraphId,
    node: &str,
    epoch: u64,
) -> Result<(ClusterNodeId, Arc<Led>), Refusal> {
    let refused = |message| Refusal(StatusCode::FORBIDDEN, "replica_refused", message);
    let cluster = service.cluster();
    let secured = cluster.and_then(|cluster| Some((cluster, cluster.internal_tls()?)));
    let Some((cluster, tls)) = secured else {
        return Err(refused("replication needs internal mutual TLS".into()));
    };
    let node = ClusterNodeId::new(node).map_err(|_| invalid("node"))?;
    let chain = peer.map_or(&[][..], |peer| &peer.0[..]);
    let leading = cluster.leading();
    let mut verified = Ok(());
    // A node that has just registered is not in the registrations read last.
    for at_most in [REGISTRATIONS_FOR, Duration::ZERO] {
        let registered = leading.registered(cluster, at_most).await;
        let registered = registered.map_err(unavailable)?;
        verified = identity::verify_client(&tls.current(), chain, &node, &registered);
        if verified.is_ok() {
            break;
        }
    }
    let refuse = |message: String| {
        crate::cluster::audit::Event::new(
            crate::cluster::audit::Kind::InternalPeerRefused,
            cluster,
        )
        .graph(graph)
        .refused(&message);
        refused(message)
    };
    if let Err(reason) = verified {
        tls.telemetry()
            .internal_tls_refusal(TlsSide::Listener, reason);
        return Err(refuse(format!(
            "the client certificate does not identify node {node}: {reason}"
        )));
    }
    let led = leading.get(graph).ok_or_else(not_leading)?;
    if !led.has_replica(&node) {
        return Err(refuse(format!("node {node} is not a replica of the graph")));
    }
    if !leads(cluster, &led) || led.commits.epoch().get() != epoch {
        return Err(not_leading());
    }
    Ok((node, led))
}

/// Whether this node holds the claim that `led` commits under, and its lease
/// is valid now.
pub(super) fn leads(cluster: &ClusterNode, led: &Led) -> bool {
    cluster.serving_epoch(led.handle.id()) == Some(led.commits.epoch())
}

/// Runs `work`, which reads files, off the async threads.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, Refusal> {
    let done = tokio::task::spawn_blocking(work).await;
    done.map_err(|_| unavailable("the task stopped unexpectedly"))
}

fn octets(body: Vec<u8>) -> Response {
    ([(header::CONTENT_TYPE, "application/octet-stream")], body).into_response()
}

/// `POST /internal/v1/replicas/{graph_id}/fetch`: confirms what the replica
/// has synced, then answers with the records after it and the commit
/// position, as soon as there is news of either or after [`WAIT`].
async fn fetch(
    State(service): State<Service>,
    peer: Option<Extension<PeerChain>>,
    Path(graph_id): Path<String>,
    body: Bytes,
) -> Result<Response, Refusal> {
    let graph = GraphId::new(&graph_id).map_err(|_| invalid("graph identifier"))?;
    let body: FetchBody = serde_json::from_slice(&body).map_err(|_| invalid("fetch"))?;
    let peer = peer.as_deref();
    let (node, led) = admitted(&service, peer, &graph, &body.node, body.epoch).await?;
    let fetch = body.fetch().ok_or_else(|| invalid("fetch"))?;
    match led.commits.fetch(&led.log.epochs(), &fetch) {
        FetchDecision::Records => {}
        FetchDecision::Diverged(to) => {
            return Ok(octets(Head::Diverged { to: to.get() }.line()));
        }
        FetchDecision::NewCopy => return Ok(octets(Head::NewCopy.line())),
        FetchDecision::Stale => return Err(not_leading()),
    }
    led.has_applied(&node, body.applied);
    let known = CommitPosition::new(body.commit);
    let mut progress = led.commits.progress();
    let news = progress.wait_for(|now| now.synced > fetch.end || now.commit > Some(known));
    // Without news the answer still tells the replica that its leader leads.
    let _ = tokio::time::timeout(WAIT, news).await;
    let now = *led.commits.progress().borrow();
    // After the wait: what a node without the claim says must not count.
    let cluster = service.cluster().ok_or_else(not_leading)?;
    if !leads(cluster, &led) {
        return Err(not_leading());
    }
    let answer = blocking(move || {
        led.hold(&node, fetch.end);
        let commit = now.commit.map(CommitPosition::get);
        let mut body = Head::Records { commit }.line();
        // Only what the rules know to be synced: a replica that confirmed
        // more would seem to have parted from this log.
        let end = Some(now.synced.max(fetch.end));
        match write_record_chunk(led.log.as_ref(), fetch.end, end, CHUNK_BYTES, &mut body) {
            Ok(_) => Ok(body),
            Err(TransferError::Gap { .. }) => Ok(Head::NewCopy.line()),
            Err(error) => Err(unavailable(error)),
        }
    });
    answer.await?.map(octets)
}

/// `POST /internal/v1/replicas/{graph_id}/copy`: lets the replica start the
/// copy it names, and answers with the graph's newest checkpoint. From then
/// on only that copy's fetches count.
async fn copy(
    State(service): State<Service>,
    peer: Option<Extension<PeerChain>>,
    Path(graph_id): Path<String>,
    body: Bytes,
) -> Result<Response, Refusal> {
    let graph = GraphId::new(&graph_id).map_err(|_| invalid("graph identifier"))?;
    let body: CopyBody = serde_json::from_slice(&body).map_err(|_| invalid("copy request"))?;
    let peer = peer.as_deref();
    let (node, led) = admitted(&service, peer, &graph, &body.node, body.epoch).await?;
    let id = body.copy().ok_or_else(|| invalid("copy identifier"))?;
    let cluster = service.cluster().ok_or_else(not_leading)?;
    let _alone = cluster.leading().copying.lock().await;
    led.commits.start_copy(&node, id).map_err(|_| {
        Refusal(
            StatusCode::CONFLICT,
            "replica_in_sync",
            format!("commits may count on the copy that node {node} had: remove it first"),
        )
    })?;
    let read = |led: Arc<Led>, node: ClusterNodeId| blocking(move || led.copy_for(&node));
    let copied = match read(Arc::clone(&led), node.clone()).await? {
        Err(TransferError::NoCheckpoint) => {
            let mode = crate::ServerMode::Standalone;
            let target = Target::Graph(Arc::new(ScopedGraph::new(led.handle.clone(), mode)));
            // If it fails, the second read says so.
            let _ = service.checkpoint(&target).await;
            read(Arc::clone(&led), node).await?
        }
        copied => copied,
    };
    let body = copied.map_err(unavailable)?;
    if !leads(cluster, &led) {
        return Err(not_leading());
    }
    Ok(octets(body))
}
