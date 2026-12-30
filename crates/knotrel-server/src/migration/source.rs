//! The source's write cutover ([ADR 0028] decisions 3 to 5).
//!
//! While a move is copying, the source serves the graph as usual. When the
//! destination asks it to cut over (the internal listener's cutover route),
//! the source:
//!
//! 1. closes the graph's [`Gates`] entry: every later write is refused with
//!    503 `graph_moving` and a `Retry-After` until the cutover bound passes,
//!    while reads keep being served;
//! 2. waits for the writes admitted before, which hold a [`WriteTicket`]
//!    until their job ends;
//! 3. records the final position P with [`SourceMove::enter_cutover`] once
//!    every admitted write ended ([`Final`]): a durable graph's log position,
//!    or, for a `source_managed` graph, a snapshot it takes then, whose
//!    identifier is P.
//!
//! The writes gated are a durable graph's mutations, and a `source_managed`
//! graph's imports, events and gaps; feeder sessions, heartbeats and
//! barriers are served, so a feeder's lease does not expire during the
//! cutover.
//!
//! A task then follows the move to its end with [`SourceMove::reconcile`]:
//! after an abort (or a move that never recorded P) the gate opens and
//! writes resume under the same epoch; after the commit the node stops
//! serving the graph, reads included, quarantines its copy, releases its
//! claim, and deletes the copy once the new owner claimed the graph: the
//! commit recorded in the catalog hands the graph over, and the new owner
//! claims it only once it installed its own copy, so this one is no longer
//! needed. Until that claim the copy stays quarantined. Losing the
//! control plane is neither: writes stay suspended until a read settles the
//! move.
//!
//! # Correctness
//!
//! A durable write takes its ticket before it is admitted and gives it back
//! when its worker ends, after the write was synced or refused, even if the
//! caller is gone. [`Gates::admit`] and the start of a cutover take the
//! same lock, so once the gate is closed no new ticket exists, and once the
//! count of tickets is zero every admitted write has ended: the durable
//! position then covers every confirmed write, and no later write is
//! confirmed while the gate stays closed. That is the precondition of
//! [`SourceMove::enter_cutover`].
//!
//! The gate does not replace fencing: a write admitted after the commit
//! (the gate opened once the claim was forgotten) is refused by the
//! runtime, which no longer finds the claim.
//!
//! # Cost
//!
//! Admitting a write and giving its ticket back are one hash map operation
//! each under a mutex: O(1) expected time. The map holds an entry only per
//! graph with writes in flight or in a cutover. The drain waits on a
//! notification, without polling.
//!
//! [ADR 0028]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use knotrel_cluster::{
    CutoverBound, CutoverPosition, Epoch, MigrationRecord, SourceMove, SourceStatus, Versioned,
};
use parking_lot::Mutex;

use super::transfer::Exports;
use crate::cluster::ClusterNode;
use crate::service::{Service, WeakService};

/// The `Retry-After` of a write refused while the outcome of a move is
/// unknown, and the least one given.
const UNSETTLED_RETRY_AFTER: Duration = Duration::from_secs(1);

/// How often the follow task reads the migration record.
const FOLLOW_EVERY: Duration = Duration::from_millis(200);

/// The longest pause between two reads of a handed-over graph's catalog
/// entry while its new owner has not claimed it: from [`FOLLOW_EVERY`],
/// each read doubles the pause up to this.
const CLAIMED_EVERY_MAX: Duration = Duration::from_secs(2);

/// The write gates of the graphs this node serves, keyed by graph
/// identifier. A graph has an entry only while it has writes in flight or
/// is in a cutover.
#[derive(Debug, Default)]
pub(crate) struct Gates {
    graphs: Mutex<HashMap<Arc<str>, Gate>>,
    /// Woken whenever a graph's last ticket is given back.
    drained: tokio::sync::Notify,
}

/// One graph's gate.
#[derive(Debug, Default)]
struct Gate {
    /// Why writes are refused; `None` while they are admitted.
    closed: Option<Closed>,
    /// The tickets held by admitted writes.
    in_flight: usize,
    /// The cutover of the move at this epoch, if one started.
    cutover: Option<(Epoch, SourceStatus)>,
}

/// Why a gate refuses writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Closed {
    /// In the cutover, until the bound passes at this instant.
    Until(Instant),
    /// The outcome of the move is unknown.
    Unsettled,
}

impl Closed {
    /// The `Retry-After` of a refused write at `now`.
    fn retry_after(self, now: Instant) -> Duration {
        match self {
            Self::Until(deadline) => deadline
                .saturating_duration_since(now)
                .max(UNSETTLED_RETRY_AFTER),
            Self::Unsettled => UNSETTLED_RETRY_AFTER,
        }
    }
}

/// An admitted write: the cutover waits for it. Given back when dropped.
#[derive(Debug)]
pub(crate) struct WriteTicket {
    gates: Arc<Gates>,
    graph: Arc<str>,
}

impl Drop for WriteTicket {
    fn drop(&mut self) {
        let mut graphs = self.gates.graphs.lock();
        let gate = graphs
            .get_mut(&self.graph)
            .expect("a gate with tickets in flight is kept");
        gate.in_flight -= 1;
        if gate.in_flight == 0 {
            if gate.closed.is_none() && gate.cutover.is_none() {
                graphs.remove(&self.graph);
            }
            self.gates.drained.notify_waiters();
        }
    }
}

impl Gates {
    /// Admits a write of `graph` at `now`, or refuses it with the
    /// `Retry-After` of its 503 `graph_moving` answer.
    pub(crate) fn admit(
        self: &Arc<Self>,
        graph: &str,
        now: Instant,
    ) -> Result<WriteTicket, Duration> {
        let mut graphs = self.graphs.lock();
        let gate = graphs.entry(graph.into()).or_default();
        if let Some(closed) = gate.closed {
            return Err(closed.retry_after(now));
        }
        gate.in_flight += 1;
        Ok(WriteTicket {
            gates: Arc::clone(self),
            graph: graph.into(),
        })
    }

    /// Starts the cutover of `graph` at `epoch`: closes its gate until
    /// `deadline`. Returns the status of the cutover already started at
    /// that epoch, if any, without changing it.
    fn begin(&self, graph: &str, epoch: Epoch, deadline: Instant) -> Result<(), SourceStatus> {
        let mut graphs = self.graphs.lock();
        let gate = graphs.entry(graph.into()).or_default();
        if let Some((started, status)) = gate.cutover
            && started == epoch
        {
            return Err(status);
        }
        gate.closed = Some(Closed::Until(deadline));
        gate.cutover = Some((epoch, SourceStatus::Draining));
        Ok(())
    }

    /// Records the status of `graph`'s cutover and closes or opens its gate
    /// to match: writes stay refused until the move resumed or ended.
    fn record(&self, graph: &str, epoch: Epoch, status: SourceStatus, deadline: Instant) {
        let mut graphs = self.graphs.lock();
        let gate = graphs.entry(graph.into()).or_default();
        gate.closed = match status {
            SourceStatus::Draining | SourceStatus::Cutover { .. } => Some(Closed::Until(deadline)),
            SourceStatus::Uncertain => Some(Closed::Unsettled),
            // Writes resume, or the runtime refuses them without the claim.
            SourceStatus::Resumed
            | SourceStatus::HandedOver
            | SourceStatus::Released
            | SourceStatus::Lost => None,
        };
        gate.cutover = match status {
            SourceStatus::Resumed | SourceStatus::Released | SourceStatus::Lost => None,
            _ => Some((epoch, status)),
        };
        if gate.closed.is_none() && gate.cutover.is_none() && gate.in_flight == 0 {
            graphs.remove(graph);
        }
    }

    /// Whether a graph's write cutover is stuck at `now`: its bound passed
    /// and writes are still refused, or its outcome is unknown
    /// (`GET /ready/cluster`). O(graphs with a gate entry): those with
    /// writes in flight or in a cutover.
    pub(crate) fn stuck(&self, now: Instant) -> bool {
        self.graphs.lock().values().any(|gate| match gate.closed {
            Some(Closed::Until(deadline)) => now >= deadline,
            Some(Closed::Unsettled) => true,
            None => false,
        })
    }

    /// Starts the cutover of `graph` at `epoch` until `deadline`, or
    /// records `status` for it, as a move would ([`Self::begin`],
    /// [`Self::record`]).
    #[cfg(test)]
    pub(crate) fn set_for_test(
        &self,
        graph: &str,
        epoch: Epoch,
        status: Option<SourceStatus>,
        deadline: Instant,
    ) {
        match status {
            None => self.begin(graph, epoch, deadline).unwrap(),
            Some(status) => self.record(graph, epoch, status, deadline),
        }
    }

    /// The number of admitted writes of `graph` still running.
    fn in_flight(&self, graph: &str) -> usize {
        self.graphs
            .lock()
            .get(graph)
            .map_or(0, |gate| gate.in_flight)
    }

    /// Waits until no admitted write of `graph` is running.
    async fn drained(&self, graph: &str) {
        loop {
            let notified = self.drained.notified();
            let mut notified = std::pin::pin!(notified);
            notified.as_mut().enable();
            if self.in_flight(graph) == 0 {
                return;
            }
            notified.await;
        }
    }
}

/// Admits a replace of `graph`'s files, by a backup or an import, on this
/// node, which serves it, in cluster mode: refused while a move of the graph
/// from this node is open, copying included, since the copy follows the
/// graph's log. The ticket is held until the replace ends, so a cutover
/// waits for it.
///
/// # Errors
///
/// 409 `graph_replicated` for a graph with replicas, 503 `graph_moving` while
/// a move is open or in its cutover, 503
/// `graph_owner_unavailable` if the control plane cannot be read.
pub(crate) async fn admit_replace(
    cluster: &ClusterNode,
    graph: &knotrel_runtime::GraphId,
) -> Result<WriteTicket, Box<axum::response::Response>> {
    let ticket = cluster
        .gates()
        .admit(graph.as_str(), cluster.now())
        .map_err(|retry_after| Box::new(crate::cluster::moving(retry_after)))?;
    if cluster.leading().waits_for_replicas(graph) {
        return Err(Box::new(crate::cluster::replicated()));
    }
    let open = cluster
        .plane()
        .migration(crate::cluster::cluster_graph(graph))
        .await
        .map_err(|_| Box::new(crate::cluster::owner_unavailable()))?
        .is_some_and(|record| {
            !record.value.state.is_terminal() && record.value.source == *cluster.node_id()
        });
    if open {
        return Err(Box::new(crate::cluster::moving(cluster.cutover())));
    }
    Ok(ticket)
}

/// The source's cutover of one move: what its follow task needs.
struct Cutover {
    /// The node's service, which deletes the copy once it is handed over.
    service: WeakService,
    cluster: ClusterNode,
    exports: Arc<Exports>,
    tenant: knotrel_runtime::TenantId,
    graph: knotrel_cluster::GraphId,
    epoch: Epoch,
    /// How P is recorded; `None` after a restart, when no P is recorded.
    last: Option<Final>,
}

/// How the source records the final position P once every admitted write
/// ended (ADR 0028 decision 3).
pub(crate) enum Final {
    /// A durable graph: P is its durable position, read from the graph once
    /// the writes ended, never from a log opened before: an import or a
    /// replace among those writes installs another log. The handle keeps the
    /// graph, resident when the cutover starts, in memory until it ends.
    Log(knotrel_runtime::GraphHandle<crate::service::GraphState>),
    /// A `source_managed` graph: P is the identifier of a snapshot taken
    /// then, which carries its generation, state version, source position
    /// and delivery state.
    Snapshot(Snapshotter),
}

/// Takes the snapshot of a `source_managed` graph whose identifier is P,
/// once: a later attempt to record P answers the same snapshot.
pub(crate) struct Snapshotter {
    service: crate::service::Service,
    handle: knotrel_runtime::GraphHandle<crate::service::GraphState>,
    /// The graph's snapshot directory.
    path: std::path::PathBuf,
    taken: tokio::sync::Mutex<Option<CutoverPosition>>,
}

impl Snapshotter {
    /// The snapshots of `handle`'s graph, in directory `path`, on `service`.
    pub(crate) fn new(
        service: crate::service::Service,
        handle: knotrel_runtime::GraphHandle<crate::service::GraphState>,
        path: std::path::PathBuf,
    ) -> Self {
        Self {
            service,
            handle,
            path,
            taken: tokio::sync::Mutex::new(None),
        }
    }

    /// The snapshot's identifier, taking it on the first call; `None` if it
    /// cannot be taken (logged), for example while another snapshot is in
    /// progress: P is then not recorded, and the move aborts once the bound
    /// passes.
    pub(super) async fn take(&self) -> Option<CutoverPosition> {
        let mut taken = self.taken.lock().await;
        if taken.is_none() {
            let created = super::image::snapshot(&self.service, &self.handle, &self.path).await;
            warn_failed(
                self.handle.id().as_str(),
                "taking the cutover snapshot",
                created.as_ref(),
            );
            *taken = created.ok().map(CutoverPosition);
        }
        *taken
    }
}

/// Cuts the writes of `record`'s graph over to its destination, on this
/// node, its source: closes the gate, waits for the admitted writes and
/// records P as `last` says (see the module documentation). Returns the source's status; unless the move is settled,
/// a task follows it to its end.
///
/// A second call for the same move answers the current status of the first
/// one and changes nothing.
pub(crate) async fn cut_over(
    service: &Service,
    exports: &Arc<Exports>,
    record: Versioned<MigrationRecord>,
    tenant: knotrel_runtime::TenantId,
    last: Final,
) -> SourceStatus {
    let cluster = service
        .cluster()
        .expect("a move's source is in cluster mode");
    let gates = cluster.gates();
    let plane = Arc::clone(cluster.plane());
    let bound = bound(cluster);
    let cutover = Cutover {
        service: service.downgrade(),
        cluster: cluster.clone(),
        exports: Arc::clone(exports),
        tenant,
        graph: record.value.graph.clone(),
        epoch: record.value.epoch,
        last: Some(last),
    };
    let key = cutover.graph.as_str();
    let now = cluster.now();
    let deadline = now + Duration::from_millis(bound.as_millis());
    if let Err(status) = gates.begin(key, cutover.epoch, deadline) {
        return status;
    }
    let mut source = match SourceMove::suspend(record, cluster.node_id(), bound, now) {
        Ok(source) => source,
        // Not this node's move, or no longer copying.
        Err(_) => {
            gates.record(key, cutover.epoch, SourceStatus::Lost, now);
            return SourceStatus::Lost;
        }
    };
    let wait = source.deadline().saturating_duration_since(cluster.now());
    let drained = tokio::time::timeout(wait, gates.drained(key)).await.is_ok();
    let position = if drained {
        cutover.position().await
    } else {
        None
    };
    let result = match position {
        Some(position) => {
            source
                .enter_cutover(plane.as_ref(), position, cluster.now())
                .await
        }
        // The bound passed first, or the snapshot failed: P is not
        // recorded, so the move aborts once the bound passes.
        None => source.reconcile(plane.as_ref(), cluster.now()).await,
    };
    warn_failed(
        cutover.graph.as_str(),
        "recording the cutover position",
        result,
    );
    let status = source.status();
    if !cutover.settle(&mut source).await {
        tokio::spawn(cutover.follow(source));
    }
    status
}

/// The cluster's cutover bound (`KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS`).
pub(super) fn bound(cluster: &ClusterNode) -> CutoverBound {
    CutoverBound::from_millis(
        u64::try_from(cluster.cutover().as_millis()).unwrap_or(CutoverBound::MAX_MS),
    )
    .unwrap_or_default()
}

/// Follows, on this node, its source, a move that [`SourceMove::recover`]
/// resolved after a restart, to its end, as [`cut_over`] does: a cutover
/// left by the previous process aborts once the bound passes again, and a
/// commit deletes the local copy. Returns the move's status.
///
/// A restarted node holds no claim, so it admits no write meanwhile, and
/// never records P: [`SourceMove::recover`] answers no draining move.
pub(crate) async fn follow_recovered(
    service: &Service,
    tenant: knotrel_runtime::TenantId,
    mut source: SourceMove,
) -> SourceStatus {
    let cluster = service
        .cluster()
        .expect("a move's source is in cluster mode");
    let record = &source.record().value;
    let cutover = Cutover {
        service: service.downgrade(),
        cluster: cluster.clone(),
        exports: Arc::default(),
        tenant,
        graph: record.graph.clone(),
        epoch: record.epoch,
        last: None,
    };
    let status = source.status();
    if !cutover.settle(&mut source).await {
        tokio::spawn(cutover.follow(source));
    }
    status
}

/// Clears, on control-plane layout 2, the migration record of `graph` this
/// node wrote as source, once the move ended: aborted, or committed and
/// claimed since by the destination (or the graph gone from the catalog).
/// A committed record stays until the claim, so a destination restarted
/// meanwhile still finds its committed move. On layout 1 the destination
/// clears the record, and nothing is done here.
///
/// Costs one read of the record, one of the catalog entry for a committed
/// record, and one transaction when it clears.
///
/// # Errors
///
/// The control plane's errors other than conflicts: the record changed
/// meanwhile, so a later call decides again.
pub(crate) async fn clear_ended(
    cluster: &ClusterNode,
    graph: &knotrel_cluster::GraphId,
) -> Result<(), knotrel_cluster::ControlPlaneError> {
    if !cluster.layout2() {
        return Ok(());
    }
    let plane = cluster.plane();
    let Some(record) = plane.migration(graph.clone()).await? else {
        return Ok(());
    };
    if record.value.source != *cluster.node_id() {
        return Ok(());
    }
    let ended = match record.value.state {
        knotrel_cluster::MigrationState::Aborted => true,
        knotrel_cluster::MigrationState::Committed { .. } => plane
            .graph(graph.clone())
            .await?
            .is_none_or(|entry| entry.value.epoch > record.value.epoch),
        knotrel_cluster::MigrationState::Copying
        | knotrel_cluster::MigrationState::Cutover { .. } => false,
    };
    if !ended {
        return Ok(());
    }
    match plane.clear_migration(graph.clone(), record.revision).await {
        Ok(()) | Err(knotrel_cluster::ControlPlaneError::Conflict(_)) => Ok(()),
        Err(error) => Err(error),
    }
}

/// Logs the failure of a step of a move on `graph`; the next step retries.
pub(super) fn warn_failed<T, E: std::fmt::Display>(graph: &str, step: &str, result: Result<T, E>) {
    if let Err(error) = result {
        tracing::warn!(%graph, %error, step, "a step of the move failed; retrying");
    }
}

impl Cutover {
    /// Deletes, in the background, the copy this node handed over by the
    /// committed move, once the new owner claimed the graph, while the
    /// service is alive. Until then the copy stays quarantined: the new
    /// owner claims only once it installed its own, so a destination that
    /// cannot install it leaves this copy in place.
    fn remove_copy(&self) {
        let local = knotrel_runtime::GraphId::parse(self.graph.as_str());
        let local = local.expect("cluster graph identifiers are local ones");
        let (service, tenant) = (self.service.clone(), self.tenant.clone());
        let (graph, epoch) = (self.graph.clone(), self.epoch);
        tokio::spawn(async move {
            let mut pause = FOLLOW_EVERY;
            loop {
                let Some(alive) = service.upgrade() else {
                    return;
                };
                match claimed_since(&alive, &graph, epoch).await {
                    Some(claimed @ (Claimed::ByOwner | Claimed::ByLeader)) => {
                        if let Some(cluster) = alive.cluster() {
                            let cleared = clear_ended(cluster, &graph).await;
                            warn_failed(graph.as_str(), "clearing the migration record", cleared);
                        }
                        // This node replicates the graph now, and its replica
                        // starts from this copy.
                        if claimed == Claimed::ByLeader {
                            return;
                        }
                        return crate::graphs::remove_handed_over(&alive, tenant, local).await;
                    }
                    // Gone from the catalog: the copy stays quarantined,
                    // and nothing is left to wait for.
                    None => return,
                    Some(Claimed::NotYet) => {}
                }
                drop(alive);
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(CLAIMED_EVERY_MAX);
            }
        });
    }

    /// P, once every admitted write ended ([`Final`]); `None` after a
    /// restart, or if the graph cannot be read or its snapshot taken.
    async fn position(&self) -> Option<CutoverPosition> {
        match self.last.as_ref()? {
            // A graph that cannot be read records no P: the move aborts
            // once the bound passes.
            Final::Log(handle) => handle
                .read_now(crate::service::GraphState::durable_position)
                .ok()
                .flatten()
                .map(CutoverPosition),
            Final::Snapshot(snapshotter) => snapshotter.take().await,
        }
    }

    /// Follows the move until it is settled, every [`FOLLOW_EVERY`]: records
    /// P again while it was not delivered and every admitted write ended,
    /// else reads the record.
    async fn follow(self, mut source: SourceMove) {
        loop {
            tokio::time::sleep(FOLLOW_EVERY).await;
            self.step(&mut source).await;
            if self.settle(&mut source).await {
                return;
            }
        }
    }

    /// One step of [`Self::follow`].
    async fn step(&self, source: &mut SourceMove) {
        let plane = Arc::clone(self.cluster.plane());
        let now = self.cluster.now();
        let drained = self.cluster.gates().in_flight(self.graph.as_str()) == 0;
        let position = if drained && source.status() == SourceStatus::Draining {
            self.position().await
        } else {
            None
        };
        let result = match position {
            Some(position) => source.enter_cutover(plane.as_ref(), position, now).await,
            None => source.reconcile(plane.as_ref(), now).await,
        };
        warn_failed(self.graph.as_str(), "following the move", result);
    }

    /// Applies the move's status to the gate and, once it ended, to the
    /// node: after the commit, once the claim is released, deletes the copy
    /// in the background once the new owner claimed the graph
    /// ([`Self::remove_copy`]). Returns
    /// whether nothing is left to do.
    async fn settle(&self, source: &mut SourceMove) -> bool {
        let key = self.graph.as_str();
        let gates = self.cluster.gates();
        if source.status() == SourceStatus::HandedOver {
            // Stop serving the graph, reads included, before the claim goes.
            self.cluster.forget(key);
            self.cluster.quarantine_durably(&self.tenant, key).await;
            self.exports.close(&self.graph);
            let plane = Arc::clone(self.cluster.plane());
            let released = source.release(plane.as_ref()).await;
            let event = crate::cluster::audit::Event::new(
                crate::cluster::audit::Kind::Release,
                &self.cluster,
            )
            .graph(&self.graph)
            .epoch(self.epoch);
            // From `HandedOver`, a release answers `Ok` only once released.
            match &released {
                Ok(_) => event.applied("handed over to the move's destination"),
                Err(error) => event.failed(error),
            }
            warn_failed(self.graph.as_str(), "releasing the claim", released);
            if source.status() == SourceStatus::Released {
                self.remove_copy();
            }
        }
        let status = source.status();
        gates.record(key, self.epoch, status, source.deadline());
        match status {
            SourceStatus::Resumed | SourceStatus::Lost => {
                self.exports.close(&self.graph);
                let cleared = clear_ended(&self.cluster, &self.graph).await;
                warn_failed(
                    self.graph.as_str(),
                    "clearing the migration record",
                    cleared,
                );
                tracing::info!(graph = %self.graph, ?status, "the move ended without a commit");
                crate::cluster::audit::Event::new(
                    crate::cluster::audit::Kind::MoveAbort,
                    &self.cluster,
                )
                .graph(&self.graph)
                .epoch(self.epoch)
                .applied("the move ended without a commit; the source keeps or lost the graph");
                true
            }
            SourceStatus::Released => {
                tracing::info!(graph = %self.graph, "the move committed; the claim is released");
                crate::cluster::audit::Event::new(
                    crate::cluster::audit::Kind::MoveCommit,
                    &self.cluster,
                )
                .graph(&self.graph)
                .epoch(self.epoch)
                .applied("the move committed; the source released its claim");
                true
            }
            SourceStatus::Draining
            | SourceStatus::Cutover { .. }
            | SourceStatus::Uncertain
            | SourceStatus::HandedOver => false,
        }
    }
}

/// Who has a graph that this node handed over.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Claimed {
    /// Its new owner has not claimed it, or the catalog cannot be read.
    NotYet,
    ByOwner,
    /// Its new owner leads it, with a replica on this node.
    ByLeader,
}

/// Whether graph `graph`, handed over at epoch `epoch`, was claimed since at a
/// newer epoch, which the new owner does only once it installed its copy, and
/// `None` once the entry is gone. A missing entry never deletes anything
/// (ADR 0026 decision 5): the copy then stays quarantined until the operator
/// removes it.
async fn claimed_since(
    service: &Service,
    graph: &knotrel_cluster::GraphId,
    epoch: Epoch,
) -> Option<Claimed> {
    let cluster = service.cluster().expect("a source runs in cluster mode");
    let Ok(entry) = cluster.entry(graph.clone()).await else {
        return Some(Claimed::NotYet);
    };
    let entry = entry?.value;
    if entry.epoch <= epoch {
        return Some(Claimed::NotYet);
    }
    let set = entry.replica_set.as_ref();
    let replica = set.is_some_and(|set| set.replicas.contains(cluster.node_id()));
    Some(if replica {
        Claimed::ByLeader
    } else {
        Claimed::ByOwner
    })
}

#[cfg(test)]
#[path = "source_tests.rs"]
mod tests;
