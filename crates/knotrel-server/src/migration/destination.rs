//! The destination's side of a planned move: it coordinates the move and
//! takes the graph over ([ADR 0028] decisions 1 to 4).
//!
//! [`migrate`] moves a durable graph, or a `source_managed` graph persisted
//! as snapshots, from its owner, the source, to this node. A durable graph
//! moves as its log:
//!
//! 1. opens the migration record ([`DestinationMove::begin`]) with a new
//!    transfer token; on control-plane layout 2, where only the source
//!    writes the record, the source opens it, and later commits, aborts and
//!    clears it, at this node's request ([`ViaSource`]);
//! 2. copies the source's newest checkpoint and the later log records over
//!    the source's internal listener ([`HttpPeer`], [`CopyDriver`]), while
//!    the source keeps serving; a gap (the source checkpointed again) starts
//!    the copy over;
//! 3. asks the source to cut its writes over, which answers the final
//!    position P;
//! 4. receives the records up to P and publishes the copy at P, then
//!    commits ([`DestinationMove::commit`]): the catalog names this node;
//! 5. installs the copy as an ordinary durable graph of this node (its
//!    recovery restores the checkpoint and replays the records), claims
//!    epoch e + 1 once the source released its claim
//!    ([`crate::cluster::ClusterNode::take_over`]), and clears the record.
//!
//! A `source_managed` graph moves as one snapshot ([`super::image`]): the
//! source takes it at the cutover and answers its identifier as P; this
//! node receives its image into the copy, publishes the copy at P, commits,
//! and installs the graph restored from that snapshot, which carries its
//! generation, state version, source position and delivery state. The
//! graph is `catching_up` until the feeder's next barrier.
//!
//! Before step 1 the graph's place in this node's registry is reserved
//! ([`Move::reserve`]): a node that cannot hold one more graph of the
//! tenant (`KNOTREL_TENANT_MAX_GRAPHS`) refuses the move before the source
//! stops its writes. The place stays reserved until the graph is installed
//! in it, across failed attempts and recovery rounds, so the installation
//! after the commit cannot fail on that count.
//!
//! Until step 4 any failure aborts the move: the source resumes its writes,
//! and the copy is deleted. After the commit the move only goes forward:
//! until the claim, this node answers 503 `graph_moving`. A failure after
//! the commit keeps the copy and the reserved place, and a task of its own
//! takes the graph over until it is claimed here ([`take_over_committed`]),
//! without holding up the other move requests.
//!
//! Before step 1 the move's intent file is written durably
//! ([`intent_file`]); it is removed once the move ended. A restarted node
//! finds every move it may have opened by that file or by its copy, and
//! [`recover`] resolves it: a move that did not commit is aborted, a
//! committed one is installed and claimed. The installation keeps the copy
//! whole until the graph is published, so a crash at any point leaves
//! either the copy or the graph (see [`install_blocking`]).
//!
//! [ADR 0028]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md

use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use knotrel_cluster::{
    ClusterNodeId, ControlPlane, ControlPlaneError, CutoverPosition, DestinationMove,
    DestinationStatus, Epoch, TransferRequest,
};
use knotrel_runtime::{
    Authority, CataloguedGraph, GraphKind, LoadingGraph, Persistence, Residency,
};
use knotrel_storage::transfer::{
    CopyOptions, CopyState, delete_migration_copy, read_copy_mark, verify_migration_copy,
};
use knotrel_storage::wal::CommitPosition;

use super::image::Kind;
use super::peer::HttpPeer;
use super::source::warn_failed;
use super::transfer::{CopyDriver, CopyError, PeerError, TransferPeer, copy_dir, intent_file};
use super::via_source::ViaSource;
use crate::graphs::Graphs;
use crate::replication::switchover::Decided;
use crate::service::{GraphState, Service};

/// How many times a copy starts over after a gap before the move aborts.
const COPY_ATTEMPTS: usize = 3;

/// The pause between two reads of a move that is not settled yet.
const SETTLE_EVERY: Duration = Duration::from_millis(100);

/// How many reads a cutover or a commit waits for before giving up; with
/// [`SETTLE_EVERY`], about ten seconds beyond the source's answers.
const SETTLE_ROUNDS: usize = 100;

/// The longest pause between two attempts to take over a committed move
/// ([`take_over_committed`]): from [`SETTLE_EVERY`], each failed attempt
/// doubles the pause up to this.
const TAKE_OVER_MAX: Duration = Duration::from_secs(30);

/// How many reads of the claim [`Move::claim`] waits for, every
/// [`SETTLE_EVERY`], while the source still holds its claim: about ten
/// seconds, then a later attempt claims.
const CLAIM_ROUNDS: usize = 100;

/// A completed move.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Moved {
    /// The epoch this node claimed, e + 1.
    pub(crate) epoch: Epoch,
    /// The final position P: the graph's log continues after it here, or,
    /// for a `source_managed` graph, the identifier of the snapshot it
    /// moved as, on the source.
    pub(crate) position: CommitPosition,
}

/// Why a move did not complete.
#[derive(Debug)]
pub(crate) enum MoveError {
    /// The move cannot start: cluster mode is off, the graph is unknown,
    /// does not move (see [`super::image::kind`]) or is already here, or its
    /// owner is not registered; or, at the cutover, the source found that
    /// the graph cannot move now (the move was aborted then).
    Refused(String),
    /// The control plane failed. Before the commit the move was aborted (or
    /// will be, once the bound passes); after it, the move goes on.
    ControlPlane(ControlPlaneError),
    /// The copy failed; the move was aborted.
    Copy(CopyError),
    /// The move was aborted, by the source (its admitted writes outlasted
    /// the bound) or another node, or the graph went elsewhere.
    Ended,
    /// The outcome of the cutover or the commit stayed unknown: the move is
    /// left as it is (the copy is kept) for a later reconciliation.
    Unsettled,
    /// The move committed, but the copy could not be installed here yet.
    Install(String),
}

impl fmt::Display for MoveError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Refused(reason) => write!(f, "the move cannot start: {reason}"),
            Self::ControlPlane(error) => write!(f, "the control plane failed: {error}"),
            Self::Copy(error) => write!(f, "the copy failed: {error}"),
            Self::Ended => f.write_str("the move was aborted, or the graph went elsewhere"),
            Self::Unsettled => f.write_str("the outcome of the move is not known yet"),
            Self::Install(reason) => {
                write!(f, "the committed copy cannot be installed yet: {reason}")
            }
        }
    }
}

impl From<ControlPlaneError> for MoveError {
    fn from(error: ControlPlaneError) -> Self {
        Self::ControlPlane(error)
    }
}

impl From<CopyError> for MoveError {
    fn from(error: CopyError) -> Self {
        Self::Copy(error)
    }
}

/// What the move of one graph works with.
struct Move<'a> {
    service: &'a Service,
    graphs: &'a Graphs,
    cluster: &'a crate::cluster::ClusterNode,
    /// The graph's identifier, in the runtime and the catalog.
    id: knotrel_runtime::GraphId,
    tenant: knotrel_runtime::TenantId,
    record: crate::cluster::CatalogRecord,
    /// How the graph moves.
    kind: Kind,
    /// Whether this node takes the graph over with its replica
    /// ([`crate::replication::switchover`]).
    replicated: bool,
    /// The data directory's root: copies live under it.
    root: &'a Path,
    /// How many reads a cutover or a commit waits for: [`SETTLE_ROUNDS`].
    rounds: usize,
    /// The plane the move's steps go to: the node's own, or on layout 2 a
    /// [`ViaSource`] that sends the steps the source writes to the source.
    plane: Arc<dyn ControlPlane>,
}

/// Moves graph `graph_id` from its owner to this node (see the
/// module documentation) and returns the claimed epoch and P.
///
/// # Errors
///
/// [`MoveError`]: before the commit the move is aborted, the copy deleted
/// and the graph's reserved place given up (unless the outcome is
/// [`MoveError::Unsettled`], which keeps both). After it, an error leaves
/// the copy and the place for a later takeover ([`take_over_committed`]):
/// [`MoveError::Install`] when the copy cannot be installed yet,
/// [`MoveError::Unsettled`] when the source's claim stays, and
/// [`MoveError::Ended`] when the record went to another move.
pub(crate) async fn migrate(
    service: &Service,
    graphs: &Graphs,
    graph_id: &str,
) -> Result<Moved, MoveError> {
    let refused = |reason: &str| MoveError::Refused(reason.to_owned());
    let cluster = service
        .cluster()
        .ok_or_else(|| refused("cluster mode is off"))?;
    let id = crate::graphs::graph_id(graph_id).ok_or_else(|| refused("not a graph identifier"))?;
    let graph = crate::cluster::cluster_graph(&id);
    let entry = cluster
        .entry(graph.clone())
        .await?
        .ok_or_else(|| refused("the catalog has no such graph"))?
        .value;
    if cluster.owns_entry(&entry) {
        return Err(refused("this node already owns the graph"));
    }
    let registration = cluster
        .plane()
        .node(entry.owner.clone())
        .await?
        .ok_or_else(|| refused("the owner is not registered"))?
        .value;
    // Before the migration record is written, so nothing changes on either
    // node (ADR 0034 decision 4).
    if let Some(reason) = cluster.mixed_internal_tls(&registration.node, &registration.internal_url)
    {
        return Err(refused(&reason));
    }
    let mut this = Move::of(service, graphs, cluster, id, &entry)
        .ok_or_else(|| refused("only durable and external/snapshot graphs move"))?;
    if this.kept() {
        // A copy this node handed over earlier, quarantined: the catalog
        // cleanup of ADR 0031 removes it first.
        return Err(refused("this node keeps an earlier copy of the graph"));
    }
    // Held until the installation, across its attempts, or given up when
    // the move ends without the commit. A replica opens the graph before the
    // commit instead.
    if !this.replicated {
        this.reserve().map_err(|error| {
            MoveError::Refused(format!("this node cannot take the graph: {error}"))
        })?;
    }
    if let Err(error) = this.record_intent() {
        cluster.release_move_slot(&this.id);
        return Err(MoveError::Refused(format!(
            "the move cannot be recorded here: {error}"
        )));
    }
    if cluster.layout2() {
        // Only the source writes the record (ADR 0037 decision 3).
        let source = Some((registration.node.clone(), registration.internal_url.clone()));
        let (root, id) = (this.root.to_path_buf(), this.id.as_str().to_owned());
        this.plane = Arc::new(ViaSource::new(
            Arc::clone(cluster.plane()),
            cluster.internal_client(),
            source,
            cluster.node_id().clone(),
            entry.epoch,
            None,
            Box::new(move |token| write_intent(&root, &id, token.as_bytes())),
        ));
    }
    let begun = DestinationMove::begin(
        this.plane(),
        graph.clone(),
        entry.owner,
        cluster.node_id().clone(),
    )
    .await;
    let event = crate::cluster::audit::Event::new(crate::cluster::audit::Kind::MoveStart, cluster)
        .graph(&this.id);
    let mut mv = match begun {
        Ok(mv) => {
            event.epoch(mv.epoch()).applied(if cluster.layout2() {
                "migration record opened by the source for the destination"
            } else {
                "migration record opened by the destination"
            });
            mv
        }
        Err(error) => {
            event.failed(&error);
            // After a lost answer the record may exist: recovery aborts it.
            if !matches!(error, ControlPlaneError::OutcomeUnknown(_)) {
                this.forget_intent();
            }
            cluster.release_move_slot(&this.id);
            return Err(error.into());
        }
    };
    let request = TransferRequest {
        graph,
        epoch: mv.epoch(),
        destination: cluster.node_id().clone(),
        token: mv.token().expect("a new move has a token").expose_hex(),
    };
    let position = match this
        .copy(
            &mut mv,
            request,
            &registration.node,
            &registration.internal_url,
        )
        .await
    {
        Ok(position) => position,
        Err(error) => return Err(this.give_up(&mut mv, error).await),
    };
    let epoch = this.take_over(&mut mv).await.inspect_err(|error| {
        tracing::warn!(graph = %this.id.as_str(), %error, "the committed move is not taken over yet; retrying");
    })?;
    tracing::info!(graph = %this.id.as_str(), epoch = epoch.get(), position = position.get(), "graph moved here");
    Ok(Moved { epoch, position })
}

/// Resolves, after a restart of this node, the move of graph `id` to it,
/// found by its intent file or copy, and returns whether nothing is left
/// to do (see [`super::recovery`]).
///
/// A move that did not commit is aborted ([`DestinationMove::recover`]),
/// and its copy deleted; a committed move is installed from its copy,
/// unless the local catalog has the graph already, then claimed. The
/// graph's place in the registry is reserved first and kept across rounds
/// ([`ClusterNode::reserve_move`]), so a creation here cannot take it. A
/// move whose outcome cannot be read, or whose copy cannot be installed or
/// claimed yet, is left for a later round. Also takes over, in the same
/// way, a committed move of this process that is not taken over yet
/// ([`take_over_committed`]). While another task settles the graph's move
/// ([`ClusterNode::hold_move`]), nothing is done, and it is left for a later
/// round; once that task carries out a new move, nothing of the earlier one
/// is left, and the new one is that task's to settle.
///
/// [`ClusterNode::hold_move`]: crate::cluster::ClusterNode::hold_move
/// [`ClusterNode::reserve_move`]: crate::cluster::ClusterNode::reserve_move
pub(crate) async fn recover(
    service: &Service,
    graphs: &Graphs,
    id: knotrel_runtime::GraphId,
) -> bool {
    let cluster = service.cluster().expect("recovery runs in cluster mode");
    let Some(_held) = cluster.hold_move(&id) else {
        return cluster.earlier_move_settled(&id);
    };
    recover_held(service, graphs, cluster, id).await == Settled::Done
}

/// What settling a move left ([`recover_held`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Settled {
    /// Nothing is left to do.
    Done,
    /// The move cannot be settled yet.
    Later,
    /// The move ended, but its copy or intent file cannot be deleted.
    Kept,
}

impl Settled {
    fn discarded(done: bool) -> Self {
        if done { Self::Done } else { Self::Kept }
    }
}

/// Whether an earlier move of graph `id` to this node left its copy or its
/// intent file, so it is still to be settled ([`recover_held`]).
pub(super) fn unfinished(graphs: &Graphs, id: &knotrel_runtime::GraphId) -> bool {
    graphs.data_dir.as_ref().is_some_and(|data_dir| {
        let root = data_dir.catalog().layout().root();
        copy_dir(root, id.as_str()).exists() || intent_file(root, id.as_str()).exists()
    })
}

/// [`recover`] for a caller that holds the graph's move
/// ([`crate::cluster::ClusterNode::hold_move`]).
pub(super) async fn recover_held(
    service: &Service,
    graphs: &Graphs,
    cluster: &crate::cluster::ClusterNode,
    id: knotrel_runtime::GraphId,
) -> Settled {
    let root = graphs
        .data_dir
        .as_ref()
        .expect("cluster mode requires a data directory")
        .catalog()
        .layout()
        .root();
    let graph = crate::cluster::cluster_graph(&id);
    let plane = coordinator(cluster, root, &id, &graph).await;
    let recovered =
        DestinationMove::recover(plane.as_ref(), graph.clone(), cluster.node_id()).await;
    let entry = cluster.entry(graph).await;
    let (Ok(recovered), Ok(entry)) = (recovered, entry) else {
        tracing::warn!(graph = %id.as_str(), "the move's record or catalog entry cannot be read; retrying");
        return Settled::Later;
    };
    // No move to this node is recorded: it ended.
    let Some(mut mv) = recovered else {
        cluster.release_move_slot(&id);
        return Settled::discarded(discard(root, id.as_str()).await);
    };
    let this = entry
        .and_then(|entry| Move::of(service, graphs, cluster, id.clone(), &entry.value))
        .map(|this| Move {
            plane: Arc::clone(&plane),
            ..this
        });
    match (mv.status(), this) {
        // The installation reserves the graph's place first.
        (DestinationStatus::Committed, Some(this)) => match this.take_over(&mut mv).await {
            Ok(_) | Err(MoveError::Ended) => Settled::Done,
            Err(error) => {
                tracing::warn!(graph = %id.as_str(), %error, "the committed move is not taken over yet; retrying");
                Settled::Later
            }
        },
        // Aborted, lost (the record is another move's: clearing it is
        // refused), or committed for a graph deleted meanwhile.
        (
            DestinationStatus::Aborted | DestinationStatus::Lost | DestinationStatus::Committed,
            _,
        ) => {
            cluster.release_move_slot(&id);
            if mv.status() == DestinationStatus::Aborted {
                crate::replication::follow::forget_switchover(root, id.as_str(), mv.epoch());
            }
            let cleared = mv.clear(plane.as_ref()).await;
            warn_failed(id.as_str(), "clearing the migration record", cleared);
            Settled::discarded(discard(root, id.as_str()).await)
        }
        // The abort's outcome is unknown ([`DestinationMove::recover`]
        // answers no other status).
        (
            DestinationStatus::Uncertain
            | DestinationStatus::Copying
            | DestinationStatus::Cutover { .. }
            | DestinationStatus::Owner { .. },
            _,
        ) => Settled::Later,
    }
}

/// Takes over, in a task of its own, graph `id`, whose move to this node
/// committed but is not taken over yet: the copy could not be installed,
/// the source's claim stayed, or the commit's answer was lost. Tries
/// [`recover`] again after each failure, from [`SETTLE_EVERY`] doubling up
/// to [`TAKE_OVER_MAX`], and ends once the graph is claimed here, its
/// record or catalog entry is gone, or the service is. Holds the service
/// only during an attempt, so the move requests of other graphs go on.
/// Returns the task, which nobody needs to await.
pub(crate) fn take_over_committed(
    service: &Service,
    config: &crate::ServerConfig,
    id: knotrel_runtime::GraphId,
) -> tokio::task::JoinHandle<()> {
    let (weak, config) = (service.downgrade(), config.clone());
    tokio::spawn(async move {
        let mut pause = SETTLE_EVERY;
        loop {
            let Some(service) = weak.upgrade() else {
                return;
            };
            if recover(&service, &Graphs::new(&config), id.clone()).await {
                return;
            }
            drop(service);
            tokio::time::sleep(pause).await;
            pause = (pause * 2).min(TAKE_OVER_MAX);
        }
    })
}

impl<'a> Move<'a> {
    /// The move of the graph `id`, catalogued in the control plane as
    /// `entry`, to this node; `None` unless the graph moves
    /// ([`super::image::kind`]).
    fn of(
        service: &'a Service,
        graphs: &'a Graphs,
        cluster: &'a crate::cluster::ClusterNode,
        id: knotrel_runtime::GraphId,
        entry: &knotrel_cluster::CatalogEntry,
    ) -> Option<Self> {
        let record = crate::cluster::decode_record(&entry.record)?;
        let kind = super::image::kind(&record.record)?;
        let data_dir = graphs
            .data_dir
            .as_ref()
            .expect("cluster mode requires a data directory");
        Some(Self {
            service,
            graphs,
            cluster,
            id,
            tenant: crate::cluster::runtime_tenant(&entry.tenant),
            replicated: entry.replica_set.is_some(),
            record,
            kind,
            root: data_dir.catalog().layout().root(),
            rounds: SETTLE_ROUNDS,
            plane: Arc::clone(cluster.plane()),
        })
    }
}

impl Move<'_> {
    /// The data directory.
    fn data_dir(&self) -> &Arc<crate::persistence::Persistence> {
        self.graphs
            .data_dir
            .as_ref()
            .expect("cluster mode requires a data directory")
    }

    /// Whether the local catalog has the graph: [`Self::install`] ran.
    fn installed(&self) -> bool {
        self.data_dir().catalog().contains(&self.id)
    }

    /// Whether the local catalog has the graph in any state, a quarantined
    /// copy included.
    fn kept(&self) -> bool {
        self.data_dir()
            .catalog()
            .transaction()
            .graph(&self.id)
            .is_some()
    }

    /// Writes the move's intent file durably ([`intent_file`]), empty.
    fn record_intent(&self) -> std::io::Result<()> {
        write_intent(self.root, self.id.as_str(), b"")
    }

    /// Removes the move's intent file once the move ended.
    fn forget_intent(&self) {
        forget_intent(self.root, self.id.as_str());
    }

    /// Step 5: installs the copy (unless a restarted destination installed
    /// it before), claims e + 1, clears the record and forgets the move.
    async fn take_over(&self, mv: &mut DestinationMove) -> Result<Epoch, MoveError> {
        if self.replicated {
            self.led().await?;
        } else if !self.installed() {
            self.install().await?;
        }
        // A replica's task has claimed the graph already.
        let epoch = self.claim(mv).await?;
        // The record is ended; a later move replaces it if this fails.
        let cleared = mv.clear(self.plane()).await;
        warn_failed(self.id.as_str(), "clearing the migration record", cleared);
        self.forget_intent();
        Ok(epoch)
    }

    /// Waits until this node holds the claim of the graph, which the task of
    /// its replica takes.
    async fn led(&self) -> Result<(), MoveError> {
        for _ in 0..CLAIM_ROUNDS {
            if self.cluster.serves(&self.id) {
                return Ok(());
            }
            tokio::time::sleep(SETTLE_EVERY).await;
        }
        Err(MoveError::Unsettled)
    }

    /// The plane the move's steps go to.
    fn plane(&self) -> &dyn ControlPlane {
        self.plane.as_ref()
    }

    /// The copy's directory.
    fn copy_dir(&self) -> std::path::PathBuf {
        copy_dir(self.root, self.id.as_str())
    }

    /// Steps 2 to 4: copies, cuts over, publishes at P and commits. Returns
    /// P.
    async fn copy(
        &self,
        mv: &mut DestinationMove,
        request: TransferRequest,
        source: &ClusterNodeId,
        internal_url: &str,
    ) -> Result<CommitPosition, MoveError> {
        let client = self.cluster.internal_client();
        let peer = HttpPeer::new(client, source, internal_url, request).map_err(CopyError::Peer)?;
        let peer = Arc::new(peer);
        if self.replicated {
            return self.switch_over(mv, &peer).await;
        }
        if self.kind == Kind::Image {
            return self.copy_image(mv, peer).await;
        }
        let mut copy = self
            .catch_up(mv, Arc::clone(&peer) as Arc<dyn TransferPeer>)
            .await?;
        let position = self.cut_over(mv, &peer).await?;
        copy.finish(CommitPosition::new(position.0)).await?;
        drop(copy);
        self.commit(mv, position).await?;
        Ok(CommitPosition::new(position.0))
    }

    /// Steps 3 and 4 for a replicated graph, whose copy this node has: cuts
    /// over, waits until its replica has everything and is open, and commits.
    /// Returns P. The replica's task then claims the graph.
    async fn switch_over(
        &self,
        mv: &mut DestinationMove,
        peer: &HttpPeer,
    ) -> Result<CommitPosition, MoveError> {
        let cutover = self.cut_over(mv, peer).await?;
        let position = CommitPosition::new(cutover.0);
        let graph = crate::cluster::cluster_graph(&self.id);
        let switchovers = &self.cluster.leading().switchovers;
        let asked = switchovers.ask(&graph, mv.epoch(), position);
        // The source resumes its writes once the bound has passed.
        let ready = tokio::time::timeout(self.cluster.cutover(), asked.ready).await;
        match ready {
            Ok(Ok(Ok(()))) => {}
            Ok(Ok(Err(reason))) => {
                return Err(MoveError::Refused(format!(
                    "this node's replica cannot take the graph: {reason}"
                )));
            }
            Ok(Err(_)) => return Err(MoveError::Refused("the replica stopped".into())),
            Err(_) => {
                return Err(MoveError::Refused(
                    "this node's replica was not ready within KNOTREL_CLUSTER_CUTOVER_TIMEOUT_MS"
                        .into(),
                ));
            }
        }
        let committed = self.commit(mv, cutover).await;
        let _ = asked.decided.send(match &committed {
            Ok(()) => Decided::Committed,
            Err(MoveError::Ended) => Decided::Aborted,
            Err(_) => Decided::Unknown,
        });
        committed.map(|()| position)
    }

    /// Steps 2 to 4 for a `source_managed` graph: cuts over, receives the
    /// image of snapshot P, publishes the copy at P and commits. Returns P.
    async fn copy_image(
        &self,
        mv: &mut DestinationMove,
        peer: Arc<HttpPeer>,
    ) -> Result<CommitPosition, MoveError> {
        let position = self.cut_over(mv, &peer).await?;
        let bytes = peer.image().await.map_err(CopyError::Peer)?;
        let migration = format!("{}-{}", self.id.as_str(), mv.epoch().get());
        let mut copy =
            CopyDriver::create(self.copy_dir(), self.id.as_str(), &migration, peer).await?;
        copy.image(bytes, position.0).await?;
        drop(copy);
        self.commit(mv, position).await?;
        Ok(CommitPosition::new(position.0))
    }

    /// Copies the checkpoint and the records the source has, starting over
    /// after a gap.
    async fn catch_up(
        &self,
        mv: &DestinationMove,
        peer: Arc<dyn TransferPeer>,
    ) -> Result<CopyDriver, MoveError> {
        let migration = format!("{}-{}", self.id.as_str(), mv.epoch().get());
        let mut attempt = 0;
        loop {
            attempt += 1;
            let mut copy = CopyDriver::create(
                self.copy_dir(),
                self.id.as_str(),
                &migration,
                Arc::clone(&peer),
            )
            .await?;
            match copy.catch_up().await {
                Ok(_) => return Ok(copy),
                Err(error) if error.is_gap() && attempt < COPY_ATTEMPTS => copy.delete().await?,
                Err(error) => return Err(error.into()),
            }
        }
    }

    /// Asks the source to cut over until P is recorded, or the move ended.
    /// A source that keeps failing, while the record shows no P, fails the
    /// copy: [`Self::give_up`] then aborts the move, which the commit
    /// excludes, or keeps it if the control plane cannot be reached either.
    /// A graph the source cannot move fails at once, with
    /// [`MoveError::Refused`]: its writes never stopped.
    async fn cut_over(
        &self,
        mv: &mut DestinationMove,
        peer: &HttpPeer,
    ) -> Result<CutoverPosition, MoveError> {
        let mut attempt = 0;
        loop {
            attempt += 1;
            let error = match peer.cutover().await {
                Ok(position) => return Ok(CutoverPosition(position.get())),
                Err(PeerError::NotMovable(reason)) => return Err(MoveError::Refused(reason)),
                Err(error) => error,
            };
            // P may be recorded although the answer failed.
            match mv.observe(self.plane()).await {
                Ok(DestinationStatus::Cutover { position }) => return Ok(position),
                Ok(DestinationStatus::Aborted | DestinationStatus::Lost) => {
                    return Err(MoveError::Ended);
                }
                _ if attempt >= self.rounds => return Err(CopyError::Peer(error).into()),
                _ => tokio::time::sleep(SETTLE_EVERY).await,
            }
        }
    }

    /// Commits at P until the outcome is known.
    async fn commit(
        &self,
        mv: &mut DestinationMove,
        position: CutoverPosition,
    ) -> Result<(), MoveError> {
        // The status the commit needs, if the cutover answer came first.
        let _ = mv.observe(self.plane()).await;
        for _ in 0..self.rounds {
            let status = match mv.status() {
                DestinationStatus::Cutover { .. } => mv.commit(self.plane(), position).await,
                _ => mv.observe(self.plane()).await,
            };
            match status {
                Ok(DestinationStatus::Committed) => return Ok(()),
                Ok(DestinationStatus::Aborted | DestinationStatus::Lost) => {
                    return Err(MoveError::Ended);
                }
                _ => tokio::time::sleep(SETTLE_EVERY).await,
            }
        }
        Err(MoveError::Unsettled)
    }

    /// Aborts the move after `error` and deletes the copy, unless the
    /// outcome is unknown. Returns the error to report.
    async fn give_up(&self, mv: &mut DestinationMove, error: MoveError) -> MoveError {
        if matches!(error, MoveError::Unsettled) {
            return error;
        }
        match mv.abort(self.plane()).await {
            Ok(DestinationStatus::Aborted | DestinationStatus::Lost) => {
                let _ = mv.clear(self.plane()).await;
            }
            // The copy may be committed: keep it, and the graph's place.
            _ => return MoveError::Unsettled,
        }
        self.cluster.release_move_slot(&self.id);
        self.discard().await;
        error
    }

    /// Deletes the copy of a move that ended without the commit, then
    /// forgets the move ([`discard`]).
    async fn discard(&self) -> bool {
        discard(self.root, self.id.as_str()).await
    }

    /// The graph as this node catalogues it once installed.
    fn catalogued(&self) -> CataloguedGraph {
        let residency = if self.record.bounded {
            Residency::Bounded
        } else {
            Residency::Resident
        };
        CataloguedGraph::new(
            self.data_dir().catalog().layout(),
            self.id.clone(),
            self.tenant.clone(),
            match self.kind {
                Kind::Log => GraphKind::new(Authority::Knotrel, Persistence::Wal),
                Kind::Image => GraphKind::new(Authority::External, Persistence::Snapshot),
            }
            .expect("a catalogued kind"),
            residency,
            self.record.record.clone(),
        )
        .expect("a catalogued kind")
    }

    /// Reserves the graph's place in this node's registry, where it shows
    /// as loading and refuses work until installed, under the tenant quota
    /// (`KNOTREL_TENANT_MAX_GRAPHS`) of this node; kept until installed or
    /// given up ([`crate::cluster::ClusterNode::reserve_move`]).
    ///
    /// # Errors
    ///
    /// The registry's refusal: the tenant holds its maximum number of
    /// graphs here, or a graph with this identifier is registered.
    fn reserve(&self) -> Result<(), knotrel_runtime::CreateError> {
        self.cluster
            .reserve_move(&self.catalogued(), self.graphs.limits)
    }

    /// Step 5, first half: installs the published copy as a graph of this
    /// node, durable or `external/snapshot`, which does not serve it before
    /// the claim, in the place [`Self::reserve`] took, or takes now. A
    /// failure keeps the place reserved for the next attempt.
    async fn install(&self) -> Result<(), MoveError> {
        self.reserve()
            .map_err(|error| MoveError::Install(error.to_string()))?;
        let loading = self
            .cluster
            .take_move_slot(&self.id)
            .expect("the place was reserved just now");
        let service = self.service.clone();
        let config = self.graphs.config.clone();
        let data_dir = Arc::clone(self.data_dir());
        let graph = self.catalogued();
        let copy = copy_dir(self.root, self.id.as_str());
        let kind = self.kind;
        let installed = tokio::task::spawn_blocking(move || {
            install_blocking(&service, &config, &data_dir, &graph, loading, &copy, kind)
        })
        .await;
        // A panicked installation lost the place: the next one reserves it
        // again.
        let stopped = Err((None, "the installation stopped".into()));
        let Err((loading, error)) = installed.unwrap_or(stopped) else {
            return Ok(());
        };
        let slot = |loading| self.cluster.return_move_slot(loading);
        loading.into_iter().for_each(slot);
        Err(MoveError::Install(error.to_string()))
    }

    /// Step 5, second half: claims epoch e + 1 once the source released its
    /// claim, waiting for that at most [`CLAIM_ROUNDS`] reads.
    ///
    /// # Errors
    ///
    /// [`MoveError::Ended`] when the record went to another move;
    /// [`MoveError::Unsettled`] while the source still holds its claim, or
    /// the control plane fails, after the last read: a later attempt claims.
    async fn claim(&self, mv: &mut DestinationMove) -> Result<Epoch, MoveError> {
        for _ in 0..CLAIM_ROUNDS {
            let taken = self.cluster.take_over(&self.tenant, mv).await;
            if let Ok(Some(epoch)) = taken {
                return Ok(epoch);
            }
            if mv.status() == DestinationStatus::Lost {
                self.forget_intent();
                return Err(MoveError::Ended);
            }
            warn_failed(self.id.as_str(), "claiming the moved graph", taken);
            tokio::time::sleep(SETTLE_EVERY).await;
        }
        Err(MoveError::Unsettled)
    }
}

/// Writes the intent file of the move of graph `id` to this node, under
/// data directory `root`, durably, with `contents`: nothing, or on layout 2
/// the move's transfer token ([`ViaSource`]), readable by this node's user
/// only.
fn write_intent(root: &Path, id: &str, contents: &[u8]) -> std::io::Result<()> {
    use std::io::Write as _;
    let file = intent_file(root, id);
    let dir = file
        .parent()
        .expect("an intent file is in the migrations directory");
    std::fs::create_dir_all(dir)?;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut written = options.open(&file)?;
    written.write_all(contents)?;
    written.sync_all()?;
    sync_dir(dir)
}

/// The transfer token in the intent file of the move of graph `id` to this
/// node, under data directory `root`, if it records one.
fn intent_token(root: &Path, id: &str) -> Option<String> {
    let text = std::fs::read_to_string(intent_file(root, id)).ok()?;
    let token = text.trim();
    (!token.is_empty()).then(|| token.to_owned())
}

/// The plane a restarted node's move of graph `id` (`graph` in the
/// catalog) goes to: on layout 2, when a migration record names this node
/// as destination, a [`ViaSource`] to the record's source, with the token
/// of the move's intent file under data directory `root`; otherwise the
/// node's own. Costs, on layout 2, a read of the record and one of the
/// source's registration.
async fn coordinator(
    cluster: &crate::cluster::ClusterNode,
    root: &Path,
    id: &knotrel_runtime::GraphId,
    graph: &knotrel_cluster::GraphId,
) -> Arc<dyn ControlPlane> {
    let plane = Arc::clone(cluster.plane());
    if !cluster.layout2() {
        return plane;
    }
    let Ok(Some(record)) = plane.migration(graph.clone()).await else {
        return plane;
    };
    if record.value.destination != *cluster.node_id() {
        return plane;
    }
    let source = match plane.node(record.value.source.clone()).await {
        Ok(registration) => registration.map(|registration| {
            let registration = registration.value;
            (registration.node, registration.internal_url)
        }),
        // A later round reads it again.
        Err(_) => return plane,
    };
    Arc::new(ViaSource::new(
        Arc::clone(&plane),
        cluster.internal_client(),
        source,
        cluster.node_id().clone(),
        record.value.epoch,
        intent_token(root, id.as_str()),
        Box::new(|_| Ok(())),
    ))
}

/// Removes the intent file of the move of graph `id` to this node, under
/// data directory `root`, once the move ended.
fn forget_intent(root: &Path, id: &str) {
    let removed = std::fs::remove_file(intent_file(root, id));
    let not_found = |error: std::io::Error| {
        (error.kind() == std::io::ErrorKind::NotFound)
            .then_some(())
            .ok_or(error)
    };
    let removed = removed.or_else(not_found);
    warn_failed(id, "removing the move's intent file", removed);
}

/// Deletes the copy of the move of graph `id` to this node, under data
/// directory `root`, after the move ended without the commit (or after the
/// copy was installed), then forgets the move. Returns whether that is
/// done: a failed deletion keeps the intent file, so recovery deletes the
/// copy again. Only a marked copy is deleted, never a graph.
async fn discard(root: &Path, id: &str) -> bool {
    let dir = copy_dir(root, id);
    let deleted = tokio::task::spawn_blocking(move || delete_migration_copy(dir))
        .await
        .unwrap_or(Ok(false));
    let done = deleted.is_ok();
    warn_failed(id, "deleting the move's copy", deleted);
    done.then(|| forget_intent(root, id));
    done
}

/// Installs the published copy in `copy` as catalogued graph `graph`, which
/// moves as `kind`, into its reserved place `loading` in the registry:
/// verifies the copy, links its files into the graph's
/// directories (a durable graph's log and checkpoints, a `source_managed`
/// graph's snapshot), opens the graph from them (recovery, or a restore
/// from the snapshot), publishes it in the local catalog and deletes the
/// copy. Blocking.
///
/// # Crash safety
///
/// The copy stays whole and marked until the graph is published: the
/// graph's directories receive hard links, never the copy's own entries.
/// A crash before the publication leaves a graph directory without a
/// catalog entry, which startup removes, and the copy, which recovery
/// installs again; recovery only reads synced records, so the copy's files
/// are not changed through the links. A crash after it leaves the copy,
/// which recovery deletes. Linking costs one directory entry per file, not
/// a byte copy: O(files) time, and no space beyond the entries.
///
/// # Errors
///
/// The reason, with the place `loading` to keep for the next attempt;
/// nothing is published then.
fn install_blocking(
    service: &Service,
    config: &crate::ServerConfig,
    data_dir: &crate::persistence::Persistence,
    graph: &CataloguedGraph,
    loading: LoadingGraph<GraphState>,
    copy: &Path,
    kind: Kind,
) -> Result<(), (Option<LoadingGraph<GraphState>>, BoxError)> {
    let state = match open_installed(config, data_dir, graph, copy, kind) {
        Ok(state) => state,
        Err(error) => return Err((Some(loading), error)),
    };
    loading
        .finish(state)
        .expect("a catalogued graph is deleted only under the catalog transaction");
    if graph.residency == Residency::Bounded
        && let Some(loader) = &service.loader
    {
        loader.track(graph.clone());
    }
    // Recovery deletes a copy left behind.
    let deleted = delete_migration_copy(copy);
    warn_failed(graph.id.as_str(), "deleting the installed copy", deleted);
    Ok(())
}

/// An installation's error.
type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// The first part of [`install_blocking`]: verifies the copy in `copy`,
/// links its files into graph `graph`'s directories, opens the graph's
/// state from them and publishes the graph in the local catalog of
/// `data_dir`. Blocking.
///
/// # Errors
///
/// The reason; nothing is published then.
fn open_installed(
    config: &crate::ServerConfig,
    data_dir: &crate::persistence::Persistence,
    graph: &CataloguedGraph,
    copy: &Path,
    kind: Kind,
) -> Result<GraphState, BoxError> {
    let settings = crate::persistence::settings(config, graph)?;
    match kind {
        Kind::Log => drop(verify_migration_copy(
            copy,
            graph.id.as_str(),
            CopyOptions::default(),
        )?),
        Kind::Image => verify_image(copy, graph.id.as_str())?,
    }
    // What an earlier attempt of this process linked: never published.
    if graph.dirs.dir.exists() {
        std::fs::remove_dir_all(&graph.dirs.dir)?;
    }
    if kind == Kind::Log {
        link_files(
            &copy.join(knotrel_storage::transfer::WAL_DIR),
            &graph.dirs.wal,
        )?;
    }
    link_files(
        &copy.join(knotrel_storage::transfer::SNAPSHOTS_DIR),
        &graph.dirs.snapshots,
    )?;
    let state = match kind {
        Kind::Log => crate::durable::open(graph, &settings, config)?,
        Kind::Image => restore(graph, settings, config.dedup_window_size())?,
    };
    data_dir
        .catalog()
        .transaction()
        .publish_creation(graph, None, |_| Ok(()))?;
    Ok(state)
}

/// Checks that `copy` is the published image copy of graph `graph_id`
/// ([`CopyState::Image`]); the image itself was verified when received, and
/// is again when restored.
fn verify_image(copy: &Path, graph_id: &str) -> Result<(), String> {
    match read_copy_mark(copy).map_err(|error| error.to_string())? {
        Some(mark)
            if mark.graph_id == graph_id && matches!(mark.state, CopyState::Image { .. }) =>
        {
            Ok(())
        }
        _ => Err("the copy is not a published image of the graph".to_owned()),
    }
}

/// The state of `source_managed` graph `graph` restored from the snapshot
/// linked into its snapshot directory. Unlike a restart, a snapshot that
/// cannot be used fails the installation: the copy is kept.
fn restore(
    graph: &CataloguedGraph,
    settings: crate::snapshot::GraphSettings,
    dedup_capacity: usize,
) -> Result<crate::service::GraphState, String> {
    let id = graph.id.as_str();
    let dir = crate::snapshot::SnapshotDir::open_graph(
        graph.dirs.snapshots.clone(),
        id,
        graph.tenant.name(),
    )
    .map_err(crate::snapshot::because(
        "cannot open the snapshot directory",
    ))?;
    let restored = dir.load(settings)?.ok_or("the copy holds no snapshot")?;
    crate::service::GraphState::moved(restored, dedup_capacity, id)
}

/// Creates directory `to` and hard-links every file of directory `from`
/// into it, then syncs `to`. The copy's stores keep only files at their
/// top level.
pub(crate) fn link_files(from: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(to)?;
    for entry in std::fs::read_dir(from)? {
        let entry = entry?;
        std::fs::hard_link(entry.path(), to.join(entry.file_name()))?;
    }
    sync_dir(to)
}

/// Syncs directory `dir`, so the entries created in it survive a crash.
/// Windows has no directory sync; its file system journals the entries.
pub(crate) fn sync_dir(dir: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    std::fs::File::open(dir)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

#[cfg(test)]
#[path = "destination_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "destination_crash_tests.rs"]
pub(crate) mod crash_tests;

#[cfg(test)]
#[path = "lost_lease_tests.rs"]
mod lost_lease_tests;

#[cfg(test)]
#[path = "fault_tests.rs"]
mod fault_tests;

#[cfg(test)]
#[path = "lifetime_tests.rs"]
mod lifetime_tests;

#[cfg(test)]
#[path = "etcd_tests.rs"]
mod etcd_tests;

#[cfg(test)]
#[path = "abort_export_tests.rs"]
mod abort_export_tests;
