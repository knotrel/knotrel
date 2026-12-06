//! The destination's side of a planned move: it coordinates the move and
//! takes the graph over ([ADR 0028] decisions 1 to 4).
//!
//! [`migrate`] moves a durable graph from its owner, the source, to this
//! node:
//!
//! 1. opens the migration record ([`DestinationMove::begin`]) with a new
//!    transfer token;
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
//! Until step 4 any failure aborts the move: the source resumes its writes,
//! and the copy is deleted. After the commit the move only goes forward:
//! until the claim, this node answers 503 `graph_moving`.
//!
//! [ADR 0028]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0028-planned-migration-and-bounded-cutover.md

use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use knotrel_cluster::{
    ControlPlane, ControlPlaneError, CutoverPosition, DestinationMove, DestinationStatus, Epoch,
    TransferRequest,
};
use knotrel_runtime::{Authority, CataloguedGraph, GraphKind, Persistence, Residency};
use knotrel_storage::transfer::{CopyOptions, claim_migration_copy, delete_migration_copy};
use knotrel_storage::wal::CommitPosition;

use super::peer::HttpPeer;
use super::source::warn_failed;
use super::transfer::{CopyDriver, CopyError, TransferPeer, copy_dir};
use crate::graphs::Graphs;
use crate::service::Service;

/// How many times a copy starts over after a gap before the move aborts.
const COPY_ATTEMPTS: usize = 3;

/// The pause between two reads of a move that is not settled yet.
const SETTLE_EVERY: Duration = Duration::from_millis(100);

/// How many reads a cutover or a commit waits for before giving up; with
/// [`SETTLE_EVERY`], about ten seconds beyond the source's answers.
const SETTLE_ROUNDS: usize = 100;

/// A completed move.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Moved {
    /// The epoch this node claimed, e + 1.
    pub(crate) epoch: Epoch,
    /// The final position P: the graph's log continues after it here.
    pub(crate) position: CommitPosition,
}

/// Why a move did not complete.
#[derive(Debug)]
pub(crate) enum MoveError {
    /// The move cannot start: cluster mode is off, the graph is unknown,
    /// not durable or already here, or its owner is not registered.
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
    /// The move committed, but the copy could not be installed here.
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
            Self::Install(reason) => write!(f, "the committed copy cannot be installed: {reason}"),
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
    /// The data directory's root: copies live under it.
    root: &'a Path,
    /// How many reads a cutover or a commit waits for: [`SETTLE_ROUNDS`].
    rounds: usize,
}

/// Moves durable graph `graph_id` from its owner to this node (see the
/// module documentation) and returns the claimed epoch and P.
///
/// # Errors
///
/// [`MoveError`]: before the commit the move is aborted and the copy
/// deleted (unless the outcome is [`MoveError::Unsettled`]); after it,
/// [`MoveError::Install`] or a control plane error while claiming.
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
    let record = crate::cluster::decode_record(&entry.record)
        .filter(|record| record.record.mode() == Some(crate::durable::MODE))
        .ok_or_else(|| refused("only a durable graph moves"))?;
    let registration = cluster
        .plane()
        .node(entry.owner.clone())
        .await?
        .ok_or_else(|| refused("the owner is not registered"))?
        .value;
    let data_dir = graphs
        .data_dir
        .as_ref()
        .expect("cluster mode requires a data directory");
    let this = Move {
        service,
        graphs,
        cluster,
        id,
        tenant: crate::cluster::runtime_tenant(&entry.tenant),
        record,
        root: data_dir.catalog().layout().root(),
        rounds: SETTLE_ROUNDS,
    };
    let plane = Arc::clone(cluster.plane());
    let mut mv = DestinationMove::begin(
        plane.as_ref(),
        graph.clone(),
        entry.owner,
        cluster.node_id().clone(),
    )
    .await?;
    let request = TransferRequest {
        graph,
        epoch: mv.epoch(),
        destination: cluster.node_id().clone(),
        token: mv.token().expect("a new move has a token").expose_hex(),
    };
    let position = match this
        .copy(&mut mv, request, &registration.internal_url)
        .await
    {
        Ok(position) => position,
        Err(error) => return Err(this.give_up(&mut mv, error).await),
    };
    this.install().await?;
    let epoch = this.claim(&mut mv).await?;
    // The record is ended; a later move replaces it if this fails.
    let cleared = mv.clear(plane.as_ref()).await;
    warn_failed(this.id.as_str(), "clearing the migration record", cleared);
    tracing::info!(graph = %this.id.as_str(), epoch = epoch.get(), position = position.get(), "graph moved here");
    Ok(Moved { epoch, position })
}

impl Move<'_> {
    /// The plane.
    fn plane(&self) -> &dyn ControlPlane {
        self.cluster.plane().as_ref()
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
        internal_url: &str,
    ) -> Result<CommitPosition, MoveError> {
        let peer = Arc::new(HttpPeer::new(internal_url, request).map_err(CopyError::Peer)?);
        let mut copy = self
            .catch_up(mv, Arc::clone(&peer) as Arc<dyn TransferPeer>)
            .await?;
        let position = self.cut_over(mv, &peer).await?;
        copy.finish(CommitPosition::new(position.0)).await?;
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
    async fn cut_over(
        &self,
        mv: &mut DestinationMove,
        peer: &HttpPeer,
    ) -> Result<CutoverPosition, MoveError> {
        for _ in 0..self.rounds {
            if let Ok(position) = peer.cutover().await {
                return Ok(CutoverPosition(position.get()));
            }
            // P may be recorded although the answer failed.
            match mv.observe(self.plane()).await {
                Ok(DestinationStatus::Cutover { position }) => return Ok(position),
                Ok(DestinationStatus::Aborted | DestinationStatus::Lost) => {
                    return Err(MoveError::Ended);
                }
                _ => tokio::time::sleep(SETTLE_EVERY).await,
            }
        }
        Err(MoveError::Unsettled)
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
            // The copy may be committed: keep it.
            _ => return MoveError::Unsettled,
        }
        let dir = self.copy_dir();
        let deleted = tokio::task::spawn_blocking(move || delete_migration_copy(dir)).await;
        let deleted = deleted.unwrap_or(Ok(false));
        warn_failed(
            self.id.as_str(),
            "deleting the aborted move's copy",
            deleted,
        );
        error
    }

    /// Step 5, first half: claims the published copy and installs it as a
    /// durable graph of this node, which does not serve it before the claim.
    async fn install(&self) -> Result<(), MoveError> {
        let service = self.service.clone();
        let config = self.graphs.config.clone();
        let limits = self.graphs.limits;
        let catalog_root = self.root.to_owned();
        let data_dir = Arc::clone(
            self.graphs
                .data_dir
                .as_ref()
                .expect("cluster mode requires a data directory"),
        );
        let residency = if self.record.bounded {
            Residency::Bounded
        } else {
            Residency::Resident
        };
        let graph = CataloguedGraph::new(
            data_dir.catalog().layout(),
            self.id.clone(),
            self.tenant.clone(),
            GraphKind::new(Authority::Knotrel, Persistence::Wal).expect("a durable kind"),
            residency,
            self.record.record.clone(),
        )
        .expect("a catalogued kind");
        let copy = copy_dir(&catalog_root, self.id.as_str());
        let installed = tokio::task::spawn_blocking(move || {
            install_blocking(&service, &config, limits, &data_dir, &graph, &copy)
        })
        .await;
        installed
            .unwrap_or(Err("the installation stopped".into()))
            .map_err(|error| MoveError::Install(error.to_string()))
    }

    /// Step 5, second half: claims epoch e + 1 once the source released its
    /// claim.
    async fn claim(&self, mv: &mut DestinationMove) -> Result<Epoch, MoveError> {
        loop {
            let taken = self.cluster.take_over(&self.tenant, mv).await;
            if let Ok(Some(epoch)) = taken {
                return Ok(epoch);
            }
            if mv.status() == DestinationStatus::Lost {
                return Err(MoveError::Ended);
            }
            warn_failed(self.id.as_str(), "claiming the moved graph", taken);
            tokio::time::sleep(SETTLE_EVERY).await;
        }
    }
}

/// Installs the published copy in `copy` as catalogued durable graph
/// `graph`: claims the copy (removes its migration mark), moves its log and
/// checkpoints into the graph's directories, recovers the graph from them
/// and publishes it in the local catalog. Blocking.
///
/// # Errors
///
/// The reason; nothing is published then, and startup removes the
/// unpublished directories.
fn install_blocking(
    service: &Service,
    config: &crate::ServerConfig,
    limits: knotrel_runtime::AdmissionLimits,
    data_dir: &crate::persistence::Persistence,
    graph: &CataloguedGraph,
    copy: &Path,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let settings = crate::persistence::settings(config, graph)?;
    claim_migration_copy(copy, graph.id.as_str(), CopyOptions::default())?;
    let loading = service.runtime().register_catalogued(graph, limits)?;
    std::fs::create_dir_all(&graph.dirs.dir)?;
    std::fs::rename(
        copy.join(knotrel_storage::transfer::WAL_DIR),
        &graph.dirs.wal,
    )?;
    std::fs::rename(
        copy.join(knotrel_storage::transfer::SNAPSHOTS_DIR),
        &graph.dirs.snapshots,
    )?;
    std::fs::remove_dir_all(copy)?;
    let state = crate::durable::open(graph, &settings, config)?;
    data_dir
        .catalog()
        .transaction()
        .publish_creation(graph, None, |_| Ok(()))?;
    loading
        .finish(state)
        .expect("a catalogued graph is deleted only under the catalog transaction");
    if graph.residency == Residency::Bounded
        && let Some(loader) = &service.loader
    {
        loader.track(graph.clone());
    }
    Ok(())
}

#[cfg(test)]
#[path = "destination_tests.rs"]
mod tests;
