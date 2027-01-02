//! The replicas on this node: one task per graph, which keeps the graph's
//! copy up to date with its leader ([ADR 0038] decision 4, [ADR 0041]).
//!
//! The catalog says which graphs this node replicates and who leads them.
//! One task watches it and starts or tells the graphs' tasks. A graph's task
//! asks its leader for records, one request at a time over one connection;
//! each request also confirms what the copy has synced.
//!
//! The copies are in `replicas/` of the data directory, apart from the graphs
//! that this node owns.
//!
//! [ADR 0038]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0038-per-graph-replication-protocol.md
//! [ADR 0041]: https://github.com/knotrel/knotrel/blob/main/docs/architecture/0041-replica-lifecycle-and-placement.md

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use knotrel_cluster::{
    CatalogEntry, Change, ClusterNodeId, ControlPlaneError, Epoch, GraphId, ReplicaAck, Versioned,
    WatchScope,
};
use knotrel_storage::transfer::{CopyOptions, ReplicaCopy, delete_replica_copy};
use knotrel_storage::wal::{CommitPosition, DEFAULT_MAX_RECORD_BYTES};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use super::CopyId;
use super::follower::{Build, Failure, Followed, Follower};
use super::memory::Memory;
use super::promote::{self, Promoted, Refused, Request, Resumed};
use super::replica::Answer;
use super::returned;
use super::serve::{COPY_ROUTE, FETCH_ROUTE, Leading, WAIT};
use super::switchover::{self, Decided};
use super::wire::{CopyBody, FetchBody, Head, path};
use crate::ServerConfig;
use crate::cluster::{ClusterNode, WeakClusterNode, audit};
use crate::internal::Channel;
use crate::migration::transfer::CHUNK_BYTES;
use crate::service::{Service, WeakService};

/// The directory of the data directory that holds the copies of replicated
/// graphs that other nodes lead, one per graph.
pub(super) const REPLICAS_DIR: &str = "replicas";

/// How long a connection, or the answer to a fetch beyond its [`WAIT`], may
/// take.
const TIMEOUT: Duration = Duration::from_secs(10);
/// How long a new copy may take to arrive: its size is the graph's.
const COPY_TIMEOUT: Duration = Duration::from_secs(600);

/// The largest fetch answer read: a chunk ends after the record that reaches
/// [`CHUNK_BYTES`].
const MAX_ANSWER: usize = (CHUNK_BYTES + DEFAULT_MAX_RECORD_BYTES as u64 + (1 << 20)) as usize;

/// The pauses after failures in a row with one leader: the first, doubled up to
/// the last.
const PAUSES: (Duration, Duration) = (Duration::from_millis(100), Duration::from_secs(5));

/// How often the tasks notice that the node is gone, and the pause before the
/// catalog is watched again after a failure.
const CHECK_EVERY: Duration = Duration::from_secs(1);

/// After a switchover: how often this node tries to claim the graph, which the
/// old leader releases right after the commit, and how many times before the
/// usual pauses.
const CLAIM_EVERY: (Duration, usize) = (Duration::from_millis(50), 100);

/// What a graph's task is told.
#[derive(Debug, Clone)]
enum Told {
    /// This node replicates the graph; its catalog entry.
    Follow(Arc<CatalogEntry>),
    /// It no longer does: delete the copy.
    Delete,
    /// This node leads the graph now. If it still has the copy, a promotion
    /// did not finish.
    Lead(Arc<CatalogEntry>),
}

impl Told {
    fn of(node: &ClusterNodeId, entry: CatalogEntry) -> Self {
        let set = entry.replica_set.as_ref();
        if entry.owner == *node {
            Self::Lead(Arc::new(entry))
        } else if set.is_some_and(|set| set.replicas.contains(node)) {
            Self::Follow(Arc::new(entry))
        } else {
            Self::Delete
        }
    }
}

/// Starts following the graphs that this node replicates, in cluster mode
/// with background tasks, a data directory and internal mutual TLS, which
/// replication needs.
pub(crate) fn start(service: &Service, config: &ServerConfig) {
    if !service.cluster().is_some_and(ClusterNode::runs_background) {
        return;
    }
    if let (Ok(handle), Some(node)) = (
        tokio::runtime::Handle::try_current(),
        Following::new(service, config),
    ) {
        handle.spawn(node.run());
    }
}

/// What every replica on this node needs.
struct Context {
    /// Weak: the tasks end with the node.
    cluster: WeakClusterNode,
    service: WeakService,
    node: ClusterNodeId,
    config: ServerConfig,
    dir: PathBuf,
    /// Where the promotions of these replicas are asked for.
    leading: Arc<Leading>,
}

/// The tasks of this node's replicas.
pub(super) struct Following {
    context: Arc<Context>,
    tasks: HashMap<GraphId, (watch::Sender<Told>, JoinHandle<()>)>,
}

impl Following {
    pub(super) fn new(service: &Service, config: &ServerConfig) -> Option<Self> {
        let cluster = service.cluster()?;
        cluster.internal_tls()?;
        let root = config.persistence()?.catalog().layout().root();
        Some(Self {
            context: Arc::new(Context {
                cluster: cluster.downgrade(),
                service: service.downgrade(),
                node: cluster.node_id().clone(),
                leading: Arc::clone(cluster.leading()),
                dir: root.join(REPLICAS_DIR),
                config: config.clone(),
            }),
            tasks: HashMap::new(),
        })
    }

    pub(super) async fn run(mut self) {
        while let Some(cluster) = self.context.cluster.upgrade() {
            let plane = Arc::clone(cluster.plane());
            drop(cluster);
            if let Err(error) = self.watch(plane.as_ref()).await {
                tracing::warn!(%error, "the catalog cannot be watched for replicas; retrying");
            }
            tokio::time::sleep(CHECK_EVERY).await;
        }
    }

    /// Follows the catalog until the watch breaks or the node is gone.
    async fn watch(
        &mut self,
        plane: &dyn knotrel_cluster::ControlPlane,
    ) -> Result<(), ControlPlaneError> {
        // Before the listing, so no change after it is missed.
        let revision = plane.current_revision().await?;
        let mut watcher = plane.watch(WatchScope::Catalog, revision).await?;
        self.list(plane).await?;
        let mut check = tokio::time::interval(CHECK_EVERY);
        loop {
            let event = tokio::select! {
                event = watcher.next() => event?,
                _ = check.tick() => {
                    self.reap();
                    let Some(cluster) = self.context.cluster.upgrade() else {
                        return Ok(());
                    };
                    cluster.holds_replicas(self.held());
                    continue;
                }
            };
            match event.change {
                Change::Graph(entry) => self.told(entry),
                Change::GraphRemoved(graph) => self.tell(graph, Told::Delete),
                _ => {}
            }
        }
    }

    /// Reads the whole catalog, for the graphs of this node and the copies it
    /// must delete.
    async fn list(
        &mut self,
        plane: &dyn knotrel_cluster::ControlPlane,
    ) -> Result<(), ControlPlaneError> {
        let mut kept = self.copies();
        let mut after = None;
        loop {
            let page = plane.all_graphs(after, 1000).await?;
            for entry in page.entries {
                kept.retain(|graph| *graph != entry.value.graph);
                self.told(entry);
            }
            after = page.next_after;
            if after.is_none() {
                break;
            }
        }
        // Perhaps the last copies, if the catalog was lost: the operator
        // decides. A deletion seen as it happens removes them.
        let orphans = kept.iter().map(|graph| graph.as_str().to_owned());
        *self.context.leading.orphans.lock() = orphans.collect();
        for graph in kept {
            tracing::warn!(
                graph_id = graph.as_str(),
                "a replica copy of a graph that is not in the catalog is kept"
            );
        }
        Ok(())
    }

    /// The graphs that have a copy on this node.
    fn copies(&self) -> Vec<GraphId> {
        let entries = std::fs::read_dir(&self.context.dir).into_iter().flatten();
        entries
            .filter_map(Result::ok)
            .filter(|entry| entry.path().is_dir() && entry.path().extension().is_none())
            .filter_map(|entry| GraphId::new(entry.file_name().to_str()?).ok())
            .collect()
    }

    /// How many graphs this node replicates.
    fn held(&self) -> u64 {
        let follows = |told: &watch::Sender<Told>| matches!(*told.borrow(), Told::Follow(_));
        self.tasks
            .values()
            .filter(|(told, _)| follows(told))
            .count() as u64
    }

    fn told(&mut self, entry: Versioned<CatalogEntry>) {
        let graph = entry.value.graph.clone();
        self.tell(graph, Told::of(&self.context.node, entry.value));
    }

    fn tell(&mut self, graph: GraphId, told: Told) {
        if let Some((task, running)) = self.tasks.get(&graph)
            && !running.is_finished()
        {
            // If it ends without reading this, `reap` tells a new one.
            task.send_replace(told);
            return;
        }
        self.tasks.remove(&graph);
        let has_copy = || self.context.dir.join(graph.as_str()).exists();
        let needed = match told {
            Told::Follow(_) => true,
            Told::Delete | Told::Lead(_) => has_copy(),
        };
        if needed {
            let (sender, receiver) = watch::channel(told);
            let task = Task::new(Arc::clone(&self.context), graph.clone(), receiver);
            let running = tokio::spawn(task.run());
            self.tasks.insert(graph, (sender, running));
        }
    }

    /// Forgets the tasks that have ended, and starts those again that were
    /// told something at that moment.
    fn reap(&mut self) {
        let ended = self
            .tasks
            .extract_if(|_, (_, running)| running.is_finished());
        let ended: Vec<_> = ended
            .map(|(graph, (told, _))| (graph, told.borrow().clone()))
            .collect();
        for (graph, told) in ended {
            self.tell(graph, told);
        }
    }
}

/// One replicated graph on this node.
struct Task {
    context: Arc<Context>,
    graph: GraphId,
    told: watch::Receiver<Told>,
    follower: Option<Box<Follower>>,
    /// The connection to the leader.
    channel: Option<(ClusterNodeId, Channel)>,
    /// Whether this task put the graph in the local catalog and has to claim
    /// it ([`Self::finish_promotion`]).
    to_claim: bool,
    /// Whether the copy was made from the graph that this node led, whose
    /// files are still there ([`Self::take_back`]).
    original: bool,
}

impl Task {
    fn new(context: Arc<Context>, graph: GraphId, told: watch::Receiver<Told>) -> Self {
        Self {
            context,
            graph,
            told,
            follower: None,
            channel: None,
            to_claim: false,
            original: false,
        }
    }

    fn dir(&self) -> PathBuf {
        self.context.dir.join(self.graph.as_str())
    }

    async fn run(mut self) {
        let mut pause = PAUSES.0;
        let mut led = None;
        loop {
            let told = self.told.borrow_and_update().clone();
            // Closed: the node stops.
            if self.told.has_changed().is_err() {
                return;
            }
            let entry = match told {
                Told::Follow(entry) => entry,
                Told::Lead(entry) => match self.finish_promotion(&entry).await {
                    Ok(()) => return,
                    Err(reason) => {
                        tracing::warn!(
                            graph_id = self.graph.as_str(),
                            reason,
                            "a promotion of this node is not finished; retrying"
                        );
                        self.pause(PAUSES.1).await;
                        continue;
                    }
                },
                Told::Delete => match self.delete().await {
                    Ok(()) => return,
                    Err(reason) => {
                        tracing::warn!(
                            graph_id = self.graph.as_str(),
                            reason,
                            "cannot delete a replica copy; retrying"
                        );
                        self.pause(PAUSES.1).await;
                        continue;
                    }
                },
            };
            // The failures of a lost leader say nothing of the next one.
            let leads = Some((entry.owner.clone(), entry.epoch));
            if led != leads {
                (led, pause) = (leads, PAUSES.0);
            }
            if let Some(request) = self.context.leading.promotions.take(&self.graph) {
                self.promote(request).await;
                continue;
            }
            if let Some(end) = self.end()
                && let Some(request) = self.context.leading.switchovers.take(&self.graph, end)
            {
                self.switch_over(&entry, request).await;
                continue;
            }
            match self.step(&entry).await {
                Ok(()) => pause = PAUSES.0,
                Err(Failure::Retry(reason)) => {
                    // An answer may still be on its way.
                    self.channel = None;
                    if self.is_interrupted() || !led_by(&self.told.borrow(), &entry) {
                        continue;
                    }
                    tracing::warn!(
                        graph_id = self.graph.as_str(),
                        leader = entry.owner.as_str(),
                        reason,
                        "the replica cannot follow its leader; retrying"
                    );
                    self.pause(pause).await;
                    pause = (pause * 2).min(PAUSES.1);
                }
                Err(Failure::Stop(reason) | Failure::Refused { reason, .. }) => {
                    self.channel = None;
                    tracing::error!(
                        graph_id = self.graph.as_str(),
                        leader = entry.owner.as_str(),
                        reason,
                        "the replica stopped; its files are kept"
                    );
                    let followed = |told: &Told| !matches!(told, Told::Follow(_));
                    let _ = self.told.wait_for(followed).await;
                }
            }
        }
    }

    /// Where the copy ends, if it is open.
    fn end(&self) -> Option<CommitPosition> {
        self.follower.as_ref().map(|follower| follower.copy().end())
    }

    /// Whether this node is asked to lead the graph.
    fn is_interrupted(&self) -> bool {
        let leading = &self.context.leading;
        let due = |end| leading.switchovers.is_due(&self.graph, end);
        leading.promotions.is_asked(&self.graph) || self.end().is_some_and(due)
    }

    /// Waits for `pause`, or until the graph's entry changes.
    async fn pause(&mut self, pause: Duration) {
        let asked = asked(&self.context.leading, &self.graph, self.end());
        tokio::select! {
            _ = tokio::time::timeout(pause, self.told.changed()) => {}
            () = asked => {}
        }
    }

    /// Makes this node the graph's leader, as `request` asks, and answers it.
    async fn promote(&mut self, request: Request) {
        let accept_data_loss = request.accept_data_loss;
        let promoted = self.try_promote(request.expected, accept_data_loss).await;
        if let Some(cluster) = self.context.cluster.upgrade() {
            let event = |epoch| {
                let event = audit::Event::new(audit::Kind::Promotion, &cluster);
                event.graph(&self.graph).epoch(epoch)
            };
            match &promoted {
                Ok(promoted) => event(promoted.epoch).applied(&format!(
                    "promoted from epoch {} at position {}, mode=manual, \
                     accept_data_loss={accept_data_loss}",
                    request.expected.get(),
                    promoted.position
                )),
                Err(Refused::Because(reason)) => event(request.expected).refused(reason),
                Err(Refused::Plane(error)) => event(request.expected).failed(error),
            }
        }
        if let Ok(Promoted { epoch, .. }) = promoted {
            // The entry of before the promotion must not be followed again.
            let before = |told: &Told| matches!(told, Told::Follow(entry) if entry.epoch < epoch);
            let _ = request.answer.send(promoted);
            let _ = self.told.wait_for(|told| !before(told)).await;
        } else {
            let _ = request.answer.send(promoted);
        }
    }

    async fn try_promote(
        &mut self,
        expected: Epoch,
        accept_data_loss: bool,
    ) -> Result<Promoted, Refused> {
        let because = |reason: &str| Refused::Because(reason.to_owned());
        let service = self.context.service.upgrade();
        let service = service.ok_or_else(|| because("the node stops"))?;
        let cluster = service.cluster().ok_or_else(|| because("not a cluster"))?;
        let entry = cluster.entry(self.graph.clone()).await;
        let entry = entry.map_err(Refused::Plane)?;
        let entry = entry.filter(|entry| entry.value.epoch == expected);
        let entry = entry.ok_or_else(|| because("the graph changed meanwhile; read it again"))?;
        let entry = Arc::new(entry.value);
        if self.follower.is_none() {
            let opened = self.open(&entry).await;
            if !opened.map_err(|failure| Refused::Because(failure.to_string()))? {
                return Err(because("the replica on this node is not complete"));
            }
        }
        let follower = self.follower.take();
        let follower = follower.ok_or_else(|| because("this node has no replica"))?;
        let (position, known) = (follower.copy().end(), follower.committed());
        let (config, copy) = (self.context.config.clone(), self.dir());
        let prepared = {
            let (service, entry, copy) = (service.clone(), Arc::clone(&entry), copy.clone());
            blocking(move || {
                // Its files can be opened again only once they are closed.
                drop(follower);
                let prepared = promote::prepare(&service, &config, &entry, &copy)?;
                let next = expected.next().ok_or("the epochs are exhausted")?;
                promote::record_epoch(&copy, next).map_err(|error| error.to_string())?;
                Ok::<_, String>(prepared)
            })
        };
        let prepared = prepared.await.and_then(|prepared| prepared);
        let prepared = prepared.map_err(Refused::Because)?;
        let claim = match cluster.promote(&entry, accept_data_loss).await {
            Ok(claim) => claim.value,
            Err(error) => {
                // If it may have applied, the record stays: when the catalog
                // names this node, the promotion is finished from it.
                let applied = error.may_have_applied();
                let _ = blocking(move || {
                    drop(prepared);
                    if !applied {
                        promote::forget_epoch(&copy);
                    }
                })
                .await;
                return Err(Refused::Plane(error));
            }
        };
        let stamp = cluster.stamp(claim.epoch);
        let (config, graph) = (self.context.config.clone(), self.graph.clone());
        let installed = service.clone();
        let published =
            blocking(move || prepared.publish(&installed, &config, &graph, stamp)).await;
        let published = published.and_then(|published| published);
        let tenant = crate::cluster::runtime_tenant(&entry.tenant);
        let held = match published {
            Ok(()) => cluster
                .hold_promoted(&tenant, &claim, Some(known))
                .await
                .map_err(|error| error.to_string()),
            Err(reason) => Err(reason),
        };
        // This node owns the graph and does not serve it yet; the entry that
        // names it makes this task try again.
        held.map_err(|reason| {
            tracing::error!(
                graph_id = self.graph.as_str(),
                reason,
                "a promoted graph waits"
            );
            Refused::Plane(ControlPlaneError::OutcomeUnknown(reason))
        })?;
        let epoch = claim.epoch;
        Ok(Promoted { epoch, position })
    }

    /// Takes the graph over from its leader, which has stopped its writes: the
    /// copy has them all. The graph is opened before `request` commits the
    /// move, and served after.
    async fn switch_over(&mut self, entry: &Arc<CatalogEntry>, request: switchover::Request) {
        let (Some(service), Some(follower)) =
            (self.context.service.upgrade(), self.follower.take())
        else {
            return;
        };
        if entry.epoch != request.epoch {
            self.follower = Some(follower);
            let _ = request
                .ready
                .send(Err("the graph has another leader".into()));
            return;
        }
        let (config, copy) = (self.context.config.clone(), self.dir());
        let prepared = {
            let (service, entry, copy) = (service.clone(), Arc::clone(entry), copy.clone());
            let config = config.clone();
            blocking(move || {
                // Its files can be opened again only once they are closed.
                drop(follower);
                let prepared = promote::prepare(&service, &config, &entry, &copy)?;
                // The catalog names this node at the leader's epoch until it
                // claims the next one.
                promote::record_epoch(&copy, entry.epoch).map_err(|error| error.to_string())?;
                Ok::<_, String>(prepared)
            })
        };
        let prepared = match prepared.await.and_then(|prepared| prepared) {
            Ok(prepared) => prepared,
            Err(reason) => {
                let _ = request.ready.send(Err(reason));
                return;
            }
        };
        let decided = match request.ready.send(Ok(())) {
            Ok(()) => request.decided.await.unwrap_or(Decided::Unknown),
            // Given up before it could commit.
            Err(_) => Decided::Aborted,
        };
        if decided != Decided::Committed {
            let _ = blocking(move || {
                drop(prepared);
                // Without an answer the record stays: if the catalog names
                // this node, it finishes from the copy.
                if decided == Decided::Aborted {
                    promote::forget_epoch(&copy);
                }
            })
            .await;
            return;
        }
        let Some(cluster) = service.cluster() else {
            return;
        };
        let (graph, stamp) = (self.graph.clone(), cluster.stamp(entry.epoch));
        let installed = service.clone();
        let published =
            blocking(move || prepared.publish(&installed, &config, &graph, stamp)).await;
        if let Err(reason) = published.and_then(|published| published) {
            // Tried again from the copy once the catalog's change is read.
            tracing::error!(
                graph_id = self.graph.as_str(),
                reason,
                "a graph handed to this node waits"
            );
            return self.handed_over(entry.epoch).await;
        }
        self.to_claim = true;
        let tenant = crate::cluster::runtime_tenant(&entry.tenant);
        for _ in 0..CLAIM_EVERY.1 {
            // Every write that the old leader acknowledged is before it.
            let known = Some(request.position);
            match cluster.claim_promoted(&tenant, &self.graph, known).await {
                Ok(()) => {
                    self.to_claim = false;
                    break;
                }
                Err(error) => {
                    tracing::debug!(graph_id = self.graph.as_str(), %error, "not claimed yet");
                    tokio::time::sleep(CLAIM_EVERY.0).await;
                }
            }
        }
        self.handed_over(entry.epoch).await;
    }

    /// Waits until the catalog's change is read: the entry of the old leader at
    /// `epoch` must not be followed again.
    async fn handed_over(&mut self, epoch: Epoch) {
        let before = |told: &Told| matches!(told, Told::Follow(entry) if entry.epoch <= epoch);
        let _ = self.told.wait_for(|told| !before(told)).await;
    }

    /// Ends a promotion of this node that the catalog has: the graph is a
    /// graph of this node, and its copy is no longer needed.
    async fn finish_promotion(&mut self, entry: &Arc<CatalogEntry>) -> Result<(), String> {
        let service = self.context.service.upgrade().ok_or("the node stops")?;
        let cluster = service.cluster().ok_or("not a cluster")?;
        let (follower, copy) = (self.follower.take(), self.dir());
        let (config, entry) = (self.context.config.clone(), Arc::clone(entry));
        let (installing, from, named) = (service.clone(), copy.clone(), Arc::clone(&entry));
        let resumed = blocking(move || {
            drop(follower);
            promote::resume(&installing, &config, &named, &from)
        });
        self.to_claim |= match resumed.await?? {
            Resumed::Installed => false,
            Resumed::Published => {
                tracing::warn!(
                    graph_id = self.graph.as_str(),
                    "finishing a promotion after a restart"
                );
                true
            }
            Resumed::Foreign => {
                tracing::error!(
                    graph_id = self.graph.as_str(),
                    "this node owns the graph and has only a replica copy that no promotion \
                     recorded: the copy is kept and not served"
                );
                return Ok(());
            }
        };
        if self.to_claim {
            let tenant = crate::cluster::runtime_tenant(&entry.tenant);
            let claimed = cluster.claim_promoted(&tenant, &self.graph, None).await;
            claimed.map_err(|error| error.to_string())?;
            self.to_claim = false;
        }
        blocking(move || promote::discard(&copy)).await?
    }

    async fn delete(&mut self) -> Result<(), String> {
        let (follower, dir) = (self.follower.take(), self.dir());
        let graph = self.graph.clone();
        blocking(move || {
            drop(follower);
            returned::forget(&dir);
            if !dir.exists() {
                return Ok(());
            }
            delete_replica_copy(&dir).map_err(|error| error.to_string())?;
            tracing::info!(graph_id = graph.as_str(), "replica copy deleted");
            Ok(())
        })
        .await?
    }

    /// One fetch, after what it needs: a connection and a copy.
    async fn step(&mut self, entry: &CatalogEntry) -> Result<(), Failure> {
        self.connect(entry).await?;
        if self.follower.is_none()
            && !self.open(entry).await?
            && !(self.take_back(entry).await? && self.open(entry).await?)
        {
            self.start_copy(entry).await?;
        }
        let mut follower = self.follower.take().ok_or_else(|| retry("no copy"))?;
        follower.learn_epoch(entry.epoch);
        let (id, fetch, commit) = follower.start_fetch(&self.context.node);
        let applied = follower.applied();
        // Back before the answer: an error keeps the graph in memory.
        self.follower = Some(follower);
        let body = json(&FetchBody::new(&fetch, commit, applied));
        let answer = self.send(entry, FETCH_ROUTE, body, MAX_ANSWER, WAIT + TIMEOUT);
        let answer = answer.await?;
        let mut follower = self.follower.take().ok_or_else(|| retry("no copy"))?;
        let tenant = entry.tenant.name().map(str::to_owned);
        let (follower, followed) = blocking(move || {
            let followed = match Head::split(&answer) {
                Some((Head::Records { commit }, records)) => {
                    let commit = commit.map(CommitPosition::new);
                    follower.receive(id, Answer::Records { commit }, records)
                }
                Some((Head::Diverged { to }, _)) => {
                    follower.receive(id, Answer::Diverged(CommitPosition::new(to)), &[])
                }
                Some((Head::NewCopy, _)) => follower.receive(id, Answer::NewCopy, &[]),
                Some((Head::Checkpoint { .. }, _)) | None => {
                    Err(retry("an answer that this release does not read"))
                }
            };
            if let Err(reason) = follower.checkpoint_if_due(tenant.as_deref()) {
                tracing::warn!(reason, "the checkpoint of a replica failed");
            }
            (follower, followed)
        })
        .await
        .map_err(Failure::Retry)?;
        match followed {
            Ok(Followed::StartAgain) => {
                if self.original {
                    tracing::warn!(
                        graph_id = self.graph.as_str(),
                        "the new leader cannot say which of the writes that this node had are \
                         its own: they are kept as a quarantined copy"
                    );
                }
                self.follower = Some(follower);
                self.start_copy(entry).await
            }
            Ok(followed) => {
                if let Followed::SetAside(aside) = &followed {
                    let (file, copy) = (aside.file.clone(), self.dir());
                    let kept = blocking(move || super::aside::keep(&file, &copy)).await;
                    let kept = kept.map_err(retry)?.unwrap_or_else(|error| {
                        tracing::warn!(%error, "the records set aside stay in the replica copy");
                        aside.file.clone()
                    });
                    tracing::warn!(
                        graph_id = self.graph.as_str(),
                        from = aside.from.get(),
                        to = aside.to.get(),
                        kept = %kept.display(),
                        "records that the leader does not have were set aside"
                    );
                    if acknowledged_alone(entry) {
                        let writes = aside.to.get().saturating_sub(aside.from.get());
                        self.lost(entry, writes, &kept);
                    }
                }
                let agrees = matches!(followed, Followed::Records | Followed::SetAside(_));
                self.follower = Some(follower);
                if self.original && agrees {
                    self.discard_original(entry).await?;
                }
                Ok(())
            }
            Err(Failure::Refused { to, reason }) => {
                let (id, end) = (follower.copy().copy_id(), follower.copy().end());
                let _ = blocking(move || drop(follower)).await;
                let writes = end.get().saturating_sub(to.get());
                if self.original {
                    // The files of the graph stay, as a quarantined copy.
                    self.lost(entry, writes, &self.dir());
                } else if acknowledged_alone(entry) {
                    let (dir, kept) = (self.dir(), super::aside::replaced(&self.dir(), id));
                    let to = kept.clone();
                    let moved = blocking(move || keep_aside(&dir, &to)).await;
                    moved.map_err(retry)?.map_err(retry)?;
                    self.lost(entry, writes, &kept);
                } else {
                    return Err(Failure::Stop(reason));
                }
                self.start_copy(entry).await
            }
            // The next step opens the copy again from its files.
            Err(failure) => {
                let _ = blocking(move || drop(follower)).await;
                Err(failure)
            }
        }
    }

    /// Connects to the graph's leader, unless a connection to it with the
    /// current certificates is open.
    async fn connect(&mut self, entry: &CatalogEntry) -> Result<(), Failure> {
        let leader = &entry.owner;
        if let Some((node, channel)) = &self.channel
            && node == leader
            && channel.is_current()
        {
            return Ok(());
        }
        self.channel = None;
        let cluster = self.context.cluster.upgrade();
        let cluster = cluster.ok_or_else(|| retry("the node stops"))?;
        let opened = tokio::time::timeout(TIMEOUT, async {
            let registration = cluster.plane().node(leader.clone()).await;
            let registration = registration.map_err(retry)?;
            let registration = registration.ok_or_else(|| retry("the leader is not registered"))?;
            let client = cluster.internal_client();
            let peer = client.peer(leader, &registration.value.internal_url);
            client.open(&peer.map_err(retry)?).await.map_err(retry)
        });
        let opened = unless_asked(&self.context.leading, &self.graph, self.end(), opened);
        let opened = while_led(self.told.clone(), entry, opened).await??;
        let channel = opened.map_err(|_| retry("no connection in time"))??;
        self.channel = Some((leader.clone(), channel));
        Ok(())
    }

    /// Sends one request to the leader that `entry` names; the body of a
    /// successful answer. Gives it up once the catalog names another leader.
    async fn send(
        &mut self,
        entry: &CatalogEntry,
        route: &str,
        body: Bytes,
        limit: usize,
        timeout: Duration,
    ) -> Result<Bytes, Failure> {
        let (leading, end) = (Arc::clone(&self.context.leading), self.end());
        let (_, channel) = self
            .channel
            .as_mut()
            .ok_or_else(|| retry("no connection"))?;
        let path = path(route, &self.graph);
        let headers = [("content-type", "application/json")];
        let answer = channel.send("POST", &path, &headers, body, limit);
        let answer = tokio::time::timeout(timeout, answer);
        let answer = unless_asked(&leading, &self.graph, end, answer);
        let answer = while_led(self.told.clone(), entry, answer).await??;
        let (status, body) = answer
            .map_err(|_| retry("no answer in time"))?
            .map_err(retry)?;
        if status.is_success() {
            return Ok(body);
        }
        let error: serde_json::Value = serde_json::from_slice(&body).unwrap_or_default();
        let reason = error["error"]["message"].as_str().unwrap_or("no reason");
        Err(retry(format!("the leader answered {status}: {reason}")))
    }

    /// Opens the copy that this node has, if it is complete.
    async fn open(&mut self, entry: &CatalogEntry) -> Result<bool, Failure> {
        let make = self.follower_of(entry)?;
        let (dir, graph) = (self.dir(), self.graph.clone());
        let opened = blocking(move || {
            let copy = ReplicaCopy::open(&dir, graph.as_str(), CopyOptions::default());
            let Some(copy) = copy.map_err(|error| error.to_string())? else {
                return Ok((None, false));
            };
            let original = returned::is_recorded(&dir, copy.copy_id());
            Ok((Some(make(copy)?), original))
        });
        let opened = opened.await.and_then(|opened| opened);
        (self.follower, self.original) = opened.map_err(retry)?;
        Ok(self.follower.is_some())
    }

    /// Makes the copy from the graph that this node led, if it still has it
    /// (ADR 0041 decision 7). Whether it did.
    async fn take_back(&mut self, entry: &CatalogEntry) -> Result<bool, Failure> {
        let service = self.context.service.upgrade();
        let service = service.ok_or_else(|| retry("the node stops"))?;
        let id = new_copy_id().map_err(retry)?;
        let taken = returned::take_back(&service, entry, self.dir(), id);
        let taken = tokio::time::timeout(TIMEOUT, taken).await;
        taken
            .map_err(|_| retry("the graph that this node led is still in use"))?
            .map_err(retry)
    }

    /// Deletes the files of the graph that this node led: the new leader has
    /// every record that the copy holds, and the others are set aside in it.
    async fn discard_original(&mut self, entry: &CatalogEntry) -> Result<(), Failure> {
        let cluster = self.context.cluster.upgrade();
        let cluster = cluster.ok_or_else(|| retry("the node stops"))?;
        let (graph, dir) = (self.graph.clone(), self.dir());
        let discarded = blocking(move || returned::discard(&cluster, &graph, &dir)).await;
        discarded.and_then(|discarded| discarded).map_err(retry)?;
        self.original = false;
        tracing::info!(
            graph_id = self.graph.as_str(),
            leader = entry.owner.as_str(),
            "the graph that this node led is a replica now"
        );
        Ok(())
    }

    /// Reports `writes` of this copy that may have been acknowledged and that
    /// the leader does not have. They are kept at `kept`, and never replayed.
    fn lost(&self, entry: &CatalogEntry, writes: u64, kept: &Path) {
        tracing::error!(
            graph_id = self.graph.as_str(),
            leader = entry.owner.as_str(),
            writes,
            kept = %kept.display(),
            "writes that may have been acknowledged are not in the graph of its new leader"
        );
        if let Some(cluster) = self.context.cluster.upgrade() {
            cluster.telemetry().lost_writes(writes);
            audit::Event::new(audit::Kind::LostAcknowledgedWrite, &cluster)
                .graph(&self.graph)
                .epoch(entry.epoch)
                .applied(&format!(
                    "{writes} writes, which may have been acknowledged"
                ));
        }
    }

    /// Asks the leader for a new copy, which then replaces the one that this
    /// node has. That one is deleted only once the new one has arrived.
    async fn start_copy(&mut self, entry: &CatalogEntry) -> Result<(), Failure> {
        let make = self.follower_of(entry)?;
        let id = new_copy_id().map_err(retry)?;
        let body = json(&CopyBody::new(&self.context.node, entry.epoch, id));
        let answer = self
            .send(entry, COPY_ROUTE, body, usize::MAX, COPY_TIMEOUT)
            .await?;
        let (old, dir, graph) = (self.follower.take(), self.dir(), self.graph.clone());
        let received = blocking(move || {
            let Some((Head::Checkpoint { epoch, .. }, checkpoint)) = Head::split(&answer) else {
                return Err("an answer that this release does not read".to_owned());
            };
            drop(old);
            let copy = replace(&dir, &graph, id, epoch, checkpoint)?;
            let position = copy.end().get();
            tracing::info!(
                graph_id = graph.as_str(),
                position,
                "a new replica copy arrived"
            );
            returned::forget(&dir);
            make(copy)
        });
        self.original = false;
        let follower = received.await.and_then(|received| received);
        self.follower = Some(follower.map_err(retry)?);
        Ok(())
    }

    /// Makes the graph in memory from its copy.
    fn follower_of(
        &self,
        entry: &CatalogEntry,
    ) -> Result<impl FnOnce(ReplicaCopy) -> Result<Box<Follower>, String> + Send + 'static, Failure>
    {
        let config = &self.context.config;
        let record = crate::cluster::decode_record(&entry.record)
            .ok_or_else(|| Failure::Stop("the graph's record cannot be read".into()))?;
        let settings = crate::persistence::settings_of(config, record.record.engine());
        let settings = settings.map_err(Failure::Stop)?;
        let bounded = record.bounded;
        let tenant = crate::cluster::runtime_tenant(&entry.tenant);
        let service = self.context.service.clone();
        let build = Build {
            settings,
            options: crate::durable::options(config),
            dedup_capacity: config.dedup_window_size(),
            memory: Memory::new(service, tenant.clone(), &self.graph, bounded),
        };
        let (epoch, graph): (Epoch, _) = (entry.epoch, self.graph.clone());
        let cluster = self.context.cluster.clone();
        Ok(move |copy| {
            let follower = Follower::open(copy, epoch, build)?;
            if let Some(cluster) = cluster.upgrade() {
                let held = cluster.held_replicas();
                held.add(graph, tenant, bounded, follower.hot());
            }
            Ok(Box::new(follower))
        })
    }
}

/// Whether a write of the graph is acknowledged once its leader has it, so
/// that a new leader may lack it.
fn acknowledged_alone(entry: &CatalogEntry) -> bool {
    let set = entry.replica_set.as_ref();
    set.is_some_and(|set| set.ack == ReplicaAck::Leader)
}

/// Deletes the copy in `dir`, if any, and stores the one that arrived.
fn replace(
    dir: &Path,
    graph: &GraphId,
    id: CopyId,
    epoch: u64,
    checkpoint: &[u8],
) -> Result<ReplicaCopy, String> {
    if dir.exists() {
        delete_replica_copy(dir).map_err(|error| error.to_string())?;
    }
    let (options, len) = (CopyOptions::default(), checkpoint.len() as u64);
    ReplicaCopy::receive(dir, graph.as_str(), id.0, epoch, checkpoint, len, options)
        .map_err(|error| error.to_string())
}

/// Moves the copy in `dir` to `to`, where nothing reads it. Blocking.
fn keep_aside(dir: &Path, to: &Path) -> std::io::Result<()> {
    std::fs::rename(dir, to)
}

fn new_copy_id() -> Result<CopyId, &'static str> {
    use ring::rand::SecureRandom;
    let mut bytes = [0; 16];
    let filled = ring::rand::SystemRandom::new().fill(&mut bytes);
    filled.map_err(|_| "the random source failed")?;
    Ok(CopyId(u128::from_le_bytes(bytes)))
}

fn retry(reason: impl std::fmt::Display) -> Failure {
    Failure::Retry(reason.to_string())
}

fn json(body: &impl serde::Serialize) -> Bytes {
    let text = serde_json::to_vec(body).expect("texts and numbers always serialize");
    Bytes::from(text)
}

/// Waits until this node is to lead `graph`: by a promotion, or by a
/// switchover once its copy, which ends at `end`, has everything.
async fn asked(leading: &Leading, graph: &GraphId, end: Option<CommitPosition>) {
    let due = async {
        match end {
            Some(end) => leading.switchovers.due(graph, end).await,
            None => std::future::pending().await,
        }
    };
    tokio::select! {
        () = leading.promotions.asked(graph) => {}
        () = due => {}
    }
}

/// Waits for `work`, or gives it up once this node is [`asked`] to lead
/// `graph`: the old leader may never answer.
async fn unless_asked<T>(
    leading: &Leading,
    graph: &GraphId,
    end: Option<CommitPosition>,
    work: impl Future<Output = T>,
) -> Result<T, Failure> {
    tokio::select! {
        done = work => Ok(done),
        () = asked(leading, graph, end) => Err(retry("this node is asked to lead the graph")),
    }
}

/// Whether `told` still names the leader of `entry`.
fn led_by(told: &Told, entry: &CatalogEntry) -> bool {
    let leads = |now: &CatalogEntry| (&now.owner, now.epoch) == (&entry.owner, entry.epoch);
    matches!(told, Told::Follow(now) if leads(now))
}

/// Waits for `work`, a request to the leader of `entry`, or gives it up once
/// the graph has another: the old one may keep the request, or be gone.
async fn while_led<T>(
    mut told: watch::Receiver<Told>,
    entry: &CatalogEntry,
    work: impl Future<Output = T>,
) -> Result<T, Failure> {
    tokio::select! {
        biased;
        done = work => Ok(done),
        _ = told.wait_for(|told| !led_by(told, entry)) => {
            Err(retry("another node leads the graph now"))
        }
    }
}

/// Forgets, after a restart, that the replica of `graph` below `root` was about
/// to take it over from the leader at `epoch`: that move was aborted.
pub(crate) fn forget_switchover(root: &Path, graph: &str, epoch: Epoch) {
    promote::forget_epoch_of(&root.join(REPLICAS_DIR).join(graph), epoch);
}

/// Runs `work`, which reads and writes files, off the async threads.
pub(super) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, String> {
    let done = tokio::task::spawn_blocking(work).await;
    done.map_err(|_| "the task stopped unexpectedly".to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(owner: &str, epoch: u64) -> CatalogEntry {
        CatalogEntry {
            graph: GraphId::new("g_00000000-0000-4000-8000-000000000001").unwrap(),
            tenant: knotrel_cluster::TenantId::local_default(),
            record: String::new(),
            owner: ClusterNodeId::new(owner).unwrap(),
            epoch: Epoch::new(epoch),
            state: knotrel_cluster::GraphState::Active,
            created_at_ms: 0,
            replica_set: None,
        }
    }

    #[tokio::test]
    async fn a_request_is_given_up_once_another_node_leads() {
        let old = entry("n1", 2);
        let follow = |entry: &CatalogEntry| Told::Follow(Arc::new(entry.clone()));
        for next in [
            follow(&entry("n2", 2)),
            follow(&entry("n1", 3)),
            Told::Delete,
        ] {
            let (tell, told) = watch::channel(follow(&old));
            // Answered: whatever is told later.
            let answered = while_led(told.clone(), &old, async { 7 }).await;
            assert_eq!(answered.ok(), Some(7));
            let mut waiting = Box::pin(while_led(told, &old, std::future::pending::<()>()));
            // A change of the same leader's entry, such as of its replicas.
            tell.send_replace(follow(&old));
            let still = tokio::time::timeout(Duration::from_millis(20), &mut waiting).await;
            assert!(still.is_err());
            tell.send_replace(next);
            assert!(matches!(waiting.await, Err(Failure::Retry(_))));
        }
    }
}
