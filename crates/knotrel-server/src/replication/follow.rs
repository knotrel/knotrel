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
    CatalogEntry, Change, ClusterNodeId, ControlPlaneError, Epoch, GraphId, Versioned, WatchScope,
};
use knotrel_storage::transfer::{CopyOptions, ReplicaCopy, delete_replica_copy};
use knotrel_storage::wal::{CommitPosition, DEFAULT_MAX_RECORD_BYTES};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use super::CopyId;
use super::follower::{Build, Failure, Followed, Follower};
use super::memory::Memory;
use super::replica::Answer;
use super::serve::{COPY_ROUTE, FETCH_ROUTE, WAIT};
use super::wire::{CopyBody, FetchBody, Head, path};
use crate::ServerConfig;
use crate::cluster::{ClusterNode, WeakClusterNode};
use crate::internal::Channel;
use crate::migration::transfer::CHUNK_BYTES;
use crate::service::{Service, WeakService};

/// The directory of the data directory that holds the copies of replicated
/// graphs that other nodes lead, one per graph.
const REPLICAS_DIR: &str = "replicas";

/// How long a connection, or the answer to a fetch beyond its [`WAIT`], may
/// take.
const TIMEOUT: Duration = Duration::from_secs(10);
/// How long a new copy may take to arrive: its size is the graph's.
const COPY_TIMEOUT: Duration = Duration::from_secs(600);

/// The largest fetch answer read: a chunk ends after the record that reaches
/// [`CHUNK_BYTES`].
const MAX_ANSWER: usize = (CHUNK_BYTES + DEFAULT_MAX_RECORD_BYTES as u64 + (1 << 20)) as usize;

/// The pauses after failures in a row: the first, doubled up to the last.
const PAUSES: (Duration, Duration) = (Duration::from_millis(100), Duration::from_secs(5));

/// How often the tasks notice that the node is gone, and the pause before the
/// catalog is watched again after a failure.
const CHECK_EVERY: Duration = Duration::from_secs(1);

/// What a graph's task is told.
#[derive(Debug, Clone)]
enum Told {
    /// This node replicates the graph; its catalog entry.
    Follow(Arc<CatalogEntry>),
    /// It no longer does: delete the copy.
    Delete,
    /// This node leads the graph now: stop, and keep the files.
    Keep,
}

impl Told {
    fn of(node: &ClusterNodeId, entry: CatalogEntry) -> Self {
        let set = entry.replica_set.as_ref();
        if entry.owner == *node {
            Self::Keep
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
            .filter_map(|entry| GraphId::new(entry.ok()?.file_name().to_str()?).ok())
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
            Told::Delete => has_copy(),
            Told::Keep => false,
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
}

impl Task {
    fn new(context: Arc<Context>, graph: GraphId, told: watch::Receiver<Told>) -> Self {
        Self {
            context,
            graph,
            told,
            follower: None,
            channel: None,
        }
    }

    fn dir(&self) -> PathBuf {
        self.context.dir.join(self.graph.as_str())
    }

    async fn run(mut self) {
        let mut pause = PAUSES.0;
        loop {
            let told = self.told.borrow_and_update().clone();
            // Closed: the node stops.
            if self.told.has_changed().is_err() {
                return;
            }
            let entry = match told {
                Told::Follow(entry) => entry,
                Told::Keep => return,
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
            match self.step(&entry).await {
                Ok(()) => pause = PAUSES.0,
                Err(Failure::Retry(reason)) => {
                    // An answer may still be on its way.
                    self.channel = None;
                    tracing::warn!(
                        graph_id = self.graph.as_str(),
                        leader = entry.owner.as_str(),
                        reason,
                        "the replica cannot follow its leader; retrying"
                    );
                    self.pause(pause).await;
                    pause = (pause * 2).min(PAUSES.1);
                }
                Err(Failure::Stop(reason)) => {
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

    /// Waits for `pause`, or until the graph's entry changes.
    async fn pause(&mut self, pause: Duration) {
        let _ = tokio::time::timeout(pause, self.told.changed()).await;
    }

    async fn delete(&mut self) -> Result<(), String> {
        let (follower, dir) = (self.follower.take(), self.dir());
        let graph = self.graph.clone();
        blocking(move || {
            drop(follower);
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
        self.connect(&entry.owner).await?;
        if self.follower.is_none() && !self.open(entry).await? {
            self.start_copy(entry).await?;
        }
        let mut follower = self.follower.take().ok_or_else(|| retry("no copy"))?;
        follower.learn_epoch(entry.epoch);
        let (id, fetch, commit) = follower.start_fetch(&self.context.node);
        let applied = follower.applied();
        // Back before the answer: an error keeps the graph in memory.
        self.follower = Some(follower);
        let body = json(&FetchBody::new(&fetch, commit, applied));
        let answer = self.send(FETCH_ROUTE, body, MAX_ANSWER, WAIT + TIMEOUT);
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
                self.follower = Some(follower);
                self.start_copy(entry).await
            }
            Ok(followed) => {
                if let Followed::SetAside(aside) = &followed {
                    tracing::warn!(
                        graph_id = self.graph.as_str(),
                        ?aside,
                        "records that the leader does not have were set aside"
                    );
                }
                self.follower = Some(follower);
                Ok(())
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
    async fn connect(&mut self, leader: &ClusterNodeId) -> Result<(), Failure> {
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
        let channel = opened.await.map_err(|_| retry("no connection in time"))??;
        self.channel = Some((leader.clone(), channel));
        Ok(())
    }

    /// Sends one request to the leader; the body of a successful answer.
    async fn send(
        &mut self,
        route: &str,
        body: Bytes,
        limit: usize,
        timeout: Duration,
    ) -> Result<Bytes, Failure> {
        let (_, channel) = self
            .channel
            .as_mut()
            .ok_or_else(|| retry("no connection"))?;
        let path = path(route, &self.graph);
        let headers = [("content-type", "application/json")];
        let answer = channel.send("POST", &path, &headers, body, limit);
        let answer = tokio::time::timeout(timeout, answer).await;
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
            copy.map_err(|error| error.to_string())?
                .map(make)
                .transpose()
        });
        self.follower = opened.await.and_then(|opened| opened).map_err(retry)?;
        Ok(self.follower.is_some())
    }

    /// Asks the leader for a new copy, which then replaces the one that this
    /// node has. That one is deleted only once the new one has arrived.
    async fn start_copy(&mut self, entry: &CatalogEntry) -> Result<(), Failure> {
        let make = self.follower_of(entry)?;
        let id = new_copy_id().map_err(retry)?;
        let body = json(&CopyBody::new(&self.context.node, entry.epoch, id));
        let answer = self
            .send(COPY_ROUTE, body, usize::MAX, COPY_TIMEOUT)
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
            make(copy)
        });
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

/// Runs `work`, which reads and writes files, off the async threads.
async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, String> {
    let done = tokio::task::spawn_blocking(work).await;
    done.map_err(|_| "the task stopped unexpectedly".to_owned())
}
